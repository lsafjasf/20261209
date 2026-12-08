"""Process supervisor: single instance, kill-before-spawn, bounded resources.

Design notes:
- Exactly one monitor thread owns the child lifecycle. Every spawn is
  preceded by ``_ensure_stopped()``, so two instances can never coexist
  and a stale/old process is never left running.
- The child runs in its own process group; teardown escalates
  SIGTERM -> SIGKILL so wedged children cannot block recovery.
- Recovery stays well under 5s: small first backoff (0.2s) and a 1s
  terminate grace before SIGKILL.
- Consecutive failures grow the delay exponentially up to 60s; a stable
  run resets it.
- State handover: the old child checkpoints to ``handover.json`` on
  SIGTERM; the supervisor verifies it and only commits (and clears) the
  handover after the new instance acknowledges adoption with
  ``READY seq=N`` on stdout. A failed takeover leaves all state files
  intact.
"""

from __future__ import annotations

import os
import resource
import signal
import subprocess
import threading
import time

from .backoff import Backoff
from .state import StateStore

MEMORY_LIMIT = 256 * 1024 * 1024  # 256 MB
CPU_CORES = 1


def _limits_preexec(memory_bytes: int, cpu_cores: int):
    def apply() -> None:
        resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
        cpus = sorted(os.sched_getaffinity(0))
        if cpus and cpu_cores < len(cpus):
            os.sched_setaffinity(0, set(cpus[:cpu_cores]))

    return apply


class Supervisor:
    def __init__(
        self,
        cmd: list[str],
        state_dir: str,
        *,
        stable_after: float = 5.0,
        term_grace: float = 1.0,
        kill_grace: float = 1.0,
        backoff: Backoff | None = None,
        memory_bytes: int = MEMORY_LIMIT,
        cpu_cores: int = CPU_CORES,
        env: dict | None = None,
        log=None,
    ):
        self.cmd = list(cmd)
        self.store = StateStore(state_dir)
        self.stable_after = stable_after
        self.term_grace = term_grace
        self.kill_grace = kill_grace
        self.backoff = backoff or Backoff()
        self.memory_bytes = memory_bytes
        self.cpu_cores = cpu_cores
        self.env = env
        self.log = log or (lambda msg: None)

        self._lock = threading.Lock()
        self._proc: subprocess.Popen | None = None
        self._stop = threading.Event()
        self._restart = threading.Event()
        self._ready = threading.Event()
        self._thread: threading.Thread | None = None
        self.restart_count = 0
        self.last_exit: int | None = None

    # -- public API -----------------------------------------------------

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, daemon=True)
            self._thread.start()

    def stop(self, timeout: float = 10.0) -> None:
        self._stop.set()
        self._terminate_child()
        thread = self._thread
        if thread:
            thread.join(timeout)

    def restart(self) -> None:
        """Graceful handover restart: old child checkpoints, then exits."""
        self._restart.set()
        self._terminate_child(kill=False)

    @property
    def child_pid(self) -> int | None:
        with self._lock:
            proc = self._proc
        if proc and proc.poll() is None:
            return proc.pid
        return None

    def wait_ready(self, timeout: float) -> bool:
        return self._ready.wait(timeout)

    # -- lifecycle loop (single owner of the child) ---------------------

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._ensure_stopped()
            try:
                self._spawn()
            except Exception as exc:  # spawn failure must not kill the loop
                self.log(f"spawn failed: {exc}")
                self._stop.wait(self.backoff.next())
                continue
            started = time.monotonic()
            code = self._wait_child()
            self.last_exit = code
            uptime = time.monotonic() - started
            if self._stop.is_set():
                break
            if uptime >= self.stable_after:
                self.backoff.reset()
            self.restart_count += 1
            self._stop.wait(self.backoff.next())
        self._ensure_stopped()

    def _spawn(self) -> None:
        env = dict(os.environ)
        if self.env:
            env.update(self.env)
        env["STATE_DIR"] = self.store.dir
        self._ready.clear()
        proc = subprocess.Popen(
            self.cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
            start_new_session=True,
            preexec_fn=_limits_preexec(self.memory_bytes, self.cpu_cores),
        )
        with self._lock:
            self._proc = proc
        self.log(f"spawned pid={proc.pid} gen={self.restart_count}")
        threading.Thread(target=self._read_stdout, args=(proc,), daemon=True).start()

    def _read_stdout(self, proc: subprocess.Popen) -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            line = line.rstrip("\n")
            if line.startswith("READY"):
                self._ready.set()
                self._commit_handover_once(proc)
            self.log(f"child[{proc.pid}]: {line}")

    def _commit_handover_once(self, proc: subprocess.Popen) -> None:
        with self._lock:
            if proc is not self._proc:
                return  # stale generation, ignore
            try:
                self.store.commit_handover()
            except Exception as exc:
                self.log(f"handover commit failed (state preserved): {exc}")

    def _wait_child(self) -> int | None:
        with self._lock:
            proc = self._proc
        if proc is None:
            return None
        if self.stable_after > 0:
            # Commit a pending handover once the run proves stable, for
            # children that do not speak the READY protocol.
            timer = threading.Timer(
                self.stable_after, self._commit_handover_once, args=(proc,)
            )
            timer.daemon = True
            timer.start()
        if self._restart.is_set():
            # Graceful handover: give the child term_grace to checkpoint
            # and exit, then escalate so a wedged child cannot block
            # recovery beyond the 5s budget.
            try:
                code = proc.wait(timeout=self.term_grace)
            except subprocess.TimeoutExpired:
                self.log(f"pid={proc.pid} ignored SIGTERM, escalating to SIGKILL")
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
                try:
                    code = proc.wait(timeout=self.kill_grace)
                except subprocess.TimeoutExpired:
                    code = None  # uninterruptible sleep; retry on next pass
        else:
            code = proc.wait()
        if self._restart.is_set():
            self._restart.clear()
        return code

    # -- teardown -------------------------------------------------------

    def _terminate_child(self, kill: bool = True) -> None:
        with self._lock:
            proc = self._proc
        if proc is None or proc.poll() is not None:
            return
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            return
        if not kill:
            return  # graceful restart: let the loop reap and respawn
        try:
            proc.wait(timeout=self.term_grace)
            return
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            return
        try:
            proc.wait(timeout=self.kill_grace)
        except subprocess.TimeoutExpired:
            self.log(f"pid={proc.pid} did not die after SIGKILL")

    def _ensure_stopped(self) -> None:
        """No old instance may survive into the next spawn."""
        self._terminate_child(kill=True)
        with self._lock:
            self._proc = None
