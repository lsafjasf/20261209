"""Background migration worker."""

from __future__ import annotations

import threading

from .store import TieredStore


class BackgroundMigrator:
    """Continuously migrate bounded batches without running on foreground threads."""

    def __init__(
        self,
        store: TieredStore,
        *,
        source_tier: str = "hot",
        target_tier: str = "cold",
        batch_size: int = 64,
        idle_sleep: float = 0.02,
    ) -> None:
        self.store = store
        self.source_tier = source_tier
        self.target_tier = target_tier
        self.batch_size = max(1, int(batch_size))
        self.idle_sleep = max(0.0, float(idle_sleep))
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> "BackgroundMigrator":
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="tierstore-migrator",
            daemon=True,
        )
        self._thread.start()
        return self

    def _run(self) -> None:
        while not self._stop.is_set():
            report = self.store.migrate_all(
                source_tier=self.source_tier,
                target_tier=self.target_tier,
                limit=self.batch_size,
            )
            if report.migrated == 0 and report.superseded == 0:
                self._stop.wait(self.idle_sleep)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout)
            self._thread = None

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def __enter__(self) -> "BackgroundMigrator":
        return self.start()

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.stop()

