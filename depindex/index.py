"""Versioned dependency DAG with fail-closed ancestor queries."""

from __future__ import annotations

import time
from array import array
from collections import deque
from dataclasses import dataclass

from .errors import (
    CycleError,
    EntityGone,
    EntityNotFound,
    IdentityConflict,
    IsolationTimeout,
    QueryTimeout,
    StaleIndexError,
    UnknownDependency,
)
from .locks import RWLock
from .model import Change, ChangeKind, EntitySpec, EntityView

LIVE = 1
RETIRED = 0
DELETED = 2


@dataclass(frozen=True, slots=True)
class PutResult:
    version: str
    generation: int
    applied: bool
    replaced_version: str | None
    epoch: int
    reason: str = ""


@dataclass(frozen=True, slots=True)
class DeleteResult:
    key: str
    version: str | None
    generation: int
    applied: bool
    epoch: int
    reason: str = ""


@dataclass(frozen=True, slots=True)
class ReconcileResult:
    added: int
    replaced: int
    deleted: int
    unchanged: int
    epoch: int


@dataclass(frozen=True, slots=True)
class AuditSnapshot:
    epoch: int
    versions: tuple[str, ...]
    parents: dict[str, tuple[str, ...]]
    version_keys: dict[str, str]
    version_generations: dict[str, int]
    live: dict[str, str]
    key_generations: dict[str, int]


class _State:
    """Compact adjacency arrays plus key/identity maps.

    Edges are immutable and owned by the child version.  Retiring or
    deleting a version hides it from key lookup but never rewrites the
    historical edges of another entity.
    """

    __slots__ = (
        "versions",
        "version_ids",
        "states",
        "digests",
        "entity_generations",
        "keys_by_node",
        "offsets",
        "parents",
        "keys",
        "key_generations",
        "epoch",
    )

    def __init__(self) -> None:
        self.versions: list[str] = []
        self.version_ids: dict[str, int] = {}
        self.states = bytearray()
        self.digests: list[str | None] = []
        self.entity_generations: list[int] = []
        self.keys_by_node: list[str] = []
        self.offsets = array("Q")
        self.parents = array("I")
        self.keys: dict[str, int] = {}
        self.key_generations: dict[str, int] = {}
        self.epoch = 0

    def append(
        self,
        version: str,
        *,
        digest: str | None,
        generation: int,
        live: bool,
        parents: tuple[int, ...],
        key: str,
    ) -> int:
        node = len(self.versions)
        self.versions.append(version)
        self.version_ids[version] = node
        self.states.append(LIVE if live else RETIRED)
        self.digests.append(digest)
        self.entity_generations.append(generation)
        self.keys_by_node.append(key)
        self.offsets.append(len(self.parents))
        self.parents.extend(parents)
        return node

    def parent_slice(self, node: int):
        start = int(self.offsets[node])
        stop = (
            int(self.offsets[node + 1])
            if node + 1 < len(self.offsets)
            else len(self.parents)
        )
        return self.parents[start:stop]


class DependencyIndex:
    """A local dependency index whose answer is either complete or absent.

    Identity is the immutable ``version`` token, not the key.  A replacement
    retires the old token and installs a new one, so two incarnations of the
    same path can never share an ancestor set.  A query waits for a stable
    read epoch and has a hard budget; if the budget is exceeded the call
    raises :class:`QueryTimeout` instead of returning a partial result.
    """

    def __init__(
        self,
        db_path: str | None = None,
        *,
        query_budget_ms: float = 220.0,
        lock_timeout_ms: float | None = None,
    ):
        if query_budget_ms <= 0:
            raise ValueError("query_budget_ms must be positive")
        self._query_budget_s = query_budget_ms / 1000.0
        self._lock_timeout_s = (
            self._query_budget_s if lock_timeout_ms is None
            else max(0.0, lock_timeout_ms / 1000.0)
        )
        self._lock = RWLock()
        self._state = _State()
        self._store = None
        if db_path is not None:
            from .store import SQLiteStore

            self._store = SQLiteStore(db_path)
            self._load_store()

    def _load_store(self) -> None:
        loaded = self._store.load()
        state = _State()
        state.epoch = loaded.epoch
        order = [row[0] for row in loaded.entities]
        node_for = {version: index for index, version in enumerate(order)}
        edges: dict[str, list[str]] = {}
        for child, parent in loaded.parents:
            edges.setdefault(child, []).append(parent)
        for version, key, generation, digest, live in loaded.entities:
            parent_ids: list[int] = []
            for parent in edges.get(version, ()):
                parent_node = node_for.get(parent)
                if parent_node is None:
                    raise RuntimeError(
                        f"edge {version!r} -> {parent!r} references a missing version"
                    )
                parent_ids.append(parent_node)
            parents = tuple(parent_ids)
            node = state.append(
                version, digest=digest, generation=generation,
                live=bool(live), parents=parents, key=key,
            )
            if node_for[version] != node:
                raise RuntimeError("entity id assignment diverged")
        for key, generation, current_version in loaded.keys:
            state.key_generations[key] = generation
            if current_version is None:
                continue
            node = node_for.get(current_version)
            if node is None:
                raise RuntimeError(
                    f"key {key!r} points at missing version {current_version!r}"
                )
            if state.states[node] != LIVE:
                raise RuntimeError(
                    f"key {key!r} points at retired version {current_version!r}"
                )
            state.keys[key] = node
        self._state = state

    # ---- lifecycle / visibility ----

    def close(self) -> None:
        if self._store is not None:
            self._store.close()
            self._store = None

    @property
    def epoch(self) -> int:
        return self._state.epoch

    def __len__(self) -> int:
        return len(self._state.keys)

    def keys(self) -> tuple[str, ...]:
        if not self._read_locked():
            raise IsolationTimeout("could not acquire a read snapshot for keys")
        try:
            return tuple(sorted(self._state.keys))
        finally:
            self._lock.release_read()

    def key_generation(self, key: str) -> int:
        if not self._read_locked():
            raise IsolationTimeout("could not acquire a read snapshot")
        try:
            return self._state.key_generations.get(key, 0)
        finally:
            self._lock.release_read()

    def versions(self) -> tuple[str, ...]:
        if not self._read_locked():
            raise IsolationTimeout("could not acquire a read snapshot for versions")
        try:
            return tuple(self._state.versions)
        finally:
            self._lock.release_read()

    def snapshot_views(self) -> dict[str, EntityView]:
        """Materialize the current immutable view; useful for auditing."""
        if not self._read_locked():
            raise IsolationTimeout("could not acquire a read snapshot for audit")
        try:
            return {
                self._state.versions[node]: self._view(node)
                for node in range(len(self._state.versions))
            }
        finally:
            self._lock.release_read()

    def audit_snapshot(self) -> AuditSnapshot:
        """One consistent copy of all identities and edges for verification."""
        if not self._read_locked(max(self._lock_timeout_s, 60.0)):
            raise IsolationTimeout("could not acquire a read snapshot for audit")
        try:
            state = self._state
            parents: dict[str, tuple[str, ...]] = {}
            version_keys: dict[str, str] = {}
            version_generations: dict[str, int] = {}
            for node, version in enumerate(state.versions):
                lo, hi = self._parent_bounds(node)
                parents[version] = tuple(state.versions[p] for p in state.parents[lo:hi])
                version_keys[version] = state.keys_by_node[node]
                version_generations[version] = state.entity_generations[node]
            live = {
                key: state.versions[node] for key, node in state.keys.items()
            }
            return AuditSnapshot(
                epoch=state.epoch,
                versions=tuple(state.versions),
                parents=parents,
                version_keys=version_keys,
                version_generations=version_generations,
                live=live,
                key_generations=dict(state.key_generations),
            )
        finally:
            self._lock.release_read()

    def _new_deadline(self) -> int:
        return time.monotonic_ns() + int(self._query_budget_s * 1_000_000_000)

    def _read_locked(self, timeout: float | None = None) -> bool:
        if timeout is None:
            timeout = self._lock_timeout_s
        return self._lock.acquire_read(timeout)

    def _write_locked(self, timeout: float | None = None) -> bool:
        if timeout is None:
            timeout = self._lock_timeout_s
        return self._lock.acquire_write(timeout)

    def _resolve_key(self, key: str) -> int:
        node = self._state.keys.get(key)
        if node is None or self._state.states[node] != LIVE:
            raise EntityNotFound(f"key has no live entity: {key!r}")
        return node

    def _resolve_version(self, version: str, *, require_live: bool) -> int:
        node = self._state.version_ids.get(version)
        if node is None:
            raise EntityNotFound(f"unknown entity version: {version!r}")
        if require_live and self._state.states[node] != LIVE:
            raise EntityGone(f"entity version is not live: {version!r}")
        return node

    def _view(self, node: int) -> EntityView:
        state = self._state
        start = int(state.offsets[node])
        stop = (
            int(state.offsets[node + 1])
            if node + 1 < len(state.offsets)
            else len(state.parents)
        )
        return EntityView(
            key=self._key_for_node(node),
            version=state.versions[node],
            parents=tuple(state.versions[p] for p in state.parents[start:stop]),
            generation=state.entity_generations[node],
            digest=state.digests[node],
            live=state.states[node] == LIVE,
        )

    def _key_for_node(self, node: int) -> str:
        return self._state.keys_by_node[node]

    # ---- read path (fail-closed) ----

    def lookup(self, key: str) -> EntityView | None:
        if not self._read_locked():
            raise IsolationTimeout("could not acquire a read snapshot for lookup")
        try:
            node = self._state.keys.get(key)
            if node is None or self._state.states[node] != LIVE:
                return None
            return self._view(node)
        finally:
            self._lock.release_read()

    def lookup_version(self, version: str) -> EntityView | None:
        if not self._read_locked():
            raise IsolationTimeout("could not acquire a read snapshot for lookup")
        try:
            node = self._state.version_ids.get(version)
            if node is None:
                return None
            return self._view(node)
        finally:
            self._lock.release_read()

    def direct_parents(self, key: str) -> tuple[str, ...]:
        if not self._read_locked():
            raise IsolationTimeout("could not acquire a read snapshot for parents")
        try:
            node = self._resolve_key(key)
            start, stop = self._parent_bounds(node)
            return tuple(self._state.versions[p] for p in self._state.parents[start:stop])
        finally:
            self._lock.release_read()

    def ancestors(
        self,
        key: str,
        *,
        include_self: bool = False,
        min_epoch: int | None = None,
        timeout_ms: float | None = None,
    ) -> tuple[str, ...]:
        """Return the complete transitive ancestor set, or raise."""
        deadline = (
            time.monotonic_ns() + int(timeout_ms * 1_000_000)
            if timeout_ms is not None
            else self._new_deadline()
        )
        if not self._read_locked(self._lock_timeout_s):
            raise IsolationTimeout("could not acquire a consistent read epoch")
        try:
            if min_epoch is not None and self._state.epoch < min_epoch:
                raise StaleIndexError(
                    f"local epoch {self._state.epoch} is older than required {min_epoch}"
                )
            node = self._resolve_key(key)
            return self._walk(node, include_self=include_self, deadline=deadline)
        finally:
            self._lock.release_read()

    def ancestors_of(
        self,
        version: str,
        *,
        include_self: bool = False,
        require_live: bool = True,
        min_epoch: int | None = None,
        timeout_ms: float | None = None,
    ) -> tuple[str, ...]:
        """Query an exact incarnation, never a same-named replacement."""
        deadline = (
            time.monotonic_ns() + int(timeout_ms * 1_000_000)
            if timeout_ms is not None
            else self._new_deadline()
        )
        if not self._read_locked(self._lock_timeout_s):
            raise IsolationTimeout("could not acquire a consistent read epoch")
        try:
            if min_epoch is not None and self._state.epoch < min_epoch:
                raise StaleIndexError(
                    f"local epoch {self._state.epoch} is older than required {min_epoch}"
                )
            node = self._resolve_version(version, require_live=require_live)
            return self._walk(node, include_self=include_self, deadline=deadline)
        finally:
            self._lock.release_read()

    def _parent_bounds(self, node: int) -> tuple[int, int]:
        state = self._state
        start = int(state.offsets[node])
        stop = (
            int(state.offsets[node + 1])
            if node + 1 < len(state.offsets)
            else len(state.parents)
        )
        return start, stop

    def _walk(
        self, start_node: int, *, include_self: bool, deadline: int
    ) -> tuple[str, ...]:
        state = self._state
        if time.monotonic_ns() >= deadline:
            raise QueryTimeout(
                f"ancestor query for {state.versions[start_node]!r} "
                "could not start inside its local budget"
            )
        seen: set[int] = {start_node} if include_self else set()
        order: list[int] = [start_node] if include_self else []
        queue: deque[int] = deque([start_node])
        steps = 0
        edges = 0
        while queue:
            node = queue.popleft()
            lo, hi = self._parent_bounds(node)
            for index in range(lo, hi):
                parent = int(state.parents[index])
                if parent not in seen:
                    seen.add(parent)
                    order.append(parent)
                    queue.append(parent)
                edges += 1
                if edges & 4095 == 0 and time.monotonic_ns() >= deadline:
                    raise QueryTimeout(
                        f"ancestor query for {state.versions[start_node]!r} "
                        "exceeded its local budget"
                    )
            steps += 1
            if steps >= 128 and steps & 127 == 0:
                if time.monotonic_ns() >= deadline:
                    raise QueryTimeout(
                        f"ancestor query for {state.versions[start_node]!r} "
                        "exceeded its local budget"
                    )
        if time.monotonic_ns() >= deadline:
            raise QueryTimeout(
                f"ancestor query for {state.versions[start_node]!r} "
                "exceeded its local budget"
            )
        if len(order) > 4096:
            result: list[str] = []
            for index, node in enumerate(order):
                if index & 2047 == 0 and time.monotonic_ns() >= deadline:
                    raise QueryTimeout(
                        f"ancestor result for {state.versions[start_node]!r} "
                        "exceeded its local budget"
                    )
                result.append(state.versions[node])
            return tuple(result)
        return tuple(state.versions[node] for node in order)

    # ---- write path ----

    def _prepare_parents(self, version: str, parents: tuple[str, ...]) -> tuple[int, ...]:
        state = self._state
        ids: list[int] = []
        seen: set[str] = set()
        for parent in parents:
            if parent == version:
                raise CycleError(f"entity cannot depend on itself: {version!r}")
            if parent in seen:
                raise ValueError(f"duplicate parent in one entity: {parent!r}")
            seen.add(parent)
            node = state.version_ids.get(parent)
            if node is None:
                raise UnknownDependency(f"unknown dependency version: {parent!r}")
            ids.append(node)
        return tuple(ids)

    def _put_locked(self, spec: EntitySpec) -> PutResult:
        state = self._state
        if not spec.key or not spec.version:
            raise ValueError("key and version must be non-empty")
        parent_ids = self._prepare_parents(spec.version, spec.parents)
        existing = state.version_ids.get(spec.version)
        current_gen = state.key_generations.get(spec.key, 0)

        if existing is not None:
            self._check_replay(spec, existing, current_gen)
            node = existing
            if state.states[node] == LIVE and state.keys.get(spec.key) == node:
                return PutResult(
                    spec.version, state.entity_generations[node], False,
                    None, state.epoch, "idempotent",
                )
            return PutResult(
                spec.version, state.entity_generations[node], False,
                None, state.epoch, "stale",
            )

        if spec.generation is not None:
            generation = spec.generation
            if generation <= current_gen:
                return PutResult(
                    spec.version, generation, False, None, state.epoch, "stale"
                )
        else:
            generation = current_gen + 1

        old_node = state.keys.get(spec.key)
        old_version = state.versions[old_node] if old_node is not None else None
        if self._store is not None:
            self._store.commit_put(
                spec.version, spec.key, generation, spec.digest,
                spec.parents, old_version, state.epoch + 1,
            )

        if old_node is not None:
            state.states[old_node] = RETIRED
        node = state.append(
            spec.version, digest=spec.digest, generation=generation,
            live=True, parents=parent_ids, key=spec.key,
        )
        state.keys[spec.key] = node
        state.key_generations[spec.key] = generation
        state.epoch += 1
        return PutResult(
            spec.version, generation, True, old_version, state.epoch, "applied"
        )

    def _check_replay(
        self,
        spec: EntitySpec,
        node: int,
        current_gen: int,
    ) -> None:
        state = self._state
        stored_parents = tuple(
            state.versions[p] for p in state.parent_slice(node)
        )
        mismatch = (
            state.keys_by_node[node] != spec.key
            or stored_parents != spec.parents
            or state.digests[node] != spec.digest
        )
        if mismatch:
            raise IdentityConflict(
                f"version {spec.version!r} was already used for another entity"
            )
        stored_gen = state.entity_generations[node]
        if current_gen < stored_gen:
            raise IdentityConflict(
                f"version {spec.version!r} has generation {stored_gen} "
                f"but key state regressed to {current_gen}"
            )

    def put(self, spec: EntitySpec) -> PutResult:
        if not self._write_locked():
            raise IsolationTimeout("could not acquire a write epoch")
        try:
            return self._put_locked(spec)
        finally:
            self._lock.release_write()

    def _delete_locked(self, key: str, generation: int | None) -> DeleteResult:
        state = self._state
        current_gen = state.key_generations.get(key, 0)
        node = state.keys.get(key)
        if node is None or state.states[node] != LIVE:
            tombstone_generation = current_gen
            if generation is not None and generation > current_gen:
                if self._store is not None:
                    self._store.commit_generation(key, generation, state.epoch + 1)
                state.key_generations[key] = generation
                tombstone_generation = generation
                state.epoch += 1
            return DeleteResult(
                key, None, tombstone_generation, False, state.epoch, "absent"
            )
        if generation is None:
            new_generation = current_gen + 1
        else:
            new_generation = generation
            if new_generation < current_gen:
                return DeleteResult(
                    key, None, new_generation, False, state.epoch, "stale"
                )
        old_version = state.versions[node]
        if self._store is not None:
            self._store.commit_delete(
                key, old_version, new_generation, state.epoch + 1
            )
        state.states[node] = DELETED
        del state.keys[key]
        state.key_generations[key] = new_generation
        state.epoch += 1
        return DeleteResult(
            key, old_version, new_generation, True, state.epoch, "applied"
        )

    def delete(self, key: str, generation: int | None = None) -> DeleteResult:
        if not self._write_locked():
            raise IsolationTimeout("could not acquire a write epoch")
        try:
            return self._delete_locked(key, generation)
        finally:
            self._lock.release_write()

    def replace(
        self,
        key: str,
        expected_version: str,
        spec: EntitySpec,
    ) -> PutResult:
        """Compare-and-replace a key's current incarnation.

        The expected token prevents a delayed event from replacing a newer
        incarnation and thereby grafting the wrong ancestors onto it.
        """
        if spec.key != key:
            raise ValueError("spec.key does not match replace() key")
        if not self._write_locked():
            raise IsolationTimeout("could not acquire a write epoch")
        try:
            node = self._state.keys.get(key)
            current = (
                self._state.versions[node]
                if node is not None and self._state.states[node] == LIVE
                else None
            )
            if current != expected_version:
                raise StaleIndexError(
                    f"key {key!r} is at {current!r}, expected {expected_version!r}"
                )
            return self._put_locked(spec)
        finally:
            self._lock.release_write()

    def apply_change(self, change: Change) -> PutResult | DeleteResult:
        if change.kind is ChangeKind.PUT:
            if change.version is None:
                raise ValueError("PUT change requires a version")
            return self.put(
                EntitySpec(
                    key=change.key,
                    version=change.version,
                    parents=tuple(change.parents),
                    generation=change.generation,
                    digest=change.digest,
                )
            )
        if change.kind is ChangeKind.DELETE:
            return self.delete(change.key, change.generation)
        raise ValueError(f"unsupported change kind: {change.kind!r}")

    def bulk_load(self, specs: list[EntitySpec]) -> int:
        """Atomically rebuild the live index from a topological snapshot.

        A parent must appear before its child.  This is the fast path used by
        initial indexing and benchmarks; it never *mutates* an existing
        identity token, it replaces the whole live graph.
        """
        if not self._write_locked(max(self._lock_timeout_s, 60.0)):
            raise IsolationTimeout("could not acquire a write epoch for bulk load")
        try:
            new_state = _State()
            new_state.epoch = self._state.epoch + 1
            seen_versions: set[str] = set()
            seen_keys: set[str] = set()
            for spec in specs:
                if not spec.key or not spec.version:
                    raise ValueError("key and version must be non-empty")
                if spec.version in seen_versions:
                    raise IdentityConflict(
                        f"duplicate version in snapshot: {spec.version!r}"
                    )
                if spec.key in seen_keys:
                    raise IdentityConflict(
                        f"duplicate live key in snapshot: {spec.key!r}"
                    )
                parent_ids: list[int] = []
                parent_seen: set[str] = set()
                for parent in spec.parents:
                    if parent in parent_seen:
                        raise ValueError(f"duplicate parent: {parent!r}")
                    parent_seen.add(parent)
                    node = new_state.version_ids.get(parent)
                    if node is None:
                        raise UnknownDependency(
                            f"bulk_load is topological: parent {parent!r} "
                            f"must precede child {spec.version!r}"
                        )
                    parent_ids.append(node)
                generation = spec.generation if spec.generation is not None else 1
                node = new_state.append(
                    spec.version, digest=spec.digest, generation=generation,
                    live=True, parents=tuple(parent_ids), key=spec.key,
                )
                new_state.keys[spec.key] = node
                new_state.key_generations[spec.key] = generation
                seen_versions.add(spec.version)
                seen_keys.add(spec.key)
            if self._store is not None:
                self._store.replace_all(specs, new_state.epoch)
            self._state = new_state
            return new_state.epoch
        finally:
            self._lock.release_write()

    def reconcile(self, snapshot: dict[str, EntitySpec]) -> ReconcileResult:
        """Make the live graph match one authoritative snapshot.

        Missing keys are deleted, changed identities are replaced atomically,
        and unchanged identities are verified without being rewritten.  A
        full snapshot is the recovery path when incremental events were lost.
        """
        normalized: dict[str, EntitySpec] = {}
        version_to_spec: dict[str, EntitySpec] = {}
        for key, spec in snapshot.items():
            if spec.key != key:
                raise ValueError(
                    f"snapshot key {key!r} carries spec key {spec.key!r}"
                )
            if not spec.version:
                raise ValueError(f"empty version for key {key!r}")
            other = version_to_spec.get(spec.version)
            if other is not None and (
                other.key != key or tuple(other.parents) != tuple(spec.parents)
            ):
                raise IdentityConflict(
                    f"snapshot reuses version {spec.version!r} for two entities"
                )
            version_to_spec[spec.version] = spec
            normalized[key] = spec
        if not self._write_locked(max(self._lock_timeout_s, 60.0)):
            raise IsolationTimeout("could not acquire a write epoch for reconcile")
        try:
            added = replaced = deleted = unchanged = 0
            for key, spec in normalized.items():
                node = self._state.keys.get(key)
                current_version = (
                    self._state.versions[node] if node is not None else None
                )
                if current_version != spec.version:
                    if spec.version in self._state.version_ids:
                        raise IdentityConflict(
                            f"snapshot resurrects retired version "
                            f"{spec.version!r} for key {key!r}"
                        )
                    continue
                self._prepare_parents(spec.version, spec.parents)
                self._check_replay(
                    spec, node, self._state.key_generations.get(key, 0)
                )
                unchanged += 1
            for key in list(self._state.keys):
                if key not in normalized:
                    result = self._delete_locked(key, None)
                    deleted += int(result.applied)
            ordered = self._topological_snapshot(normalized, version_to_spec)
            for spec in ordered:
                key = spec.key
                current_gen = self._state.key_generations.get(key, 0)
                generation = spec.generation
                if generation is None or generation <= current_gen:
                    generation = current_gen + 1
                effective = EntitySpec(
                    key=key,
                    version=spec.version,
                    parents=spec.parents,
                    generation=generation,
                    digest=spec.digest,
                )
                result = self._put_locked(effective)
                if not result.applied:
                    raise StaleIndexError(
                        f"snapshot update for {key!r} was not applied"
                    )
                if result.replaced_version is None:
                    added += 1
                else:
                    replaced += 1
            return ReconcileResult(
                added, replaced, deleted, unchanged, self._state.epoch
            )
        finally:
            self._lock.release_write()

    def _topological_snapshot(
        self,
        normalized: dict[str, EntitySpec],
        version_to_spec: dict[str, EntitySpec],
    ) -> list[EntitySpec]:
        known = set(self._state.version_ids)
        pending: dict[str, int] = {}
        children: dict[str, list[str]] = {}
        queue: deque[str] = deque()
        for key, spec in normalized.items():
            if spec.version in known:
                continue
            unresolved = 0
            for parent in spec.parents:
                if parent in known:
                    continue
                if parent not in version_to_spec:
                    raise UnknownDependency(
                        f"snapshot parent {parent!r} is absent from both "
                        "the local index and the snapshot"
                    )
                unresolved += 1
                children.setdefault(parent, []).append(spec.version)
            pending[spec.version] = unresolved
            if unresolved == 0:
                queue.append(spec.version)
        order: list[str] = []
        while queue:
            version = queue.popleft()
            order.append(version)
            known.add(version)
            for child in children.get(version, ()):
                pending[child] -= 1
                if pending[child] == 0:
                    queue.append(child)
        if len(order) != len(pending):
            raise CycleError("snapshot contains a dependency cycle")
        return [version_to_spec[version] for version in order]

    def apply_snapshot(self, snapshot: dict[str, EntitySpec]) -> ReconcileResult:
        return self.reconcile(snapshot)
