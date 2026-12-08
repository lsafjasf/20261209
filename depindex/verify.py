"""Independent integrity checks for the dependency index."""

from __future__ import annotations

from collections import deque

from .errors import DependencyIndexError
from .index import DependencyIndex
from .model import EntitySpec, IntegrityReport


def _expected_ancestors(
    version: str, parents: dict[str, tuple[str, ...]]
) -> tuple[set[str], int]:
    seen: set[str] = set()
    queue: deque[str] = deque()
    dangling = 0
    for parent in parents.get(version, ()):
        if parent not in parents:
            dangling += 1
        elif parent not in seen:
            seen.add(parent)
            queue.append(parent)
    while queue:
        current = queue.popleft()
        for parent in parents.get(current, ()):
            if parent not in parents:
                dangling += 1
            elif parent not in seen:
                seen.add(parent)
                queue.append(parent)
    return seen, dangling


def verify_graph(
    index: DependencyIndex,
    live: dict[str, str],
    parents: dict[str, tuple[str, ...]],
) -> IntegrityReport:
    """Compare every live key and ancestor set with an authoritative DAG.

    ``parents`` covers every version reachable from ``live``, including
    retired or deleted historical versions.  Those tombstones remain exact
    ancestors and must not be dropped merely because their key is gone.
    """
    identity_owners: dict[str, tuple[str, tuple[str, ...]]] = {}
    live_owners: dict[str, str] = {}
    duplicate_identities = 0
    dangling = 0
    for version, version_parents in parents.items():
        owner = identity_owners.setdefault(version, ("", tuple(version_parents)))
        if owner[1] != tuple(version_parents):
            duplicate_identities += 1

    checked = missing_ancestors = merged = 0
    missing_keys = query_failures = 0
    for key, version in live.items():
        checked += 1
        owner = live_owners.setdefault(version, key)
        if owner != key:
            duplicate_identities += 1
        expected, dangling_count = _expected_ancestors(version, parents)
        dangling += dangling_count
        try:
            view = index.lookup(key)
            if view is None:
                missing_keys += 1
                continue
            if view.version != version:
                merged += 1
                continue
            if tuple(view.parents) != tuple(parents.get(version, ())):
                merged += 1
                continue
            actual = set(index.ancestors(key))
        except DependencyIndexError:
            query_failures += 1
            continue
        missing = expected - actual
        extra = actual - expected
        missing_ancestors += len(missing)
        if extra:
            merged += 1
    live_keys = set(index.keys())
    extra_keys = len(live_keys - set(live))
    return IntegrityReport(
        checked_keys=checked,
        missing_ancestors=missing_ancestors,
        merged_entities=merged,
        missing_keys=missing_keys,
        extra_keys=extra_keys,
        query_failures=query_failures,
        dangling_edges=dangling,
        duplicate_identities=duplicate_identities,
    )


def verify_snapshot(
    index: DependencyIndex,
    snapshot: dict[str, EntitySpec],
) -> IntegrityReport:
    """Verify a fully-live current snapshot (all referenced versions present)."""
    parents: dict[str, tuple[str, ...]] = {}
    seen: dict[str, tuple[str, ...]] = {}
    seen_owners: dict[str, str] = {}
    duplicate_identities = 0
    for key, spec in snapshot.items():
        if spec.key != key:
            raise ValueError(f"snapshot key {key!r} carries {spec.key!r}")
        if spec.version in seen and (
            seen_owners[spec.version] != key
            or seen[spec.version] != tuple(spec.parents)
        ):
            duplicate_identities += 1
        seen_owners[spec.version] = key
        seen[spec.version] = tuple(spec.parents)
        parents[spec.version] = tuple(spec.parents)
    live = {key: spec.version for key, spec in snapshot.items()}
    report = verify_graph(index, live, parents)
    if duplicate_identities:
        report = _replace_duplicates(report, duplicate_identities)
    return report


def _replace_duplicates(
    report: IntegrityReport, duplicate_identities: int
) -> IntegrityReport:
    return IntegrityReport(
        checked_keys=report.checked_keys,
        missing_ancestors=report.missing_ancestors,
        merged_entities=report.merged_entities,
        missing_keys=report.missing_keys,
        extra_keys=report.extra_keys,
        query_failures=report.query_failures,
        dangling_edges=report.dangling_edges,
        duplicate_identities=report.duplicate_identities + duplicate_identities,
        stale_generations=report.stale_generations,
    )


def verify_internal(index: DependencyIndex) -> IntegrityReport:
    """Check structural invariants without an external snapshot."""
    snapshot = index.audit_snapshot()
    dangling = 0
    stale_generations = 0
    merged = 0
    for version, parents in snapshot.parents.items():
        for parent in parents:
            if parent not in snapshot.parents:
                dangling += 1
        key = snapshot.version_keys[version]
        if snapshot.key_generations.get(key, 0) < snapshot.version_generations[version]:
            stale_generations += 1
    live_versions: dict[str, str] = {}
    for key, version in snapshot.live.items():
        previous = live_versions.setdefault(version, key)
        if previous != key or version not in snapshot.parents:
            merged += 1
        if snapshot.version_keys.get(version) != key:
            merged += 1
    return IntegrityReport(
        checked_keys=len(snapshot.live),
        missing_ancestors=0,
        merged_entities=merged,
        dangling_edges=dangling,
        stale_generations=stale_generations,
    )
