"""Shared authoritative-catalog helper for integrity tests."""

from __future__ import annotations

from depindex import EntitySpec


class Catalog:
    """A tiny independent source of truth used to verify the index."""

    def __init__(self) -> None:
        self.live: dict[str, EntitySpec] = {}
        self.versions: dict[str, tuple[str, ...]] = {}
        self.generations: dict[str, int] = {}

    def put(
        self,
        key: str,
        version: str,
        parents: tuple[str, ...] = (),
        *,
        digest: str | None = None,
    ) -> EntitySpec:
        if version in self.versions:
            raise ValueError(f"version reused in test catalog: {version}")
        for parent in parents:
            if parent not in self.versions:
                raise ValueError(f"unknown test parent: {parent}")
        generation = self.generations.get(key, 0) + 1
        spec = EntitySpec(key, version, tuple(parents), generation, digest)
        self.live[key] = spec
        self.versions[version] = tuple(parents)
        self.generations[key] = generation
        return spec

    def delete(self, key: str) -> int:
        self.live.pop(key, None)
        generation = self.generations.get(key, 0) + 1
        self.generations[key] = generation
        return generation

    def snapshot(self) -> dict[str, EntitySpec]:
        return dict(self.live)

    def live_map(self) -> dict[str, str]:
        return {key: spec.version for key, spec in self.live.items()}

    def parents_map(self) -> dict[str, tuple[str, ...]]:
        return dict(self.versions)
