"""Exceptions shared by manifest building and inspection."""


class PatrolError(Exception):
    """Base class for expected, actionable patrol failures."""


class ManifestError(PatrolError):
    """The manifest is absent, corrupt, or not a complete snapshot."""


class UnsupportedEntryError(PatrolError):
    """A directory entry cannot be represented without weakening guarantees."""


class SnapshotIncomplete(ManifestError):
    """A stable snapshot could not be produced; retry the snapshot later."""

    def __init__(self, paths: list[str]) -> None:
        self.paths = tuple(paths)
        super().__init__(
            "snapshot is incomplete because entries kept changing; "
            f"retry later: {', '.join(self.paths[:3])}"
        )


class InspectionIncomplete(PatrolError):
    """Some objects were deferred, so a clean result cannot be certified."""

    def __init__(self, paths: list[str]) -> None:
        self.paths = tuple(paths)
        super().__init__(
            "inspection is incomplete because objects stayed unstable; "
            f"retry later: {', '.join(self.paths[:3])}"
        )

