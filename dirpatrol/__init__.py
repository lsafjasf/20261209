"""Exact directory patrol with deferrable, stable-read inspection."""

from .errors import (
    InspectionIncomplete,
    ManifestError,
    PatrolError,
    SnapshotIncomplete,
    UnsupportedEntryError,
)
from .manifest import Manifest
from .model import (
    Anomaly,
    Entry,
    InspectionReport,
    Kind,
    SnapshotResult,
    Status,
)
from .scheduler import (
    JobStore,
    MaintenanceWindow,
    PatrolJob,
    PatrolRunner,
)
from .snapshot import build_manifest
from .stableio import ForegroundGate
from .verify import verify_directory

__all__ = [
    "Anomaly",
    "Entry",
    "ForegroundGate",
    "InspectionIncomplete",
    "InspectionReport",
    "JobStore",
    "Kind",
    "MaintenanceWindow",
    "Manifest",
    "ManifestError",
    "PatrolError",
    "PatrolJob",
    "PatrolRunner",
    "SnapshotIncomplete",
    "SnapshotResult",
    "Status",
    "UnsupportedEntryError",
    "build_manifest",
    "verify_directory",
]

__version__ = "1.0.0"

