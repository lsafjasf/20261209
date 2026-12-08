"""Online index rebuild toolkit.

The package implements a rebuild protocol that never blocks foreground
writes for the duration of the build and guarantees that every record
visible before the atomic switch is present in the new index.
"""

from .engine import DataEngine, WriteOutcome
from .rebuild import RebuildManager, RebuildState, RebuildError

__all__ = [
    "DataEngine",
    "WriteOutcome",
    "RebuildManager",
    "RebuildState",
    "RebuildError",
]
