"""Test package for convtool.

The bootstrap below makes ``import convtool`` work regardless of the
unittest discovery start directory (``python3 -m unittest discover -s tests``
or ``python3 -m unittest discover`` from the repository root).
"""

import os
import sys

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)
