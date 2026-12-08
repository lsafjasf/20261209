"""convtool: lossless, streaming JSONL <-> RCF format converter.

The package is Python 3 standard-library only.  The CLI entry point is
``python3 -m convtool``; the programmatic entry points are
:func:`convtool.convert_jsonl_to_rcf`,
:func:`convtool.convert_rcf_to_jsonl`,
:func:`convtool.verify_lossless` and
:func:`convtool.recover_directory`.
"""

from .convert import (
    ConversionBusy,
    ConversionReport,
    VerifyResult,
    convert_jsonl_to_rcf,
    convert_rcf_to_jsonl,
    recover_directory,
    verify_lossless,
)
from .model import LosslessError, same_value, type_name

__version__ = "1.0.0"

__all__ = [
    "__version__",
    "ConversionBusy",
    "ConversionReport",
    "VerifyResult",
    "LosslessError",
    "convert_jsonl_to_rcf",
    "convert_rcf_to_jsonl",
    "recover_directory",
    "same_value",
    "type_name",
    "verify_lossless",
]
