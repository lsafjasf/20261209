"""arctool: corruption-isolated, resource-bounded archive packer/extractor."""

from .unpack import unpack, UnpackReport
from .pack import pack

__all__ = ["pack", "unpack", "UnpackReport"]
__version__ = "1.0.0"
