"""Exceptions raised by :mod:`saferelease`."""


class ReleaseError(RuntimeError):
    """Base class for release management failures."""


class PublishError(ReleaseError):
    """A new version could not be built or made visible."""


class RollbackError(ReleaseError):
    """The requested version cannot be restored safely."""


class NoReleaseError(ReleaseError):
    """No version has been published yet."""


class UnknownVersionError(RollbackError):
    """The requested version is not part of the release history."""


class IntegrityError(ReleaseError):
    """A version on disk is missing files or does not match its manifest."""


class UnsupportedSourceError(PublishError):
    """The source contains a file type the publisher cannot represent."""


class ManagerClosedError(ReleaseError):
    """The manager was used after :meth:`ReleaseManager.close`."""
