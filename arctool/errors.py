"""Error types used across arctool."""


class ArchiveError(Exception):
    """Fatal archive-level problem (cannot read the container at all)."""


class CorruptBlockError(Exception):
    """A single block failed validation; isolated to its entry."""


class BudgetExceededError(Exception):
    """A configured resource budget (temp disk / expansion) was exceeded."""
