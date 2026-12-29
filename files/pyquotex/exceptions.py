"""Custom exception types raised by pyquotex public APIs."""


class QuotexError(Exception):
    """Base class for pyquotex errors."""


class QuotexTimeoutError(QuotexError, TimeoutError):
    """Raised when a Quotex operation exceeds its allotted timeout.

    Wraps asyncio.TimeoutError so callers do not need to import asyncio.
    """


__all__ = ["QuotexError", "QuotexTimeoutError"]
