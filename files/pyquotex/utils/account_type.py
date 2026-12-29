"""AccountType Enum for Quotex API."""

from enum import IntEnum


class AccountType(IntEnum):
    """
    Enum for account types (REAL and DEMO).

    Inherits from IntEnum to ensure compatibility with integer-based
    API payloads (0 for REAL, 1 for DEMO).
    """

    REAL = 0
    DEMO = 1

    def __str__(self) -> str:
        return str(self.value)

    @property
    def mode_name(self) -> str:
        return "REAL" if self is AccountType.REAL else "PRACTICE"

    @classmethod
    def from_mode(cls, mode) -> "AccountType":
        """Parse an account mode, failing closed.

        Accepts REAL/LIVE, PRACTICE/DEMO (case/space-insensitive),
        an AccountType, or int 0/1. Anything else raises ValueError
        instead of silently defaulting to DEMO (the previous
        ``REAL if mode == "REAL" else DEMO`` normalizer turned typos
        and garbage into a practice account, and the inverse typo
        risk on the real-money path must never be guessed).
        """
        if isinstance(mode, cls):
            return mode
        if isinstance(mode, bool):
            raise ValueError(f"Invalid account mode {mode!r}")
        if isinstance(mode, int):
            if mode in (0, 1):
                return cls(mode)
            raise ValueError(f"Invalid account mode {mode!r}")
        if isinstance(mode, str):
            normalized = mode.strip().upper()
            if normalized in ("REAL", "LIVE"):
                return cls.REAL
            if normalized in ("PRACTICE", "DEMO"):
                return cls.DEMO
        raise ValueError(
            f"Invalid balance mode {mode!r}. Use 'REAL' or 'PRACTICE'.")
