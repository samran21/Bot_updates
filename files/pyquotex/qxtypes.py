"""Public, immutable dataclasses for the pyquotex API surface.

These types are returned by selected public methods (and accepted as
inputs where applicable). They exist so consumers get real IDE
completion and ``mypy`` coverage instead of opaque ``dict[str, Any]``.

Existing methods continue to return ``dict``/``list`` to preserve
backward compatibility; helper ``from_dict`` constructors are provided
so callers can opt into typed objects when they want them.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Literal, Mapping

TradeStatus = Literal["win", "loss", "draw", "pending"]
TradeDirection = Literal["call", "put"]



def _f(value: Any, default: float | None = None) -> float | None:
    """Finite float or default (None/NaN/inf/garbage -> default)."""
    if value is None or isinstance(value, bool):
        return default
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return out if math.isfinite(out) else default


def _i(value: Any, default: int | None = None) -> int | None:
    out = _f(value)
    return default if out is None else int(out)


@dataclass(slots=True, frozen=True)
class Candle:
    """A single OHLC(V) candle.

    Times are unix-epoch seconds matching the broker's server clock.
    """

    time: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "Candle":
        o = _f(data.get("open"), 0.0) or 0.0
        c = _f(data.get("close"), 0.0) or 0.0
        h = _f(data.get("high", data.get("max")))
        low = _f(data.get("low", data.get("min")))
        return cls(
            time=_i(data.get("time"), 0) or 0,
            open=o,
            high=h if h is not None else max(o, c),
            low=low if low is not None else min(o, c),
            close=c,
            volume=max(0.0, _f(data.get("volume"), 0.0) or 0.0),
        )

    @classmethod
    def from_array(cls, arr: list[Any]) -> "Candle":
        """Build from broker's positional array form: [t, o, c, h, l]."""
        if not isinstance(arr, (list, tuple)) or len(arr) < 5:
            raise ValueError(f"candle array too short: {arr!r}")
        vals = [_f(v) for v in arr[:5]]
        if any(v is None for v in vals):
            raise ValueError(f"candle array has non-finite values: {arr!r}")
        t, o, c, h, low = vals  # type: ignore[misc]
        return cls(
            time=int(t), open=o, close=c, high=h, low=low,
            volume=max(0.0, _f(arr[5], 0.0) or 0.0) if len(arr) > 5 else 0.0,
        )

    @property
    def color(self) -> Literal["green", "red", "doji"]:
        if self.close > self.open:
            return "green"
        if self.close < self.open:
            return "red"
        return "doji"


@dataclass(slots=True, frozen=True)
class TradeResult:
    """Outcome of a completed trade."""

    ticket: str
    status: TradeStatus
    profit: float
    asset: str | None = None
    amount: float | None = None
    direction: TradeDirection | None = None
    open_time: int | None = None
    close_time: int | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "TradeResult":
        profit = _f(data.get("profit", data.get("profitAmount")), 0.0) or 0.0
        raw = data.get("win", data.get("status", ""))
        status_raw = str(raw or "").strip().lower()
        if status_raw in ("win", "loss", "draw", "pending"):
            status: TradeStatus = status_raw  # type: ignore[assignment]
        elif raw is True:
            status = "win"
        elif raw is False:
            status = "loss"
        else:
            # Zero profit on a closed trade is a draw, not a loss.
            status = "win" if profit > 0 else ("loss" if profit < 0 else "draw")
        direction_raw = str(data.get("direction") or data.get("action") or "").lower()
        ticket = data.get("ticket", data.get("id", ""))
        return cls(
            ticket="" if ticket is None else str(ticket),
            status=status,
            profit=profit,
            asset=data.get("asset") if isinstance(data.get("asset"), str) else None,
            amount=_f(data.get("amount")),
            direction=direction_raw if direction_raw in ("call", "put") else None,  # type: ignore[arg-type]
            open_time=_i(data.get("openTime", data.get("open_time"))),
            close_time=_i(data.get("closeTime", data.get("close_time"))),
        )


@dataclass(slots=True, frozen=True)
class Balance:
    """A snapshot of account balances at a moment in time."""

    demo: float
    live: float
    currency_code: str | None = None
    currency_symbol: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "Balance":
        return cls(
            demo=_f(data.get("demoBalance"), 0.0) or 0.0,
            live=_f(data.get("liveBalance"), 0.0) or 0.0,
            currency_code=data.get("currencyCode"),
            currency_symbol=data.get("currencySymbol"),
        )


@dataclass(slots=True, frozen=True)
class ProfileInfo:
    """User profile information returned by ``Quotex.get_profile()``."""

    nickname: str | None
    profile_id: int | str | None
    demo_balance: float
    live_balance: float
    currency_code: str | None
    currency_symbol: str | None
    country_name: str | None
    offset: int | None

    @classmethod
    def from_profile(cls, profile: Any) -> "ProfileInfo":
        """Build from the legacy mutable ``Profile`` object."""
        return cls(
            nickname=getattr(profile, "nick_name", None),
            profile_id=getattr(profile, "profile_id", None),
            demo_balance=_f(getattr(profile, "demo_balance", None), 0.0) or 0.0,
            live_balance=_f(getattr(profile, "live_balance", None), 0.0) or 0.0,
            currency_code=getattr(profile, "currency_code", None),
            currency_symbol=getattr(profile, "currency_symbol", None),
            country_name=getattr(profile, "country_name", None),
            offset=_i(getattr(profile, "offset", None)),
        )


@dataclass(slots=True, frozen=True)
class AssetInfo:
    """Minimal asset descriptor: id, symbol, display name, open flag."""

    id: int | None
    symbol: str
    name: str
    is_open: bool

    @classmethod
    def from_instrument_row(cls, row: list[Any]) -> "AssetInfo":
        """Build from broker's positional row: [id, symbol, name, ...].

        The 14th column (index 14) typically holds the open/close flag.
        """
        row = row if isinstance(row, (list, tuple)) else []
        return cls(
            id=_i(row[0]) if row else None,
            symbol=str(row[1]) if len(row) > 1 and row[1] is not None else "",
            name=(str(row[2]).replace(chr(10), "")
                  if len(row) > 2 and row[2] is not None else ""),
            is_open=bool(row[14]) if len(row) > 14 else False,
        )


@dataclass(slots=True, frozen=True)
class ReconnectPolicy:
    """Configures auto-reconnect behavior for :class:`WebsocketClient`.

    Parameters
    ----------
    enabled:
        Master toggle. When ``False``, the client behaves as it did before
        the resilience patch (one connection, no auto-reconnect).
    max_attempts:
        Stop after this many consecutive failed reconnects. ``0`` means
        infinite retries (recommended for long-lived bots).
    base_delay / max_delay / jitter:
        Exponential backoff parameters. Delay = ``base_delay * 2**attempt``,
        capped at ``max_delay`` seconds, with multiplicative ``jitter``.
    stale_timeout:
        Seconds without a single inbound frame before the connection is
        considered stale and forcibly recycled. ``0`` disables the
        watchdog (rely on websockets ping/pong only).
    """

    enabled: bool = True
    max_attempts: int = 0
    base_delay: float = 1.0
    max_delay: float = 30.0
    jitter: float = 0.1
    stale_timeout: float = 60.0

    def __post_init__(self) -> None:
        if self.max_attempts < 0:
            raise ValueError("max_attempts must be >= 0")
        for name in ("base_delay", "max_delay", "jitter", "stale_timeout"):
            value = getattr(self, name)
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be finite and >= 0")
        if self.max_delay < self.base_delay:
            raise ValueError("max_delay must be >= base_delay")


@dataclass(slots=True)
class Subscription:
    """Tracks an active stream so it can be resumed after reconnect."""

    kind: Literal["candle", "candle_all_size", "mood", "realtime_price", "signals"]
    asset: str
    period: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.asset or not isinstance(self.asset, str):
            raise ValueError("asset must be a non-empty str")
        if self.period is not None and self.period <= 0:
            raise ValueError("period must be positive")


__all__ = [
    "AssetInfo",
    "Balance",
    "Candle",
    "ProfileInfo",
    "ReconnectPolicy",
    "Subscription",
    "TradeDirection",
    "TradeResult",
    "TradeStatus",
]
