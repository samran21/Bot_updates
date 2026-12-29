"""Candle/tick processing helpers.

Behaviour notes: the last (possibly still-forming) candle is no
longer silently dropped by ``process_candles``/``calculate_candles``
and the first v2 candle is no longer dropped by
``process_candles_v2``; merging dedupes by time with the realtime
(v2) copy winning. Malformed/non-finite entries are skipped instead
of crashing or poisoning a bucket.
"""

import math
from datetime import datetime, timezone
from typing import Any

from pyquotex.utils.services import group_by_period


def _finite(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _normalize_candle(entry: Any) -> dict[str, Any] | None:
    """Normalize a dict candle or [t, o, c, h, l] array to a dict."""
    if isinstance(entry, dict) and "time" in entry:
        t = _finite(entry.get("time"))
        o = _finite(entry.get("open"))
        c = _finite(entry.get("close"))
        if t is None or o is None or c is None:
            return None
        h = _finite(entry.get("high", entry.get("max")))
        low = _finite(entry.get("low", entry.get("min")))
        out = dict(entry)
        out.update({
            "time": int(t), "open": o, "close": c,
            "high": h if h is not None else max(o, c),
            "low": low if low is not None else min(o, c),
        })
        return out
    if isinstance(entry, (list, tuple)) and len(entry) >= 5:
        vals = [_finite(v) for v in entry[:5]]
        if any(v is None for v in vals):
            return None
        t, o, c, h, low = vals  # broker order: time, open, close, high, low
        return {"time": int(t), "open": o, "close": c, "high": h, "low": low}
    return None


def get_color(candle: dict[str, Any]) -> str:
    """Determine candle color based on open and close prices."""
    o = _finite(candle.get("open")) if isinstance(candle, dict) else None
    c = _finite(candle.get("close")) if isinstance(candle, dict) else None
    if o is None or c is None or o == c:
        return "gray"
    return "green" if o < c else "red"


def process_tick(tick: list[Any], interval: int, candles: dict[int, Any]) -> dict[int, Any]:
    """Process a single tick into the candles dictionary."""
    if not isinstance(interval, int) or isinstance(interval, bool) or interval <= 0:
        raise ValueError("interval must be a positive int")
    if not isinstance(tick, (list, tuple)) or len(tick) < 3:
        return candles
    symbol, timestamp, price = tick[0], _finite(tick[1]), _finite(tick[2])
    if timestamp is None or price is None:
        return candles
    interval_start = int(timestamp // interval * interval)
    candle = candles.get(interval_start)
    if candle is None:
        candles[interval_start] = {
            "symbol": symbol, "open": price, "close": price,
            "high": price, "low": price, "timestamp": interval_start,
        }
    else:
        candle["close"] = price
        candle["high"] = max(candle["high"], price)
        candle["low"] = min(candle["low"], price)
    return candles


def get_last_n_candles(
        pair: str, candles: dict[str, dict[int, Any]], n: int = 3
) -> list[dict[str, Any]]:
    """Get last N candles (newest first), timestamps in UTC."""
    if n <= 0 or pair not in candles or not isinstance(candles[pair], dict):
        return []
    out = []
    for period in sorted(candles[pair].keys(), reverse=True)[:n]:
        candle = candles[pair][period]
        if not isinstance(candle, dict):
            continue
        try:
            out.append({
                "start_time": datetime.fromtimestamp(
                    period, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                "open": candle["open"], "close": candle["close"],
                "high": candle["high"], "low": candle["low"],
            })
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            continue
    return out


def get_last_n_candles_batch(
        candles_dict: dict[str, dict[int, Any]], n: int = 3
) -> dict[str, list[dict[str, Any]]]:
    """Get last N candles for multiple pairs efficiently."""
    return {pair: get_last_n_candles(pair, {pair: candles}, n)
            for pair, candles in (candles_dict or {}).items()}


def process_candles(history: list[Any], period: int) -> list[dict[str, Any]]:
    """Process tick history into OHLC candles (including the last)."""
    if not isinstance(period, int) or isinstance(period, bool) or period <= 0:
        raise ValueError("period must be a positive int")
    ticks: list[tuple[float, float]] = []
    for entry in history or []:
        if isinstance(entry, dict):
            ts, price = _finite(entry.get("time")), _finite(entry.get("price"))
        elif isinstance(entry, (list, tuple)) and len(entry) >= 2:
            ts, price = _finite(entry[0]), _finite(entry[1])
        else:
            continue
        if ts is not None and price is not None:
            ticks.append((ts, price))
    ticks.sort()
    candles: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for ts, price in ticks:
        start = int(ts - (ts % period))
        if current is None or start != current["start_time"]:
            if current is not None:
                candles.append(current)
            current = {"open": price, "high": price, "low": price,
                       "close": price, "start_time": start,
                       "end_time": start + period, "ticks": 1}
        else:
            current["high"] = max(current["high"], price)
            current["low"] = min(current["low"], price)
            current["close"] = price
            current["ticks"] += 1
    if current is not None:
        candles.append(current)
    return candles


def process_candles_v2(
        history: dict[str, Any], asset: str, data: list[dict[str, Any]] | None
) -> list[dict[str, Any]]:
    """Merge historical + realtime candles, deduped and time-sorted.

    The realtime (v2) copy wins on duplicate timestamps; neither the
    first v2 candle nor the last historical candle is dropped.
    """
    base = [c for c in (_normalize_candle(c) for c in (data or [])) if c]
    if not history or not isinstance(history, dict):
        return sorted(base, key=lambda c: c["time"])
    candles_data = history.get(asset)
    raw = candles_data.get("candles", []) if isinstance(candles_data, dict) else []
    realtime = [c for c in (_normalize_candle(c) for c in (raw or [])) if c]
    merged = {c["time"]: c for c in base}
    merged.update({c["time"]: c for c in realtime})
    return [merged[t] for t in sorted(merged)]


def calculate_candles(history: list[Any] | dict[str, Any], period: int) -> list[dict[str, Any]]:
    """Calculate candles from tick history or broker candle arrays.

    Dict payloads may carry ``history`` ticks ([t, price, ...]) and/or
    ``candles`` ([t, o, c, h, l]); candle arrays are normalized as
    candles, not misread as ticks (which used the open as every
    OHLC value). The final bucket is included.
    """
    if not isinstance(period, int) or isinstance(period, bool) or period <= 0:
        raise ValueError("period must be a positive int")
    if isinstance(history, dict):
        raw_candles = history.get("candles")
        raw_history = history.get("history")
        entries = raw_history if raw_history else raw_candles
    else:
        entries = history
    if not isinstance(entries, list) or not entries:
        return []
    normalized = [c for c in (_normalize_candle(e) for e in entries) if c]
    # A list of >=5-wide arrays / candle dicts is already candles.
    if normalized and len(normalized) == len(entries):
        merged = {c["time"]: c for c in normalized}
        return [merged[t] for t in sorted(merged)]
    grouped = group_by_period(entries, period)
    candles = []
    for minute, ticks in grouped.items():
        prices = [float(t[1]) for t in ticks]
        candles.append({
            "time": minute * period,
            "open": prices[0], "close": prices[-1],
            "high": max(prices), "low": min(prices),
            "ticks": len(prices),
        })
    return candles


def merge_candles(candles_data: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Merge candles deduped by time (last wins), sorted, copied."""
    merged: dict[int, dict[str, Any]] = {}
    for entry in candles_data or []:
        candle = _normalize_candle(entry)
        if candle is not None:
            merged[candle["time"]] = candle
    return [merged[t] for t in sorted(merged)]


def merge_candles_fast(candles_data: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Alias of merge_candles (kept for compatibility)."""
    return merge_candles(candles_data)


def aggregate_candle(tick: dict[int, Any], candles: dict[int, Any]) -> dict[int, Any]:
    """Aggregate real-time ticks into candles dictionary."""
    if not isinstance(tick, dict):
        return candles
    for timestamp, data in tick.items():
        if not isinstance(data, dict):
            continue
        o, c = _finite(data.get("open")), _finite(data.get("close"))
        h, low = _finite(data.get("high")), _finite(data.get("low"))
        if None in (o, c, h, low):
            continue
        candle = candles.setdefault(timestamp, {
            "symbol": data.get("symbol"), "open": o, "close": c,
            "high": h, "low": low, "timestamp": timestamp,
        })
        candle["close"] = c
        candle["high"] = max(candle["high"], h)
        candle["low"] = min(candle["low"], low)
    return candles
