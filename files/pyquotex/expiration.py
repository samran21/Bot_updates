"""Expiration / timeframe arithmetic.

All alignment is done in epoch (UTC) seconds. The previous
implementation aligned to *local* midnight / local wall-clock, so
expiries landed off-bucket in timezones whose offset is not a
multiple of the duration, and ``get_server_timer`` double-applied
the local offset. Naive datetimes are treated as UTC (documented
change); aware datetimes use their own offset.

``get_next_timeframe`` now returns an int epoch timestamp: its only
in-repo caller fed the result to ``int(...)`` as a pending-order
open time, which crashed on the previous ISO string.
"""

import calendar
import math
import time
from datetime import datetime, timezone


def _check_duration(duration: int) -> int:
    if not isinstance(duration, int) or isinstance(duration, bool) or duration <= 0:
        raise ValueError("duration must be a positive int (seconds)")
    return duration


def get_timestamp() -> int:
    return int(time.time())


def date_to_timestamp(dt: datetime) -> float:
    """Epoch seconds for ``dt``; naive datetimes are read as UTC."""
    if dt.tzinfo is not None:
        return dt.timestamp()
    return float(calendar.timegm(dt.timetuple()))


def timestamp_to_date(timestamp: float | int) -> datetime:
    """Naive UTC datetime for an epoch timestamp (round-trips above)."""
    return datetime.fromtimestamp(timestamp, tz=timezone.utc).replace(tzinfo=None)


def get_timestamp_days_ago(days: int) -> int:
    if not isinstance(days, int) or isinstance(days, bool) or days < 0:
        raise ValueError("days must be an int >= 0")
    return int(time.time()) - days * 86400


def get_expiration_time_quotex(timestamp: int, duration: int) -> int:
    """Expiration timestamp for Quotex orders, epoch-aligned.

    Durations < 60s expire at the next minute boundary (the one
    after if already >= 30s into the minute). Longer durations
    expire on a duration boundary, skipping one extra bucket when
    more than half the current bucket has elapsed.
    """
    _check_duration(duration)
    ts = int(timestamp)
    if duration < 60:
        minute = ts - (ts % 60)
        return minute + (120 if ts % 60 >= 30 else 60)
    remainder = ts % duration
    step = 2 if remainder > duration / 2 else 1
    return (ts // duration + step) * duration


def get_next_timeframe(
        timestamp: int | float, time_zone: int, timeframe: int, open_time: str | None = None
) -> int:
    """Epoch timestamp of the pending-order open time.

    Without ``open_time``: two timeframe buckets after the start of
    the current epoch-aligned bucket (preserving the previous
    lead time, without the local-time misalignment; ``time_zone``
    does not shift epoch buckets). With ``open_time``
    ("YYYY/DD/MM HH:MM[:SS]" or "DD/MM HH:MM[:SS]", server wall
    clock): that wall time converted with ``time_zone`` offset
    seconds east of UTC.
    """
    _check_duration(timeframe)
    if not math.isfinite(timestamp):
        raise ValueError("timestamp must be finite")
    offset = int(time_zone or 0)
    if open_time:
        text = str(open_time).strip()
        if len(text.split()[-1]) == 5:
            text = f"{text}:00"
        if len(text.split("/")[0]) != 4:
            year = datetime.fromtimestamp(timestamp, tz=timezone.utc).year
            text = f"{year}/{text}"
        parsed = datetime.strptime(text, "%Y/%d/%m %H:%M:%S")
        return int(calendar.timegm(parsed.timetuple())) - offset
    ts = int(timestamp)
    return (ts // timeframe + 2) * timeframe


def get_expiration_time(timestamp: int | float, duration: int) -> int:
    """Minute-aligned expiry at least ``duration`` after ``timestamp``.

    Previously ignored ``timestamp`` (used now) and truncated the
    duration to whole minutes, so a 90s duration expired in ~60s.
    """
    _check_duration(duration)
    target = int(timestamp) + duration
    return ((target + 59) // 60) * 60


def get_period_time(duration: int) -> int:
    if not isinstance(duration, int) or isinstance(duration, bool) or duration < 0:
        raise ValueError("duration must be an int >= 0")
    return int(time.time()) - duration


def get_remaning_time(timestamp: int | float) -> list[tuple[int, int]]:
    """(minutes_ahead, seconds_remaining) for upcoming expiries.

    Computed relative to ``timestamp`` (previously remaining time
    was measured against wall-clock now, and the 15-minute entries
    could duplicate the 1-5 minute entries with wrong labels).
    """
    ts = int(timestamp)
    minute = ts - (ts % 60)
    first = minute + (120 if ts - minute >= 30 else 60)
    expiries = [first + 60 * i for i in range(5)]
    quarter = ((ts // 900) + 1) * 900
    while len(expiries) < 16:
        if quarter - ts > 300 and quarter not in expiries:
            expiries.append(quarter)
        quarter += 900
    return [(round((t - ts) / 60), t - ts) for t in sorted(set(expiries))]


def get_server_timer(time_offset_seconds: int | None = 0) -> int:
    """Current epoch (UTC) timestamp.

    Epoch time does not depend on the profile timezone offset; the
    previous implementation subtracted the offset from local time
    and then re-applied the local zone, shifting the result. The
    argument is accepted (and may be None) for compatibility.
    """
    _ = time_offset_seconds
    return int(time.time())
