import math
from collections import defaultdict
from typing import Any, Callable


def nested_dict(n: int, obj_type: Callable[[], Any]) -> defaultdict:
    """Create a nested defaultdict of depth n."""
    if not isinstance(n, int) or isinstance(n, bool) or n < 1:
        raise ValueError("n must be an int >= 1")
    if n == 1:
        return defaultdict(obj_type)
    return defaultdict(lambda: nested_dict(n - 1, obj_type))


def group_by_period(data: list[list[Any]], period: int) -> dict[int, list[list[Any]]]:
    """Group tick data by timeframe period.

    Malformed/non-finite ticks are skipped and ticks are sorted by
    timestamp first, so a bucket's first/last tick are its open/close
    even when the feed delivered them out of order.
    """
    if not isinstance(period, int) or isinstance(period, bool) or period <= 0:
        raise ValueError("period must be a positive int")
    ticks = []
    for tick in data or []:
        try:
            ts = float(tick[0]); price = float(tick[1])
        except (TypeError, ValueError, IndexError, KeyError):
            continue
        if math.isfinite(ts) and math.isfinite(price):
            ticks.append(tick)
    ticks.sort(key=lambda t: float(t[0]))
    grouped: dict[int, list[list[Any]]] = defaultdict(list)
    for tick in ticks:
        grouped[int(float(tick[0]) // period)].append(tick)
    return dict(sorted(grouped.items()))


def truncate(f: float, n: int) -> float:
    """Truncate a float toward zero to n decimal places."""
    if not isinstance(n, int) or isinstance(n, bool) or n < 0:
        raise ValueError("n must be an int >= 0")
    value = float(f)
    if not math.isfinite(value):
        raise ValueError("cannot truncate a non-finite value")
    # math.floor truncated negatives away from zero (-1.239 -> -1.24).
    return math.trunc(value * 10 ** n) / 10 ** n
