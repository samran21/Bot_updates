"""Shared login rate-limit cooldown and serialization helpers.

Used by both the main account (via ``pyquotex.network.login`` and
``pyquotex._api.account``) and feed accounts (``feed_accounts.py`` and
``realtime_hub/workers.py``) so fresh ``/sign-in/`` attempts across
accounts on the same IP never hammer Quotex/Cloudflare during a 429 or
WAF challenge cooldown.

Saved-session (SSID) WebSocket connections skip this guard completely.
"""

from __future__ import annotations

import email.utils
import json
import math
import os
import re
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Conservative bounds so a corrupt/far-future timestamp or Retry-After
# header can never wedge logins permanently.
MIN_RATE_LIMIT_WAIT_S = 30.0
MIN_BLOCK_WAIT_S = 45.0
MAX_COOLDOWN_S = 900.0  # 15 minutes
MIN_FRESH_LOGIN_GAP_S = 4.0

_RATE_LIMIT_ONLY_MARKERS = (
    "429",
    "rate_limited",
    "rate limit",
    "too many requests",
    "too many attempts",
    "too many login attempts",
    "too many",
    "error 1015",
    "try again later",
    "being rate limited",
)

_BLOCK_MARKERS = (
    "403",
    "503",
    "attention required! | cloudflare",
    "cloudflare ray id",
    "sorry, you have been blocked",
    "access page",
    "access denied",
    "challenge-platform",
    "cf-chl-",
    "challenge",
    "blocked",
    "just a moment",
    "cf-mitigated",
    "checking your browser",
)

_DEAD_SESSION_MARKERS = (
    "authorization rejected",
    "authorization/reject",
    "session expired",
)

_RETRY_AFTER_TEXT_RE = re.compile(
    r"retry[\s_-]*after[:\s]+(\d+(?:\.\d+)?)\s*(s|sec|secs|seconds|m|min|mins|minutes)?",
    re.I,
)
_TRY_AGAIN_RE = re.compile(
    r"(?:try|wait|please retry)[\s\w]{0,20}?(?:in|for)\s+(\d+(?:\.\d+)?)\s*(s|sec|secs|seconds|m|min|mins|minutes)",
    re.I,
)

_GUARD_LOCK = threading.Lock()
_FRESH_LOGIN_LOCK = threading.Lock()
_MEM_UNTIL = 0.0
_MEM_FAILURES = 0
_MEM_LAST_HOST = ""
_MEM_LAST_FRESH_AT = 0.0
_MEM_ACTIVE_FRESH = 0


def is_rate_limit_only(text: Any) -> bool:
    """True for explicit HTTP 429 / rate-limit throttling messages."""
    low = str(text or "").lower()
    return any(m in low for m in _RATE_LIMIT_ONLY_MARKERS)


def is_rate_limit_or_block(text: Any) -> bool:
    """True for 429 rate limits, Cloudflare challenges, or 403/503 blocks."""
    low = str(text or "").lower()
    return any(m in low for m in _RATE_LIMIT_ONLY_MARKERS) or any(
        m in low for m in _BLOCK_MARKERS
    )


def is_dead_session(text: Any) -> bool:
    """True only when a saved SSID token is proven rejected/expired."""
    low = str(text or "").lower()
    return any(m in low for m in _DEAD_SESSION_MARKERS)


def _to_seconds(val: float, unit: str | None) -> float | None:
    if not math.isfinite(val) or val <= 0:
        return None
    u = (unit or "s").lower()
    if u.startswith("m"):
        val *= 60.0
    return min(MAX_COOLDOWN_S, max(1.0, val))


def parse_retry_after(headers: Any = None, body: str = "") -> float | None:
    """Extract Retry-After wait seconds from HTTP headers or HTML text."""
    raw_hdr: Any = None
    if headers is not None:
        try:
            if hasattr(headers, "get"):
                raw_hdr = headers.get("retry-after")
                if raw_hdr is None:
                    raw_hdr = headers.get("Retry-After")
            if raw_hdr is None and hasattr(headers, "items"):
                for k, v in headers.items():
                    if str(k).lower() == "retry-after":
                        raw_hdr = v
                        break
        except Exception:
            raw_hdr = None

    if raw_hdr is not None:
        s = str(raw_hdr).strip()
        if s:
            try:
                sec = float(s)
                if math.isfinite(sec) and sec > 0:
                    return min(MAX_COOLDOWN_S, max(1.0, sec))
            except ValueError:
                try:
                    dt = email.utils.parsedate_to_datetime(s)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    delta = (dt - datetime.now(timezone.utc)).total_seconds()
                    if math.isfinite(delta) and delta > 0:
                        return min(MAX_COOLDOWN_S, max(1.0, delta))
                except Exception:
                    pass

    snippet = str(body or "")[:4096]
    m = _TRY_AGAIN_RE.search(snippet)
    if m:
        try:
            return _to_seconds(float(m.group(1)), m.group(2))
        except ValueError:
            pass
    return None


def extract_retry_after(text: Any) -> float | None:
    """Extract embedded retry-after duration from an error message string."""
    s = str(text or "")
    m = _RETRY_AFTER_TEXT_RE.search(s)
    if m:
        try:
            return _to_seconds(float(m.group(1)), m.group(2))
        except ValueError:
            pass
    m2 = _TRY_AGAIN_RE.search(s)
    if m2:
        try:
            return _to_seconds(float(m2.group(1)), m2.group(2))
        except ValueError:
            pass
    return None


def default_state_file() -> Path:
    """Resolve the shared rate-limit state file for main + feed logins."""
    env_rl = os.environ.get("PYQUOTEX_RATE_LIMIT_FILE", "").strip()
    if env_rl:
        return Path(env_rl)
    env_data = os.environ.get("SAMRAN_DATA_DIR", "").strip()
    if env_data:
        return Path(env_data) / "login_rate_limit.json"
    env_sess = os.environ.get("PYQUOTEX_SESSION_FILE", "").strip()
    if env_sess:
        return Path(env_sess).resolve().parent / "login_rate_limit.json"
    return Path.cwd() / "login_rate_limit.json"


def _read_state(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_state(path: Path, payload: dict[str, Any]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            dir=str(path.parent),
            prefix=path.stem + "_",
            suffix=".tmp",
        )
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh)
                fh.flush()
            os.replace(tmp_name, path)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
    except Exception:
        pass


def compute_backoff_seconds(
    text: Any,
    failures: int = 1,
    retry_after: float | None = None,
) -> float:
    """Compute bounded exponential backoff for a 429 or WAF block."""
    hint = retry_after if retry_after is not None else extract_retry_after(text)
    if hint is not None and math.isfinite(hint) and hint > 0:
        return min(MAX_COOLDOWN_S, max(MIN_RATE_LIMIT_WAIT_S, float(hint)))
    step = max(0, min(10, int(failures or 1) - 1))
    base = 60.0 if is_rate_limit_only(text) else MIN_BLOCK_WAIT_S
    return min(MAX_COOLDOWN_S, base * (2 ** step))


def format_wait(seconds: float) -> str:
    """Human-readable countdown (e.g. '2m 15s' or '45s')."""
    secs = max(1, int(math.ceil(seconds)))
    if secs >= 60:
        mins, rem = divmod(secs, 60)
        return f"{mins}m {rem}s" if rem else f"{mins}m"
    return f"{secs}s"


def remaining_cooldown(
    state_file: str | Path | None = None,
    now: float | None = None,
) -> float:
    """Seconds remaining before the next fresh HTTP login is allowed."""
    now_ts = time.time() if now is None else float(now)
    path = Path(state_file) if state_file else default_state_file()
    with _GUARD_LOCK:
        until = _MEM_UNTIL
        disk = _read_state(path)
        try:
            stored = float(disk.get("until") or 0.0)
        except (TypeError, ValueError):
            stored = 0.0
        if math.isfinite(stored):
            # Ignore absurdly far-future corrupt timestamps.
            if stored - now_ts <= MAX_COOLDOWN_S * 2:
                until = max(until, stored)
        if not math.isfinite(until):
            return 0.0
        return min(MAX_COOLDOWN_S, max(0.0, until - now_ts))


def record_rate_limit(
    text: Any,
    seconds: float | None = None,
    host: str = "",
    state_file: str | Path | None = None,
    now: float | None = None,
) -> float:
    """Record a 429/block hit and extend the shared fresh-login cooldown."""
    global _MEM_UNTIL, _MEM_FAILURES, _MEM_LAST_HOST
    if not is_rate_limit_or_block(text) and seconds is None:
        return 0.0
    now_ts = time.time() if now is None else float(now)
    path = Path(state_file) if state_file else default_state_file()
    with _GUARD_LOCK:
        disk = _read_state(path)
        try:
            disk_failures = int(disk.get("failures") or 0)
        except (TypeError, ValueError):
            disk_failures = 0
        try:
            disk_until = float(disk.get("until") or 0.0)
        except (TypeError, ValueError):
            disk_until = 0.0
        if not math.isfinite(disk_until) or disk_until - now_ts > MAX_COOLDOWN_S * 2:
            disk_until = 0.0
        # Reset escalation counter after a long quiet window (30 min).
        try:
            updated_at = float(disk.get("updated_at") or 0.0)
        except (TypeError, ValueError):
            updated_at = 0.0
        if updated_at and now_ts - updated_at > 1800.0:
            failures = 1
            _MEM_FAILURES = 0
        else:
            failures = max(_MEM_FAILURES, disk_failures) + 1
        if seconds is not None:
            try:
                wait = float(seconds)
            except (TypeError, ValueError):
                wait = compute_backoff_seconds(text, failures)
            if not math.isfinite(wait) or wait <= 0:
                wait = compute_backoff_seconds(text, failures)
            else:
                wait = min(MAX_COOLDOWN_S, max(MIN_RATE_LIMIT_WAIT_S, wait))
        else:
            wait = compute_backoff_seconds(text, failures)
        until = max(_MEM_UNTIL if math.isfinite(_MEM_UNTIL) else 0.0, disk_until, now_ts + wait)
        # Never exceed MAX_COOLDOWN_S from now even with stacked hits.
        until = min(until, now_ts + MAX_COOLDOWN_S)
        _MEM_UNTIL = until
        _MEM_FAILURES = min(failures, 10)
        if host:
            _MEM_LAST_HOST = str(host)
        _write_state(
            path,
            {
                "until": until,
                "failures": _MEM_FAILURES,
                "host": _MEM_LAST_HOST,
                "updated_at": now_ts,
            },
        )
        return max(0.0, until - now_ts)


def record_login_success(
    host: str = "",
    state_file: str | Path | None = None,
) -> None:
    """Clear cooldown/escalation state after a successful fresh sign-in."""
    global _MEM_UNTIL, _MEM_FAILURES, _MEM_LAST_HOST
    path = Path(state_file) if state_file else default_state_file()
    with _GUARD_LOCK:
        _MEM_UNTIL = 0.0
        _MEM_FAILURES = 0
        if host:
            _MEM_LAST_HOST = str(host)
        try:
            if path.exists():
                path.unlink()
        except OSError:
            pass


def clear_cooldown(state_file: str | Path | None = None) -> None:
    """Explicitly clear the shared cooldown (tests / manual reset)."""
    record_login_success(state_file=state_file)


def last_fresh_login_at() -> float:
    with _GUARD_LOCK:
        return _MEM_LAST_FRESH_AT


def fresh_login_gap_remaining(gap_s: float = MIN_FRESH_LOGIN_GAP_S) -> float:
    with _GUARD_LOCK:
        return max(0.0, (_MEM_LAST_FRESH_AT + float(gap_s)) - time.time())


def mark_fresh_login_start() -> None:
    global _MEM_LAST_FRESH_AT, _MEM_ACTIVE_FRESH
    with _GUARD_LOCK:
        _MEM_LAST_FRESH_AT = time.time()
        _MEM_ACTIVE_FRESH += 1


def mark_fresh_login_end() -> None:
    global _MEM_ACTIVE_FRESH
    with _GUARD_LOCK:
        _MEM_ACTIVE_FRESH = max(0, _MEM_ACTIVE_FRESH - 1)


def is_fresh_login_active() -> bool:
    with _GUARD_LOCK:
        return _MEM_ACTIVE_FRESH > 0


def reset_in_memory_state() -> None:
    """Reset module-level memory state (for unit tests)."""
    global _MEM_UNTIL, _MEM_FAILURES, _MEM_LAST_HOST, _MEM_LAST_FRESH_AT, _MEM_ACTIVE_FRESH
    with _GUARD_LOCK:
        _MEM_UNTIL = 0.0
        _MEM_FAILURES = 0
        _MEM_LAST_HOST = ""
        _MEM_LAST_FRESH_AT = 0.0
        _MEM_ACTIVE_FRESH = 0


def acquire_fresh_login_lock(blocking: bool = False) -> bool:
    return _FRESH_LOGIN_LOCK.acquire(blocking=blocking)


def release_fresh_login_lock() -> None:
    try:
        _FRESH_LOGIN_LOCK.release()
    except RuntimeError:
        pass
