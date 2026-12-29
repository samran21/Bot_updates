"""Stealth browser fingerprint profiles and anti-block helpers for pyquotex.

Ensures every account uses a matched TLS/HTTP2 ``curl_cffi`` impersonation
profile paired with a consistent User-Agent, Accept-Language, and Sec-CH-UA
headers so Cloudflare and broker anti-bot checks do not observe mismatched
fingerprints or identical signatures across multiple feed accounts.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from typing import Any

DEFAULT_HOST_FALLBACKS: tuple[str, ...] = (
    "qxbroker.com",
    "market-qx.info",
    "quotex.io",
    "market-qx.pro",
    "quotex.com",
)


@dataclass(frozen=True, slots=True)
class BrowserProfile:
    name: str
    impersonate: str
    user_agent: str
    accept_language: str
    sec_ch_ua: str | None = None
    sec_ch_ua_mobile: str | None = None
    sec_ch_ua_platform: str | None = None

    def base_headers(self) -> dict[str, str]:
        headers = {
            "User-Agent": self.user_agent,
            "Accept-Language": self.accept_language,
        }
        if self.sec_ch_ua:
            headers["Sec-CH-UA"] = self.sec_ch_ua
        if self.sec_ch_ua_mobile:
            headers["Sec-CH-UA-Mobile"] = self.sec_ch_ua_mobile
        if self.sec_ch_ua_platform:
            headers["Sec-CH-UA-Platform"] = self.sec_ch_ua_platform
        return headers


STEALTH_PROFILES: dict[str, BrowserProfile] = {
    "chrome124_win": BrowserProfile(
        name="chrome124_win",
        impersonate="chrome124",
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
        accept_language="en-US,en;q=0.9",
        sec_ch_ua='"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"Windows"',
    ),
    "chrome120_win": BrowserProfile(
        name="chrome120_win",
        impersonate="chrome120",
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
        accept_language="en-GB,en-US;q=0.9,en;q=0.8",
        sec_ch_ua='"Not_A Brand";v="8", "Chromium";v="120", "Google Chrome";v="120"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"Windows"',
    ),
    "chrome120_mac": BrowserProfile(
        name="chrome120_mac",
        impersonate="chrome120",
        user_agent=(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
        accept_language="en-US,en;q=0.9",
        sec_ch_ua='"Not_A Brand";v="8", "Chromium";v="120", "Google Chrome";v="120"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"macOS"',
    ),
    "edge101_win": BrowserProfile(
        name="edge101_win",
        impersonate="edge101",
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/101.0.4951.64 Safari/537.36 Edg/101.0.1210.53"
        ),
        accept_language="en-US,en;q=0.9",
        sec_ch_ua='" Not A;Brand";v="99", "Chromium";v="101", "Microsoft Edge";v="101"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"Windows"',
    ),
    "firefox133_win": BrowserProfile(
        name="firefox133_win",
        impersonate="firefox133",
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) "
            "Gecko/20100101 Firefox/133.0"
        ),
        accept_language="en-US,en;q=0.5",
    ),
    "firefox133_mac": BrowserProfile(
        name="firefox133_mac",
        impersonate="firefox133",
        user_agent=(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 14.4; rv:133.0) "
            "Gecko/20100101 Firefox/133.0"
        ),
        accept_language="en-US,en;q=0.7,en-GB;q=0.3",
    ),
    "safari17_mac": BrowserProfile(
        name="safari17_mac",
        impersonate="safari17_0",
        user_agent=(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_4_1) AppleWebKit/605.1.15 "
            "(KHTML, like Gecko) Version/17.4.1 Safari/605.1.15"
        ),
        accept_language="en-US,en;q=0.9",
    ),
}

_PROFILE_ORDER: tuple[str, ...] = tuple(STEALTH_PROFILES.keys())


def select_profile(
    seed: str | None = None,
    preferred: str | None = None,
    rotation_offset: int = 0,
) -> BrowserProfile:
    """Select a consistent, realistic browser fingerprint profile.

    Priority:
    1. Explicit ``preferred`` name (if not ``"auto"``).
    2. ``PYQUOTEX_BROWSER_PROFILE`` or ``PYQUOTEX_IMPERSONATE`` env var.
    3. Deterministic SHA-256 hash of ``seed`` (email / worker ID) so each
       account maintains a distinct, stable device identity across reconnects.
    """
    candidates = [
        (preferred or "").strip(),
        os.environ.get("PYQUOTEX_BROWSER_PROFILE", "").strip(),
        os.environ.get("PYQUOTEX_IMPERSONATE", "").strip(),
    ]
    for cand in candidates:
        if not cand or cand.lower() == "auto":
            continue
        if cand in STEALTH_PROFILES:
            if rotation_offset == 0:
                return STEALTH_PROFILES[cand]
            idx = (_PROFILE_ORDER.index(cand) + rotation_offset) % len(_PROFILE_ORDER)
            return STEALTH_PROFILES[_PROFILE_ORDER[idx]]
        # Match by impersonate tag (e.g. "firefox133" or "chrome124")
        for prof in STEALTH_PROFILES.values():
            if prof.impersonate == cand:
                if rotation_offset == 0:
                    return prof
                idx = (_PROFILE_ORDER.index(prof.name) + rotation_offset) % len(_PROFILE_ORDER)
                return STEALTH_PROFILES[_PROFILE_ORDER[idx]]

    if seed:
        digest = hashlib.sha256(seed.encode("utf-8")).digest()
        base_idx = int.from_bytes(digest[:4], "big") % len(_PROFILE_ORDER)
    else:
        base_idx = 0
    chosen = _PROFILE_ORDER[(base_idx + rotation_offset) % len(_PROFILE_ORDER)]
    return STEALTH_PROFILES[chosen]


def _validate_proxy_url(value: str) -> str:
    """Fail closed on a malformed proxy instead of silently going direct."""
    from urllib.parse import urlparse

    p = str(value).strip()
    parsed = urlparse(p)
    if parsed.scheme not in ("http", "https", "socks5", "socks5h") \
            or not parsed.hostname:
        raise ValueError(
            "Invalid proxy URL (expected scheme://host[:port]): "
            f"{parsed.scheme or '?'}://{parsed.hostname or '?'}")
    try:
        _ = parsed.port  # raises on out-of-range / non-numeric port
    except ValueError as exc:
        raise ValueError(f"Invalid proxy port in proxy URL: {exc}") from exc
    return p


def normalize_proxies(proxies: dict[str, str] | str | None) -> dict[str, str] | None:
    """Normalize a proxy URL string or mapping into curl_cffi dict format.

    A configured-but-invalid proxy raises ValueError: falling back to
    a direct connection would leak the real IP the proxy was meant
    to hide (fail-open).
    """
    if proxies is None:
        return None
    if isinstance(proxies, str):
        if not proxies.strip():
            return None
        p = _validate_proxy_url(proxies)
        return {"http": p, "https": p}
    if isinstance(proxies, dict):
        cleaned = {}
        for k, v in proxies.items():
            if v is None or not str(v).strip():
                continue
            if str(k) not in ("http", "https", "all"):
                raise ValueError(f"Invalid proxy scheme key: {k!r}")
            cleaned[str(k)] = _validate_proxy_url(str(v))
        return cleaned or None
    raise ValueError(f"Invalid proxies value type: {type(proxies).__name__}")


def looks_like_block_response(status_code: int, headers: Any, body_text: str) -> bool:
    """Detect Cloudflare Turnstile/managed challenge or WAF block responses."""
    if status_code in (403, 429, 503):
        return True
    try:
        if headers and str(headers.get("cf-mitigated", "")).lower() == "challenge":
            return True
    except Exception:
        pass
    snippet = (body_text or "")[:4096].lower()
    markers = (
        "just a moment",
        "checking your browser",
        "cf-chl-",
        "challenge-platform",
        "attention required! | cloudflare",
        "access denied",
        "sorry, you have been blocked",
    )
    return any(m in snippet for m in markers)
