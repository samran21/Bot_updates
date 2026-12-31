import asyncio
import email.utils
import inspect
import math
import random
import re
import sys
from datetime import datetime, timezone
from typing import Any

from bs4.element import AttributeValueList

from pyquotex._api._waits import backoff_sleep
from pyquotex.config import update_session
from pyquotex.network import login_guard
from pyquotex.network.navigator import Browser
from pyquotex.utils import json_utils as json

_CAPTCHA_MARKERS = (
    "cf-turnstile", "g-recaptcha", "h-captcha", "hcaptcha",
    "recaptcha", "captcha",
)
_RATE_LIMIT_BODY_MARKERS = (
    "too many requests", "too many attempts", "too many login attempts",
    "error 1015", "you are being rate limited", "rate limit exceeded",
)
_CREDENTIAL_MARKERS = (
    "these credentials do not match", "credentials do not match",
    "invalid email or password", "invalid email", "incorrect password",
    "wrong password", "password is incorrect", "email or password is incorrect",
)
_TRY_AGAIN_BODY_RE = re.compile(
    r"(?:try|wait|please retry)[\s\w]{0,20}?(?:in|for)\s+(\d+(?:\.\d+)?)\s*(s|sec|secs|seconds|m|min|mins|minutes)",
    re.I,
)


def _parse_retry_after_value(headers: Any = None, html: str = "") -> float | None:
    """Extract Retry-After seconds from response headers or body text."""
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
                    return min(900.0, max(1.0, sec))
            except ValueError:
                try:
                    dt = email.utils.parsedate_to_datetime(s)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    delta = (dt - datetime.now(timezone.utc)).total_seconds()
                    if math.isfinite(delta) and delta > 0:
                        return min(900.0, max(1.0, delta))
                except Exception:
                    pass
    m = _TRY_AGAIN_BODY_RE.search(str(html or "")[:4096])
    if m:
        try:
            val = float(m.group(1))
            if m.group(2).lower().startswith("m"):
                val *= 60.0
            if math.isfinite(val) and val > 0:
                return min(900.0, max(1.0, val))
        except ValueError:
            pass
    return None


def _sanitized_excerpt(html: str, limit: int = 140) -> str:
    text = re.sub(r"<script.*?</script>|<style.*?</style>", " ",
                  str(html or ""), flags=re.I | re.S)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    # Kabhi token/cookie jaisi lambi value screen par na jaye.
    text = re.sub(r"[A-Za-z0-9_\-]{24,}", "[hidden]", text)
    return text[:limit]


def _extract_csrf_token(html: str) -> str | None:
    """Extract Laravel CSRF token from input, meta tag, or inline JSON."""
    raw = str(html or "")
    if not raw:
        return None
    patterns = (
        r'name=["\']_token["\'][^>]*value=["\']([^"\']+)',
        r'value=["\']([^"\']+)["\'][^>]*name=["\']_token["\']',
        r'name=["\']csrf-token["\'][^>]*content=["\']([^"\']+)',
        r'content=["\']([^"\']+)["\'][^>]*name=["\']csrf-token["\']',
        r'"_token"\s*:\s*"([^"]+)"',
        r'"csrfToken"\s*:\s*"([^"]+)"',
    )
    for pat in patterns:
        m = re.search(pat, raw, flags=re.I)
        if m and m.group(1).strip():
            return m.group(1).strip()
    return None


def _is_cf_block_html(low: str, headers: Any = None) -> bool:
    """True only for actual Cloudflare/WAF block pages, not CDN script URLs."""
    try:
        if headers and str(headers.get("cf-mitigated", "")).lower() == "challenge":
            return True
    except Exception:
        pass
    markers = (
        "just a moment",
        "checking your browser",
        "cf-chl-",
        "challenge-platform",
        "cf-mitigated",
        "attention required! | cloudflare",
        "sorry, you have been blocked",
        "access denied",
        "cloudflare ray id",
    )
    return any(m in low for m in markers)


def classify_login_failure(html: str = "", status_code: int = 0,
                           host: str = "", headers: Any = None) -> str:
    """Asal wajah, code prefix ke saath. Har nakami ghalat
    password nahi hoti: captcha/OTP/block alag pehchano, aur
    auth_failed sirf tab jab page khud credentials reject kare."""
    low = str(html or "").lower()
    where = f" on {host}" if host else ""
    code = int(status_code or 0)
    if any(m in low for m in _CAPTCHA_MARKERS):
        return ("captcha_required: Quotex requires CAPTCHA on this "
                "login — paste SSID/Cookies from browser to connect.")
    if "keep_code" in low or 'name="code"' in low or "name='code'" in low:
        return "otp_required: 2FA PIN required."
    if code == 429 or any(m in low for m in _RATE_LIMIT_BODY_MARKERS):
        retry_after = _parse_retry_after_value(headers, html)
        hint = f" (retry after {int(math.ceil(retry_after))}s)" if retry_after else ""
        http_note = f" (HTTP {code})" if code else ""
        return f"rate_limited: Sign-in rate limited{http_note}{where}{hint}."
    if code in (403, 503) or _is_cf_block_html(low, headers):
        retry_after = _parse_retry_after_value(headers, html)
        hint = f" (retry after {int(math.ceil(retry_after))}s)" if retry_after else ""
        return (f"blocked: Sign-in page blocked "
                f"(HTTP {code}){where}{hint}.")
    if any(m in low for m in _CREDENTIAL_MARKERS):
        return "auth_failed: Invalid email or password."
    excerpt = _sanitized_excerpt(html)
    return (f"login_rejected: Quotex rejected sign-in "
            f"(HTTP {code}){where}."
            + (f" {excerpt}" if excerpt else ""))


class Login(Browser):
    """Class for Quotex login resource with per-account proxy & stealth headers."""

    url: str = ""
    cookies: str | None = None
    ssid: str | None = None

    def __init__(self, api: Any, *args: Any, **kwargs: Any):
        kwargs.setdefault("proxies", getattr(api, "proxies", None))
        kwargs.setdefault("stealth_profile", getattr(api, "stealth_profile", None))
        super().__init__(*args, **kwargs)
        self.api = api
        self.html: Any = None
        self.headers: dict[str, str] = self.get_headers()
        self.full_url: str = f"{api.https_url}/{api.lang}"

    def _ch_headers(self, headers: dict[str, str]) -> dict[str, str]:
        if self.stealth_profile.sec_ch_ua:
            headers["Sec-CH-UA"] = self.stealth_profile.sec_ch_ua
            headers["Sec-CH-UA-Mobile"] = self.stealth_profile.sec_ch_ua_mobile or "?0"
            headers["Sec-CH-UA-Platform"] = self.stealth_profile.sec_ch_ua_platform or '"Windows"'
        return headers

    def _nav_headers(self, referer: str | None = None, site: str = "same-origin") -> dict[str, str]:
        """Top-level document navigation headers matching active TLS profile."""
        headers = {
            "Accept": (
                "text/html,application/xhtml+xml,application/xml;q=0.9,"
                "image/avif,image/webp,image/apng,*/*;q=0.8"
            ),
            "Accept-Language": self.stealth_profile.accept_language,
            "Upgrade-Insecure-Requests": "1",
            "Sec-Fetch-Site": site,
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-User": "?1",
        }
        if referer and site != "none":
            headers["Referer"] = referer
        return self._ch_headers(headers)

    def _xhr_headers(self, referer: str) -> dict[str, str]:
        """Headers for same-origin modal partial fetches (no iframe/Sec-Fetch-User)."""
        headers = {
            "Accept": "text/html, */*; q=0.01",
            "Accept-Language": self.stealth_profile.accept_language,
            "Referer": referer,
            "X-Requested-With": "XMLHttpRequest",
            "Sec-Fetch-Site": "same-origin",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Dest": "empty",
        }
        return self._ch_headers(headers)

    def _form_headers(self, referer: str) -> dict[str, str]:
        """Headers sent when submitting an HTML form (POST)."""
        headers = self._nav_headers(referer, site="same-origin")
        headers.update({
            "Origin": self.api.https_url,
            "Content-Type": "application/x-www-form-urlencoded",
            "Cache-Control": "max-age=0",
        })
        return headers

    def _failure(self) -> str:
        resp = self.response
        return classify_login_failure(
            getattr(resp, "text", "") or "",
            getattr(resp, "status_code", 0) or 0,
            getattr(self.api, "host", ""),
            getattr(resp, "headers", None))

    async def get_sign_page(self):
        headers = self._nav_headers(referer=None, site="none")
        response = await self.send_request(
            method="GET",
            url=self.full_url,
            headers=headers,
        )

        if not response.is_success:
            return response

        cookies_dict = dict(response.cookies)
        cookies_str = "; ".join([f"{key}={value}" for key, value in cookies_dict.items()])
        self.cookies = self.get_cookies() or cookies_str
        return response

    async def get_token(self) -> None | str | AttributeValueList:
        # 1. Reuse CSRF token already present on landing page (avoids extra request).
        home_raw = getattr(self.response, "text", "") or ""
        tok = _extract_csrf_token(home_raw)
        if tok:
            return tok

        # 2. Try /sign-in/modal/ with accurate same-origin XHR headers.
        req_headers = self._xhr_headers(self.full_url)
        if not self.get_cookies() and self.cookies:
            req_headers["Cookie"] = self.cookies
        modal_resp = await self.send_request(
            "GET",
            f"{self.full_url}/sign-in/modal/",
            headers=req_headers,
        )
        if modal_resp is not None:
            self.response = modal_resp
        if self.is_cloudflare_challenge():
            return None
        tok = _extract_csrf_token(self.response.text if self.response else "")
        if tok:
            return tok

        # 3. Fallback to full /sign-in page if modal returned no token (e.g. 404/layout change).
        if self.response is not None and self.response.status_code not in (403, 429, 503):
            await asyncio.sleep(random.uniform(0.25, 0.55))
            page_headers = self._nav_headers(referer=self.full_url, site="same-origin")
            if not self.get_cookies() and self.cookies:
                page_headers["Cookie"] = self.cookies
            page_resp = await self.send_request(
                "GET",
                f"{self.full_url}/sign-in",
                headers=page_headers,
            )
            if page_resp is not None:
                self.response = page_resp
            if self.is_cloudflare_challenge():
                return None
            return _extract_csrf_token(self.response.text if self.response else "")
        return None

    async def awaiting_pin(
        self,
        data: dict[str, Any],
        input_message: str,
    ) -> None:
        data["keep_code"] = 1
        try:
            if self.api.on_otp_callback:
                if inspect.iscoroutinefunction(self.api.on_otp_callback):
                    code = await self.api.on_otp_callback(input_message)
                else:
                    # Sync prompt (input/getpass) must not block loop.
                    code = await asyncio.to_thread(
                        self.api.on_otp_callback, input_message)
            else:
                raise RuntimeError(
                    "otp_required: 2FA PIN required; "
                    "no OTP callback configured.")

            code = str(code or "").strip()
            if not code.isdigit():
                raise RuntimeError(
                    "otp_required: invalid 2FA PIN.")
            data["code"] = code
        except KeyboardInterrupt:
            raise  # caller decides; never sys.exit from library code

        await backoff_sleep(0)
        self.response = await self.send_request(
            method="POST",
            url=f"{self.full_url}/sign-in/modal/",
            data=data,
            headers=self._form_headers(f"{self.full_url}/sign-in/modal/"),
        )

    async def get_profile(self):
        headers = {
            "Referer": f"{self.api.https_url}/{self.api.lang}/trade",
            "Cookie": self.api.session_data.get("cookies") or self.get_cookies(),
        }
        response = await self.send_request(
            method="GET",
            url=f"{self.api.https_url}/api/v1/cabinets/digest",
            headers=headers,
        )
        if response.is_success:
            try:
                data = response.json().get("data", {})
                if data.get("token"):
                    self.ssid = data.get("token")
                    self.api.session_data["token"] = self.ssid
            except Exception:
                pass
        return response

    async def get_settings(self) -> tuple[Any, dict[str, Any] | None]:
        raw_html = self.response.text if self.response else ""
        self.cookies = self.get_cookies() or self.cookies or ""
        settings_data: dict[str, Any] | None = None

        # raw_decode from the first '{' so nested objects are not
        # truncated by a non-greedy regex.
        m = re.search(r"window\.settings\s*=\s*", raw_html)
        if m:
            try:
                import json as _stdlib_json

                settings_data, _ = _stdlib_json.JSONDecoder().raw_decode(
                    raw_html[m.end():].lstrip())
            except Exception:
                settings_data = None

        # Legacy script tag fallback
        if settings_data is None and raw_html:
            try:
                for tag in self.get_soup().find_all("script", {"type": "text/javascript"}):
                    txt = tag.get_text() or ""
                    if "window.settings" in txt:
                        cleaned = re.sub(r"^.*?window\.settings\s*=\s*", "", txt.strip(), flags=re.S)
                        cleaned = cleaned.rstrip("; \n\r")
                        settings_data = json.loads(cleaned)
                        break
            except Exception:
                settings_data = None

        self.ssid = settings_data.get("token") if isinstance(settings_data, dict) else None

        # Fallback to /api/v1/cabinets/digest if inline window.settings was absent
        if not self.ssid:
            self.api.session_data["cookies"] = self.cookies
            await self.get_profile()

        if self.ssid:
            self.api.session_data["cookies"] = self.cookies
            self.api.session_data["token"] = self.ssid
            self.api.session_data["user_agent"] = self.headers.get(
                "User-Agent", self.stealth_profile.user_agent
            )
            update_session(self.api.username, self.api.session_data)

        return self.response, settings_data

    async def _post(self, data: dict[str, Any]) -> tuple[bool, str]:
        """Send post-request for Quotex API login http resource."""
        self.response = await self.send_request(
            method="POST",
            url=f"{self.full_url}/sign-in/",
            data=data,
            headers=self._form_headers(f"{self.full_url}/sign-in/modal/"),
        )
        if self.is_cloudflare_challenge():
            return False, self._failure()

        # Captcha or rate-limit page par keep_code/soup ka intezar nahi:
        # asal wajah foran wapas, taake retry loop na chale.
        _low = (self.response.text or "").lower() if self.response else ""
        if any(m in _low for m in _CAPTCHA_MARKERS) or any(
            m in _low for m in _RATE_LIMIT_BODY_MARKERS
        ):
            return False, self._failure()

        if self.response is not None and self.response.status_code >= 400:
            return False, self._failure()
        try:
            _soup = self.get_soup()
        except Exception:
            return False, self._failure()
        required_keep_code = _soup.find("input", {"name": "keep_code"})
        if required_keep_code:
            auth_body = _soup.find("main", {"class": "auth__body"})
            input_message = (
                f'{auth_body.find("p").text}: '
                if auth_body and auth_body.find("p")
                else "Enter the 2FA PIN sent to your email: "
            )
            await self.awaiting_pin(data, input_message)

        await backoff_sleep(0)
        return await self.success_login()

    async def success_login(self) -> tuple[bool, str]:
        if self.response is None:
            return False, "No response received."

        if self.is_cloudflare_challenge():
            return False, self._failure()

        # Exact path segment, not substring: /tradeoffs or
        # ?next=trade must not count as a successful login.
        from urllib.parse import urlparse

        segments = [seg for seg in urlparse(str(self.response.url)).path.split("/") if seg]
        if "trade" in segments:
            await self.get_settings()
            if not self.ssid:
                return False, "Logged in but failed to extract SSID token."
            return True, "Login successful."

        # get_soup() HTTP>=400 par raise karta hai; error page ko
        # seedha classify karo taake asal wajah gum na ho.
        return False, self._failure()

    def _record_outcome(self, ok: bool, msg: str) -> None:
        host = getattr(self.api, "host", "")
        if ok:
            login_guard.record_login_success(host=host)
            return
        if login_guard.is_rate_limit_or_block(msg):
            resp = self.response
            hint = _parse_retry_after_value(
                getattr(resp, "headers", None),
                getattr(resp, "text", "") or "",
            )
            login_guard.record_rate_limit(msg, seconds=hint, host=host)

    async def __call__(
        self,
        username: str,
        password: str,
        user_data_dir: str | None = None,
    ) -> tuple[bool, str]:
        """Perform browser-impersonated Quotex HTTP login."""
        # Fast-fail before touching /sign-in/ if a 429/block cooldown is active.
        wait = login_guard.remaining_cooldown()
        if wait > 0:
            when = login_guard.format_wait(wait)
            return (
                False,
                f"rate_limited: Sign-in paused — retry in {when} (retry after {int(math.ceil(wait))}s).",
            )

        gap = login_guard.fresh_login_gap_remaining()
        if gap > 0:
            await asyncio.sleep(min(gap, login_guard.MIN_FRESH_LOGIN_GAP_S))

        # Re-check after spacing sleep in case another account just hit 429.
        wait = login_guard.remaining_cooldown()
        if wait > 0:
            when = login_guard.format_wait(wait)
            return (
                False,
                f"rate_limited: Sign-in paused — retry in {when} (retry after {int(math.ceil(wait))}s).",
            )

        login_guard.mark_fresh_login_start()
        try:
            home = await self.get_sign_page()
            if self.is_cloudflare_challenge() or not home.is_success:
                msg = self._failure()
                self._record_outcome(False, msg)
                return False, msg

            # Humanized pause between landing page and modal fetch
            await asyncio.sleep(random.uniform(0.45, 1.05))
            csrf_token = await self.get_token()
            if not csrf_token:
                # CSRF na milna ghalat password nahi aur lazmi WAF block bhi nahi:
                # pehle actual block/captcha/429 classify karo, warna login_rejected.
                msg = self._failure()
                if msg.startswith("login_rejected"):
                    status_code = self.response.status_code if self.response else 0
                    msg = (f"login_rejected: Sign-in form unavailable "
                           f"(HTTP {status_code}) on {self.api.host}. "
                           "Paste SSID/Cookies from browser to connect.")
                self._record_outcome(False, msg)
                return False, msg

            await asyncio.sleep(random.uniform(0.40, 0.95))
            data = {
                "_token": csrf_token,
                "email": username,
                "password": password,
                "remember": 1,
            }
            ok, msg = await self._post(data)
            self._record_outcome(ok, msg)
            return ok, msg
        except Exception as exc:
            msg = str(exc)
            if login_guard.is_rate_limit_or_block(msg):
                self._record_outcome(False, msg)
            if msg.startswith(("otp_required", "captcha_required",
                               "blocked", "rate_limited",
                               "auth_failed", "login_rejected")):
                return False, msg
            return False, f"Login request error on {self.api.host}: {exc}"
        finally:
            login_guard.mark_fresh_login_end()
