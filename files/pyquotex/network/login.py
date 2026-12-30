import asyncio
import inspect
import random
import re
import sys
from typing import Any

from bs4.element import AttributeValueList

from pyquotex._api._waits import backoff_sleep
from pyquotex.config import update_session
from pyquotex.network.navigator import Browser
from pyquotex.utils import json_utils as json

_CAPTCHA_MARKERS = (
    "cf-turnstile", "g-recaptcha", "h-captcha", "hcaptcha",
    "recaptcha", "captcha",
)
_CREDENTIAL_MARKERS = (
    "these credentials do not match", "credentials do not match",
    "invalid email or password", "invalid email", "incorrect password",
    "wrong password", "password is incorrect", "email or password is incorrect",
)


def _sanitized_excerpt(html: str, limit: int = 140) -> str:
    text = re.sub(r"<script.*?</script>|<style.*?</style>", " ",
                  str(html or ""), flags=re.I | re.S)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    # Kabhi token/cookie jaisi lambi value screen par na jaye.
    text = re.sub(r"[A-Za-z0-9_\-]{24,}", "[hidden]", text)
    return text[:limit]


def classify_login_failure(html: str = "", status_code: int = 0,
                           host: str = "") -> str:
    """Asal wajah, code prefix ke saath. Har nakami ghalat
    password nahi hoti: captcha/OTP/block alag pehchano, aur
    auth_failed sirf tab jab page khud credentials reject kare."""
    low = str(html or "").lower()
    where = f" on {host}" if host else ""
    if any(m in low for m in _CAPTCHA_MARKERS):
        return ("captcha_required: Quotex requires CAPTCHA on this "
                "login — paste SSID/Cookies from browser to connect.")
    if "keep_code" in low or 'name="code"' in low or "name='code'" in low:
        return "otp_required: 2FA PIN required."
    if int(status_code or 0) == 429:
        return f"rate_limited: Sign-in rate limited (HTTP 429){where}."
    if int(status_code or 0) in (403, 503) or "just a moment" in low \
            or "cf-mitigated" in low or "cloudflare" in low:
        return (f"blocked: Sign-in page blocked "
                f"(HTTP {int(status_code or 0)}){where}.")
    if any(m in low for m in _CREDENTIAL_MARKERS):
        return "auth_failed: Invalid email or password."
    excerpt = _sanitized_excerpt(html)
    return (f"login_rejected: Quotex rejected sign-in "
            f"(HTTP {int(status_code or 0)}){where}."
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

    def _nav_headers(self, referer: str) -> dict[str, str]:
        """Browser-consistent navigation headers matching the active TLS fingerprint."""
        headers = {
            "Accept": (
                "text/html,application/xhtml+xml,application/xml;q=0.9,"
                "image/avif,image/webp,image/apng,*/*;q=0.8"
            ),
            "Accept-Language": self.stealth_profile.accept_language,
            "Referer": referer,
            "Upgrade-Insecure-Requests": "1",
            "Sec-Fetch-Site": "same-origin",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Dest": "iframe",
            "Sec-Fetch-User": "?1",
        }
        if self.stealth_profile.sec_ch_ua:
            headers["Sec-CH-UA"] = self.stealth_profile.sec_ch_ua
            headers["Sec-CH-UA-Mobile"] = self.stealth_profile.sec_ch_ua_mobile or "?0"
            headers["Sec-CH-UA-Platform"] = self.stealth_profile.sec_ch_ua_platform or '"Windows"'
        return headers

    def _form_headers(self, referer: str) -> dict[str, str]:
        """Headers sent when submitting an HTML form (POST)."""
        headers = self._nav_headers(referer)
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
            getattr(self.api, "host", ""))

    async def get_sign_page(self):
        headers = self._nav_headers(self.api.https_url)
        headers["Sec-Fetch-Dest"] = "document"
        headers["Sec-Fetch-Site"] = "none"
        response = await self.send_request(
            method="GET",
            url=self.full_url,
            headers=headers,
        )

        if not response.is_success:
            return response

        cookies_dict = dict(response.cookies)
        cookies_str = "; ".join([f"{key}={value}" for key, value in cookies_dict.items()])
        self.cookies = cookies_str or self.get_cookies()
        return response

    async def get_token(self) -> None | str | AttributeValueList:
        self.headers["Cookie"] = self.cookies or self.get_cookies() or ""
        await self.send_request(
            "GET",
            f"{self.full_url}/sign-in/modal/",
            headers=self._nav_headers(f"{self.full_url}/sign-in"),
        )
        if self.is_cloudflare_challenge():
            return None
        # Error/captcha page par get_soup raise karta hai; token
        # regex se lo, na mile to caller asal wajah classify kare.
        raw = self.response.text if self.response else ""
        m = re.search(r'name=["\']_token["\'][^>]*value=["\']([^"\']+)', raw or "")
        if not m:
            m = re.search(r'value=["\']([^"\']+)["\'][^>]*name=["\']_token["\']', raw or "")
        return m.group(1) if m else None

    async def awaiting_pin(
        self,
        data: dict[str, Any],
        input_message: str,
    ) -> None:
        self.headers["Content-Type"] = "application/x-www-form-urlencoded"
        self.headers["Referer"] = f"{self.full_url}/sign-in/modal/"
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

        # Captcha page par keep_code/soup ka intezar nahi: asal
        # wajah foran wapas, taake feed loop retry na kare.
        _low = (self.response.text or "").lower() if self.response else ""
        if any(m in _low for m in _CAPTCHA_MARKERS):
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

    async def __call__(
        self,
        username: str,
        password: str,
        user_data_dir: str | None = None,
    ) -> tuple[bool, str]:
        """Perform browser-impersonated Quotex HTTP login."""
        try:
            home = await self.get_sign_page()
            if self.is_cloudflare_challenge() or not home.is_success:
                return False, self._failure()

            # Humanized pause between landing page and modal fetch
            await asyncio.sleep(random.uniform(0.35, 0.85))
            csrf_token = await self.get_token()
            if not csrf_token:
                # CSRF na milna ghalat password nahi: captcha/block
                # page classify karo, warna blocked samjho.
                msg = self._failure()
                if msg.startswith("login_rejected"):
                    status_code = self.response.status_code if self.response else 0
                    msg = (f"blocked: Sign-in form unavailable "
                           f"(HTTP {status_code}) on {self.api.host}.")
                return False, msg

            await asyncio.sleep(random.uniform(0.30, 0.75))
            data = {
                "_token": csrf_token,
                "email": username,
                "password": password,
                "remember": 1,
            }
            return await self._post(data)
        except Exception as exc:
            msg = str(exc)
            if msg.startswith(("otp_required", "captcha_required",
                               "blocked", "rate_limited",
                               "auth_failed", "login_rejected")):
                return False, msg
            return False, f"Login request error on {self.api.host}: {exc}"
