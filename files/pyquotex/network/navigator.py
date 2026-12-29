"""Async HTTP browser client using curl_cffi for Quotex API communication."""
import asyncio
import logging
import re
from urllib.parse import urlparse
from typing import Any, Optional

from bs4 import BeautifulSoup
from curl_cffi.requests import AsyncSession, Response
from typing_extensions import Self

from pyquotex.network.ssl_utils import CIPHER_SUITE_CHROME, create_ssl_context
from pyquotex.network.stealth import (
    BrowserProfile,
    looks_like_block_response,
    normalize_proxies,
    select_profile,
)

logger = logging.getLogger("Browser")
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))
    logger.addHandler(_handler)


def _redact_proxy(value: Any) -> str:
    """Proxy for logs without embedded credentials."""
    if not value:
        return "none"
    text = str(value)
    return re.sub(r"(://)[^/@\s]+@", r"\1[redacted]@", text)

USER_AGENT_DEFAULT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

# Patch Response class to support is_success property if absent
if not hasattr(Response, "is_success"):
    Response.is_success = property(lambda self: 200 <= self.status_code < 300)
if not hasattr(Response, "is_redirect"):
    Response.is_redirect = property(
        lambda self: 300 <= self.status_code < 400 or self.status_code in (301, 302, 303, 307, 308)
    )


class Browser:
    """Async HTTP client wrapping curl_cffi.requests.AsyncSession with per-account
    TLS impersonation, matched browser headers, cookies, and proxy support."""

    def __init__(self, *args: Any, **kwargs: Any):
        self.response: Optional[Response] = None
        self.default_headers: Optional[dict[str, str]] = None
        self.source_address: Any = kwargs.pop("source_address", None)
        self.server_hostname: Optional[str] = kwargs.pop("server_hostname", None)
        self.proxies: Optional[dict[str, str] | str] = kwargs.pop("proxies", None)
        self.debug: bool = kwargs.pop("debug", False)

        profile = kwargs.pop("stealth_profile", None)
        impersonate_arg = kwargs.pop("impersonate", None)
        if isinstance(profile, BrowserProfile):
            self.stealth_profile = profile
        else:
            self.stealth_profile = select_profile(preferred=impersonate_arg)
        self.impersonate: str = impersonate_arg or self.stealth_profile.impersonate

        # SSL context kept for callers that inspect it; hostname
        # verification is never disabled (server_hostname does not
        # waive it). curl_cffi does its own TLS, so ensure_client
        # also passes verify=True explicitly.
        self._ssl_context = create_ssl_context(cipher_suite=CIPHER_SUITE_CHROME)
        self._ssl_context.check_hostname = True
        self._request_lock = asyncio.Lock()

        self.headers = self.get_headers() or {}
        self._client: Optional[AsyncSession] = None

        if self.debug:
            logger.setLevel(logging.DEBUG)

    async def ensure_client(self) -> AsyncSession:
        """Ensures that a curl_cffi AsyncSession instance is available and configured."""
        if (
            self._client is None
            or getattr(self._client, "_closed", False) is True
            or getattr(self._client, "is_closed", False) is True
        ):
            client_kwargs: dict[str, Any] = {
                "headers": self.headers,
                "timeout": 30.0,
                "allow_redirects": True,
                "impersonate": self.impersonate,
                "verify": True,  # cert + hostname verification on
            }

            norm_proxies = normalize_proxies(self.proxies)
            if norm_proxies:
                client_kwargs["proxies"] = norm_proxies

            cookie_header = self.headers.get("Cookie")
            if cookie_header:
                cookies_dict = {}
                for item in cookie_header.split(";"):
                    if "=" in item:
                        k, v = item.strip().split("=", 1)
                        if k.strip():
                            cookies_dict[k.strip()] = v.strip()
                if cookies_dict:
                    client_kwargs["cookies"] = cookies_dict

            try:
                self._client = AsyncSession(**client_kwargs)
            except Exception as exc:
                # Graceful fallback if installed curl_cffi lacks a newer impersonate profile
                if self.impersonate != "chrome120":
                    logger.warning(
                        "curl_cffi impersonate=%s unavailable (%s); falling back to chrome120",
                        self.impersonate,
                        exc,
                    )
                    self.impersonate = "chrome120"
                    client_kwargs["impersonate"] = "chrome120"
                    self._client = AsyncSession(**client_kwargs)
                else:
                    raise

        return self._client

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        pass

    async def __aenter__(self) -> Self:
        await self.ensure_client()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the underlying client."""
        if self._client and not getattr(self._client, "_closed", False):
            try:
                await self._client.close()
            except Exception as e:
                logger.debug(f"Error closing AsyncSession: {e}")
            finally:
                self._client = None

    def get_headers(self) -> dict[str, str]:
        self.default_headers = self.stealth_profile.base_headers()
        return dict(self.default_headers)

    def set_headers(self, headers: dict[str, str] | None = None) -> None:
        if self.default_headers:
            self.headers.update(self.default_headers)
        if headers:
            cleaned_headers = {k: v for k, v in headers.items() if v is not None}
            self.headers.update(cleaned_headers)

        if self._client and not getattr(self._client, "_closed", False):
            self._client.headers.update(self.headers)

    def get_cookies(self) -> str:
        """Get cookies as semicolon-separated string from the client jar."""
        if not self._client:
            return ""
        return "; ".join(
            f"{cookie.name}={cookie.value}" for cookie in self._client.cookies.jar
        )

    def is_cloudflare_challenge(self) -> bool:
        """True when the last response is a Cloudflare JS/managed challenge or WAF block."""
        if self.response is None:
            return False
        return looks_like_block_response(
            self.response.status_code,
            self.response.headers,
            self.response.text or "",
        )

    def _raise_for_error(self) -> None:
        if self.response is None or self.response.status_code < 400:
            return
        if self.is_cloudflare_challenge():
            raise RuntimeError(
                f"HTTP {self.response.status_code}: blocked by Cloudflare "
                f"challenge at {self.response.url}. Use a per-account proxy, "
                "switch mirror host (qxbroker.com / qxbroker.io), or seed session.json."
            )
        raise RuntimeError(
            f"HTTP {self.response.status_code}: "
            f"{self.response.reason or ''} ({self.response.url})"
        )

    def get_soup(self) -> BeautifulSoup:
        """Parse the last response content with BeautifulSoup."""
        self._raise_for_error()
        return BeautifulSoup(
            self.response.content if self.response else b"",
            "html.parser",
        )

    def get_json(self) -> Any:
        """Parse the last response as JSON."""
        self._raise_for_error()
        try:
            return self.response.json() if self.response else None
        except Exception:
            return None

    async def send_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> Response:
        """Send an async HTTP request using curl_cffi."""
        await self.ensure_client()

        merged_headers = self.headers.copy() if self.headers else {}
        if headers:
            merged_headers.update(headers)

        if self.debug:
            logger.debug("Using proxies: %s | impersonate: %s",
                         _redact_proxy(self.proxies), self.impersonate)

        method_str = method.upper()
        if "follow_redirects" in kwargs:
            kwargs["allow_redirects"] = kwargs.pop("follow_redirects")

        # Serialize: self.response is shared state, concurrent calls
        # would read each other's responses.
        async with self._request_lock:
            await self.ensure_client()
            self.response = await self._client.request(
                method_str,
                url,
                headers=merged_headers,
                **kwargs,
            )
            if self.debug:
                # Never log header values, cookies, or body: they
                # carry session tokens / credentials.
                logger.debug("→ %s %s", method_str,
                             urlparse(url)._replace(query="").geturl())
                logger.debug("Status: %s", self.response.status_code)
                logger.debug("Request header names: %s",
                             sorted(merged_headers))
                logger.debug("Response header names: %s",
                             sorted(dict(self.response.headers)))
            return self.response
