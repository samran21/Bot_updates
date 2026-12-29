from typing import Any

from ..network.navigator import Browser


class Settings(Browser):
    def __init__(self, api: Any):
        super().__init__(
            proxies=getattr(api, "proxies", None),
            stealth_profile=getattr(api, "stealth_profile", None),
        )
        self.set_headers()
        self.api = api
        self.headers: dict[str, str] = self.get_headers()

    async def get_settings(self) -> dict[str, Any]:
        self.headers["content-type"] = "application/json"
        self.headers["referer"] = f"{self.api.https_url}/{self.api.lang}/trade"
        self.headers["cookie"] = self.api.session_data.get("cookies", "")
        self.headers["user-agent"] = (
            self.api.session_data.get("user_agent") or self.stealth_profile.user_agent
        )
        response = await self.send_request("GET", f"{self.api.https_url}/api/v1/cabinets/digest")
        if response is None or response.status_code != 200:
            code = getattr(response, "status_code", None)
            raise RuntimeError(f"Settings request failed: HTTP {code}")
        data = response.json()
        if not isinstance(data, dict):
            raise RuntimeError("Settings response was not a JSON object")
        return data

    async def set_time_offset(self, time_offset: int) -> dict[str, Any]:
        if isinstance(time_offset, bool) or not isinstance(time_offset, int) \
                or not -86400 <= time_offset <= 86400:
            raise ValueError(f"Invalid time_offset: {time_offset!r}")
        payload = {"time_offset": time_offset}
        self.headers["referer"] = f"{self.api.https_url}/{self.api.lang}/trade"
        self.headers["cookie"] = self.api.session_data.get("cookies", "")
        self.headers["user-agent"] = (
            self.api.session_data.get("user_agent") or self.stealth_profile.user_agent
        )
        response = await self.send_request(
            method="POST", url=f"{self.api.https_url}/api/v1/user/profile/time_offset", json=payload
        )
        if response is None or response.status_code >= 400:
            code = getattr(response, "status_code", None)
            raise RuntimeError(f"set_time_offset failed: HTTP {code}")
        try:
            data = response.json()
        except Exception:
            return {}
        return data if isinstance(data, dict) else {}
