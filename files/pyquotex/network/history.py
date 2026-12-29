"""Module for Quotex http history resource."""

from typing import Any

from ..network.resource import Resource


class GetHistory(Resource):
    """Class for Quotex history resource."""

    async def _get(
            self, data: dict[str, Any] | None = None, headers: dict[str, str] | None = None
    ) -> Any:
        """Send get request for Quotex API history http resource.
        :returns: The httpx.Response instance.
        """
        return await self.send_http_request(method="GET", data=data, headers=headers)

    async def __call__(self, account_type: str | int, page_number: int = 1) -> dict[str, Any]:
        # Validate before interpolating into the URL path (injection
        # via "../" or "?x=" in account_type/page).
        if isinstance(account_type, bool) or str(account_type) not in ("0", "1"):
            raise ValueError(f"Invalid account_type: {account_type!r} (expected 0 or 1)")
        try:
            page = int(page_number)
        except (TypeError, ValueError):
            raise ValueError(f"Invalid page_number: {page_number!r}") from None
        if page < 1:
            raise ValueError(f"Invalid page_number: {page_number!r}")
        self.url = (
            f"{self.api.https_url}/api/v1/cabinets/trades/history/"
            f"type/{int(account_type)}?page={page}"
        )
        headers = {
            "referer": f"{self.api.https_url}/{self.api.lang}/trade",
            "cookie": self.api.session_data.get("cookies", ""),
            "content-type": "application/json",
            "accept": "application/json",
        }
        response = await self._get(headers=headers)
        if response is None:
            raise RuntimeError("Trade history request failed: no response")
        if response.status_code != 200:
            # Honest failure instead of {} masquerading as "no trades".
            raise RuntimeError(
                f"Trade history request failed: HTTP {response.status_code}")
        data = response.json()
        if not isinstance(data, dict):
            raise RuntimeError("Trade history response was not a JSON object")
        return data
