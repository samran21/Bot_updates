from pyquotex.utils import json_utils as json
from pyquotex.ws.channels.base import Base


class Ssid(Base):
    """Class for Quotex API ssid websocket channel."""

    name = "ssid"

    async def __call__(self, ssid: str) -> None:
        """Method to send message to ssid websocket channel.

        The session value is a credential: it is never logged here or
        by the send path (which redacts authorization frames).
        :param ssid: The session identifier.
        """
        if not ssid or not isinstance(ssid, str):
            raise ValueError("ssid must be a non-empty string")
        account_type = getattr(self.api, "account_type", None)
        try:
            is_demo = int(account_type) if account_type is not None else 1
        except (TypeError, ValueError):
            is_demo = 1
        payload = {
            "session": ssid,
            "isDemo": is_demo,
            "tournamentId": int(getattr(self.api, "tournament_id", 0) or 0),
        }
        data = f'42["authorization",{json.dumps_str(payload)}]'
        await self.send_websocket_request(data)
