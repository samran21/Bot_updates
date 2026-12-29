from pyquotex.utils import json_utils as json
from pyquotex.ws.channels.base import Base


class SellOption(Base):
    """Class for Quotex sell option websocket channel."""

    name = "sell_option"

    async def __call__(self, options_ids: list[int | str] | int | str) -> None:
        """
        :param options_ids: list or int/str

        Duplicate ids are sent once. If a send fails part-way through
        a list, the ConnectionError propagates and earlier frames have
        already gone out — the caller must treat the outcome as
        partially sent / unconfirmed, never blindly resend the list.
        """
        if isinstance(options_ids, (list, tuple)):
            ids = list(options_ids)
        else:
            ids = [options_ids]
        seen: set[str] = set()
        unique = []
        for option_id in ids:
            if option_id is None or option_id == "":
                raise ValueError("option id must not be empty")
            key = str(option_id)
            if key not in seen:
                seen.add(key)
                unique.append(option_id)
        if not unique:
            raise ValueError("at least one option id is required")
        for option_id in unique:
            payload = {"ticket": option_id}
            await self.send_websocket_request(
                f'42["orders/cancel",{json.dumps_str(payload)}]'
            )
