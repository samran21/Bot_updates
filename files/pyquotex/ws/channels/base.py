from typing import Any


class Base(object):
    """Class for base Quotex websocket channel."""

    def __init__(self, api: Any) -> None:
        """
        :param api: The instance of :class:`QuotexAPI
            <pyquotex.api.QuotexAPI>`.
        """
        self.api = api

    async def send_websocket_request(
        self, data: str, priority: bool = False
    ) -> None:
        """Send request to Quotex server websocket.

        Raises ConnectionError (from the API layer) when the socket is
        not connected instead of silently dropping the frame; callers
        that place orders must never believe a dropped frame was sent.
        :param str data: The websocket channel data.
        """
        if not isinstance(data, str) or not data:
            raise ValueError("websocket frame must be a non-empty string")
        send = self.api.send_websocket_request
        if priority:
            # Only pass priority when supported, decided *before*
            # sending: retrying after a TypeError from inside the
            # send could transmit an order frame twice.
            import inspect

            try:
                params = inspect.signature(send).parameters
                supports = "priority" in params or any(
                    p.kind is inspect.Parameter.VAR_KEYWORD
                    for p in params.values()
                )
            except (TypeError, ValueError):
                supports = False
            if supports:
                return await send(data, priority=True)
        return await send(data)
