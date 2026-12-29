"""Module for Quotex websocket object."""


class Base(object):
    """Class for Quotex Base websocket object."""

    def __init__(self, name: str | None = None) -> None:
        self._name: str | None = name

    @property
    def name(self) -> str | None:
        """Property to get websocket object name."""
        return self._name

    @name.setter
    def name(self, name: str | None) -> None:
        self._name = name
