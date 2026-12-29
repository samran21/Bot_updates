import math
from typing import Any

from pyquotex.ws.objects.base import Base


class Candle(object):
    """Class for Quotex candle."""

    def __init__(self, candle_data: list[Any]) -> None:
        """
        :param candle_data: The list of candles data.
        """
        if not isinstance(candle_data, (list, tuple)) or len(candle_data) < 5:
            raise ValueError("candle_data must be [time, open, close, high, low]")
        vals = []
        for v in candle_data[:5]:
            fv = float(v)
            if not math.isfinite(fv):
                raise ValueError("candle_data values must be finite")
            vals.append(fv)
        self.__candle_data = list(candle_data)

    @property
    def candle_time(self) -> int:
        """Property to get candle time.

        :returns: The candle time.
        """
        return self.__candle_data[0]

    @property
    def candle_open(self) -> float:
        """Property to get candle open value.

        :returns: The candle open value.
        """
        return self.__candle_data[1]

    @property
    def candle_close(self) -> float:
        """Property to get candle close value.

        :returns: The candle close value.
        """
        return self.__candle_data[2]

    @property
    def candle_high(self) -> float:
        """Property to get candle high value.

        :returns: The candle high value.
        """
        return self.__candle_data[3]

    @property
    def candle_low(self) -> float:
        """Property to get candle low value.

        :returns: The candle low value.
        """
        return self.__candle_data[4]

    @property
    def candle_type(self) -> str | None:
        """Property to get candle type value.

        :returns: The candle type value.
        """
        if self.candle_open < self.candle_close:
            return "green"
        elif self.candle_open > self.candle_close:
            return "red"
        return None


class Candles(Base):
    """Class for Quotex Candles websocket object."""

    def __init__(self) -> None:
        super(Candles, self).__init__()
        self._name = "candles"
        self.__candles_data: list[Any] | None = None

    @property
    def candles_data(self) -> list[Any] | None:
        """Property to get candles data.

        :returns: The list of candles data.
        """
        return self.__candles_data

    @candles_data.setter
    def candles_data(self, candles_data: list[Any] | None) -> None:
        """Method to set candles data (copied; None clears)."""
        self.__candles_data = list(candles_data) if candles_data else None

    @property
    def first_candle(self) -> Candle | None:
        """Method to get first candle.

        :returns: The instance of :class:`Candle
            <pyquotex.ws.objects.candles.Candle>`.
        """
        return self._safe(0)

    @property
    def second_candle(self) -> Candle | None:
        """Method to get second candle.

        :returns: The instance of :class:`Candle
            <pyquotex.ws.objects.candles.Candle>`.
        """
        return self._safe(1)

    @property
    def current_candle(self) -> Candle | None:
        """Method to get current candle.

        :returns: The instance of :class:`Candle
            <pyquotex.ws.objects.candles.Candle>`.
        """
        return self._safe(-1)

    def _safe(self, index: int) -> Candle | None:
        try:
            return Candle(self.candles_data[index]) if self.candles_data else None
        except (ValueError, TypeError, IndexError):
            return None
