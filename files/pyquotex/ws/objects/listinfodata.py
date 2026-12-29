import math
from collections import OrderedDict
from typing import Any

from pyquotex.ws.objects.base import Base

_MAX_ENTRIES = 512


class ListInfoData(Base):
    """Closed/open order results keyed by order id.

    Bounded (oldest evicted) so a long session cannot leak an entry
    per trade. int/str id forms are equivalent (producers stored
    both, doubling entries and defeating delete). A closed trade
    with zero profit is a draw, not a loss; a null/garbage profit
    is stored as 0.0 instead of crashing float() downstream.
    """

    def __init__(self) -> None:
        super(ListInfoData, self).__init__()
        self._name = "listInfoData"
        self.listinfodata_dict: "OrderedDict[str | int, dict[str, Any]]" = OrderedDict()

    def set(self, win: str, game_state: int, id_number: str | int, profit: float | int = 0) -> None:
        try:
            profit_f = float(profit)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            profit_f = 0.0
        if not math.isfinite(profit_f):
            profit_f = 0.0
        win_norm = str(win or "").strip().lower()
        if game_state == 1 and profit_f == 0:
            win_norm = "draw"
        elif win_norm not in ("win", "loss", "draw"):
            win_norm = "win" if profit_f > 0 else ("loss" if profit_f < 0 else "draw")
        self.listinfodata_dict[id_number] = {
            "win": win_norm, "game_state": game_state, "profit": profit_f}
        self.listinfodata_dict.move_to_end(id_number)
        while len(self.listinfodata_dict) > _MAX_ENTRIES:
            self.listinfodata_dict.popitem(last=False)

    def delete(self, id_number: str | int) -> None:
        self.listinfodata_dict.pop(id_number, None)
        self.listinfodata_dict.pop(str(id_number), None)
        try:
            self.listinfodata_dict.pop(int(id_number), None)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            pass

    def get(self, id_number: str | int) -> dict[str, Any] | None:
        entry = self.listinfodata_dict.get(id_number)
        if entry is None:
            entry = self.listinfodata_dict.get(str(id_number))
        if entry is None:
            try:
                entry = self.listinfodata_dict.get(int(id_number))  # type: ignore[arg-type]
            except (TypeError, ValueError):
                entry = None
        return dict(entry) if entry is not None else None
