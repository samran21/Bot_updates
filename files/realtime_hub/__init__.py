"""High-performance multi-account real-time hub for pyquotex.

Strict Data Plane vs. Execution Plane separation:
- Feed Pool workers fetch real-time ticks, historical candles, and signals in parallel.
- Main Account worker executes CALL/PUT trades only via ``Quotex.fast_buy()`` with zero chart load.
"""

# OTA overlay package fix (2026-12-29, Samran: trade confirm
# fix nahi hua + bot laggy): bundle me pyquotex/api.py jaisi
# subpackage files thin lekin __init__.py nahi tha, to Python
# overlay ko namespace portion samajh kar APK app.imy wali
# purani compiled pyquotex package hi load karta tha — trade
# ack fixes phone par kabhi chale hi nahi. Ab ye __init__
# overlay package ko asal package banata hai aur __path__ me
# APK archive (app.imy) wala hissa bhi jod deta hai, taake
# overlay files jeeten aur baqi submodules APK se aayen.
def _extend_overlay_path():
    import os as _os
    import sys as _sys
    _pkg = __name__.replace(".", "/")
    for _entry in list(_sys.path):
        if not _entry:
            continue
        _cand = _entry.rstrip("/") + "/" + _pkg
        if _cand in __path__:
            continue
        try:
            if _os.path.isfile(_entry):
                import zipfile as _zf
                with _zf.ZipFile(_entry) as _z:
                    _names = set(_z.namelist())
                if (_pkg + "/__init__.pyc" in _names
                        or _pkg + "/__init__.py" in _names):
                    __path__.append(_cand)
            elif _os.path.isdir(_cand) and (
                    _os.path.isfile(_cand + "/__init__.py")
                    or _os.path.isfile(_cand + "/__init__.pyc")):
                # Only real package dirs, not any same-named
                # folder that happens to sit on sys.path.
                __path__.append(_cand)
        except Exception:
            pass


_extend_overlay_path()

from .candle_engine import (
    BrokerSignalTracker,
    FeedHealthTracker,
    MultiTimeframeCandleEngine,
    StreamingSignalEngine,
    TickDeduplicator,
)
from .config import (
    FeedAccountConfig,
    HubConfig,
    MainAccountConfig,
    ServerConfig,
    StrategyConfig,
    build_mock_config,
    load_hub_config,
)

__version__ = "1.0.0"

__all__ = [
    "BrokerSignalTracker",
    "FeedAccountConfig",
    "FeedHealthTracker",
    "HubConfig",
    "MainAccountConfig",
    "MultiTimeframeCandleEngine",
    "ServerConfig",
    "StrategyConfig",
    "StreamingSignalEngine",
    "TickDeduplicator",
    "__version__",
    "build_mock_config",
    "load_hub_config",
]
