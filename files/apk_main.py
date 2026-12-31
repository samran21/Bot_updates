"""STRATEX APK boot entry (Chaquopy) — OTA overlay wiring.

Final APK me ye file entry point ho: SAMRAN_DATA_DIR set
hotay hi, mobile_app/quotex_bot/feed_accounts import se
PEHLE ota_update.boot_check() chalta hai (2 fail boot par
auto-rollback), phir active overlay slot sys.path[0] par
lagta hai taake OTA se aayi nayi .py files APK bundle wali
purani .pyc par jeet jayen. Login/session files yahan
kabhi nahi chhedi jaati.

Boot fragility fix: OTA/overlay failure kabhi app ko brick
nahi kare — bundled code se fallback boot hota hai, aur
data dir writable na ho to temp fallback milta hai.
"""
import os
import sys
import tempfile


def _app_dir():
    try:
        return os.path.dirname(os.path.abspath(__file__))
    except NameError:
        return os.getcwd()


def _writable_dir(path):
    try:
        os.makedirs(path, exist_ok=True)
        probe = os.path.join(path, ".write_probe")
        with open(probe, "w", encoding="utf-8") as fh:
            fh.write("ok")
        os.unlink(probe)
        return True
    except Exception:
        return False


def _ensure_data_dir():
    """SAMRAN_DATA_DIR writable ho; warna mehfooz fallback."""
    candidates = []
    env_dir = os.environ.get("SAMRAN_DATA_DIR", "").strip()
    if env_dir:
        candidates.append(env_dir)
    candidates.append(os.path.join(_app_dir(), "..", "data"))
    candidates.append(os.path.join(tempfile.gettempdir(), "stratex-data"))
    for cand in candidates:
        cand = os.path.abspath(cand)
        if _writable_dir(cand):
            os.environ["SAMRAN_DATA_DIR"] = cand
            return cand
    # Last resort: keep whatever was set; downstream code that
    # needs the dir will surface its own error.
    return env_dir


_ensure_data_dir()

try:
    import ota_update  # noqa: E402
except Exception as _ota_exc:  # bundled boot must survive OTA damage
    ota_update = None
    print(f"[apk_main] ota_update unavailable, bundled boot: {_ota_exc}")

_OVERLAY_MODULES = (
    "mobile_app", "quotex_bot", "feed_accounts", "candle_db",
    "strategies_v5", "strategy_selector", "tick_stream",
    "pyquotex", "realtime_hub", "ota_server")


def _purge_overlay_modules():
    for name in list(sys.modules):
        if name.split(".")[0] in _OVERLAY_MODULES:
            del sys.modules[name]


def activate_overlay():
    """Boot/restart par overlay sys.path[0] par lagao aur
    purane cached overlay modules purge karo taake nayi
    .py saaf import ho. OTA failure par None (bundled boot)."""
    if ota_update is None:
        return None
    try:
        ota_update.boot_check()
        overlay = ota_update.get_active_overlay_dir()
    except Exception as exc:
        print(f"[apk_main] overlay activation failed, bundled: {exc}")
        return None
    if overlay:
        if overlay in sys.path:
            sys.path.remove(overlay)
        sys.path.insert(0, overlay)
        _purge_overlay_modules()
    return overlay


def main():
    overlay = activate_overlay()
    try:
        import mobile_app
    except Exception:
        if not overlay:
            raise
        # Overlay code is broken: drop it and boot the bundled
        # app instead of dying on every launch.
        print("[apk_main] overlay import failed; bundled fallback")
        if overlay in sys.path:
            sys.path.remove(overlay)
        _purge_overlay_modules()
        import mobile_app
    # Install shared rate-limit cooldown & per-account session-clear patch
    # before mobile_app starts main/feed logins (fixes quotex_bot.pyc unlinking
    # the shared session.json and ignoring feed cooldowns).
    try:
        import feed_accounts
        feed_accounts._install_main_rate_limit_patch()
    except Exception as _rl_exc:
        print(f"[apk_main] rate-limit patch skipped: {_rl_exc}")
    # mobile_app index/static ota_update.resolve_asset_path()
    # se serve kare (overlay pehle, Cache-Control: no-store);
    # entry naam jo bhi ho, pehla maujood chalao.
    for entry in ("main", "run", "start", "serve"):
        fn = getattr(mobile_app, entry, None)
        if callable(fn):
            return fn()
    raise RuntimeError(
        "mobile_app has no callable main/run/start/serve entry point")


if __name__ == "__main__":
    main()
