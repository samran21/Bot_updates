"""STRATEX Telegram bot — backend par chalta hai (Samran
2026-12-29). Token/chat sirf phone ke data folder me
(0600), message seedha Telegram API ko jata hai.
Frontend sirf settings deta hai, bhejna backend ka kaam hai.
"""
import json
import os
import time
import urllib.request


def _data_dir():
    return os.environ.get("SAMRAN_DATA_DIR") or os.path.expanduser("~")


def _config_path():
    return os.path.join(_data_dir(), "telegram.json")


def load_config():
    try:
        with open(_config_path(), "r", encoding="utf-8") as fh:
            cfg = json.load(fh)
        if isinstance(cfg, dict):
            return {
                "token": str(cfg.get("token") or ""),
                "chat": str(cfg.get("chat") or ""),
                "auto": bool(cfg.get("auto")),
                "last_signal_id": str(cfg.get("last_signal_id") or ""),
            }
    except Exception:
        pass
    return {"token": "", "chat": "", "auto": False,
            "last_signal_id": ""}


def save_config(token, chat, auto):
    cfg = load_config()
    cfg.update({"token": str(token or "").strip(),
                "chat": str(chat or "").strip(),
                "auto": bool(auto)})
    path = _config_path()
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(cfg, fh)
    try:
        os.chmod(tmp, 0o600)
    except Exception:
        pass
    os.replace(tmp, path)
    return cfg


def send_message(text, cfg=None):
    cfg = cfg or load_config()
    token, chat = cfg.get("token"), cfg.get("chat")
    if not token or not chat:
        raise ValueError("Telegram token/chat not set.")
    body = json.dumps({"chat_id": chat, "text": str(text)}).encode()
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST")
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode("utf-8", "replace"))
    if not data.get("ok"):
        raise ValueError(str(data.get("description")
                             or "Telegram error"))
    return True


def signal_text(sig):
    sig = sig or {}
    direction = str(sig.get("direction") or "").upper()
    entry = float(sig.get("entry_time") or 0)
    when = time.localtime(entry) if entry else time.localtime()
    hhmm = time.strftime("%H:%M", when)
    try:
        score = int(round(float(sig.get("score")
                                or sig.get("confidence_score") or 0)))
    except Exception:
        score = 0
    asset = str(sig.get("asset_display") or sig.get("asset")
                or sig.get("pair") or "")
    tf = int(float(sig.get("timeframe_sec") or 60))
    lines = [
        "╔══════════════╗",
        "  👑 STRATEX-BOT SIGNAL 👑",
        "╚══════════════╝",
        "━━━━━━━━━━━━",
        f"📊 Asset      : {asset}",
        "🏦 Broker     : QUOTEX",
        f"📈 Trend      : {'Bullish' if direction == 'CALL' else 'Bearish'}",
        ("🔼 Direction  : CALL ↑" if direction == "CALL"
         else "🔻 Direction  : PUT ↓"),
        f"⏱ Timeframe  : M{max(1, round(tf / 60))}",
        f"⏰ Entry      : {hhmm}",
        f"⚡ Strength   : {'Strong ' if score >= 85 else 'Medium ' if score >= 70 else ''}{score}% 🟢",
        f"🤖 Strategy   : {sig.get('strategy') or 'STRATEX'}",
        "🚨 MTG        : STEP 1 IF REQUIRED",
    ]
    if sig.get("payout"):
        lines.append(f"💎 Payout     : {round(float(sig['payout']))}%")
    lines.append("━━━━━━━━━━━━")
    if sig.get("support"):
        lines.append(f"🛡 Support    : {sig['support']}")
    if sig.get("resistance"):
        lines.append(f"🚧 Resistance : {sig['resistance']}")
    if sig.get("support") or sig.get("resistance"):
        lines.append("━━━━━━━━━━━━")
    lines.append("👑 Owner : Samran")
    return "\n".join(lines)


def maybe_send_signal(sig):
    cfg = load_config()
    if not cfg["auto"] or not cfg["token"] or not cfg["chat"]:
        return False
    sid = str((sig or {}).get("signal_id")
              or (sig or {}).get("entry_time") or "")
    if not sid or sid == cfg["last_signal_id"]:
        return False
    send_message(signal_text(sig), cfg)
    cfg["last_signal_id"] = sid
    save_config(cfg["token"], cfg["chat"], cfg["auto"])
    # last_signal_id bhi mehfooz rakho
    path = _config_path()
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(cfg, fh)
    try:
        os.chmod(path, 0o600)
    except Exception:
        pass
    return True


def handle_action(data):
    """Backend Telegram API. Returns (obj, http_code)."""
    action = str((data or {}).get("ota_action") or "").lower()
    try:
        if action == "telegram_status":
            cfg = load_config()
            return {"ok": True, "configured": bool(cfg["token"]),
                    "chat": cfg["chat"], "auto": cfg["auto"]}, 200
        if action == "telegram_save":
            cfg = save_config(data.get("token"), data.get("chat"),
                              data.get("auto"))
            return {"ok": True, "configured": bool(cfg["token"])}, 200
        if action == "telegram_test":
            save_config(data.get("token"), data.get("chat"),
                        data.get("auto"))
            send_message("✅ STRATEX Bot connected.\n"
                         "Signals will appear here.")
            return {"ok": True}, 200
        if action == "telegram_signal":
            sent = maybe_send_signal(data.get("signal") or {})
            return {"ok": True, "sent": sent}, 200
        return {"error": "Unknown telegram action."}, 400
    except Exception as exc:
        return {"error": str(exc)}, 400
