"""
Telegram Notification Engine for Nifty Option Trading Bot.
Sends formatted real-time trade entry, exit, and daily portfolio reports to your phone.
"""

from config import config
import os
import re
import json
import urllib.request
import urllib.parse
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

load_dotenv()


def _get_ist_now() -> datetime:
    """Returns current IST datetime as timezone-naive."""
    return (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).replace(tzinfo=None)

def get_telegram_token() -> str:
    return os.getenv("TELEGRAM_BOT_TOKEN", "").strip()

def get_or_detect_chat_id() -> str:
    """
    Returns the explicitly configured Telegram recipient.
    """
    return os.getenv("TELEGRAM_CHAT_ID", "").strip()


SENT_ALERTS_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "data", "sent_alerts.json")

def normalize_date_str(d) -> str:
    """Normalizes any date object or date string to standard YYYY-MM-DD format."""
    if not d:
        return datetime.now().strftime("%Y-%m-%d")
    if hasattr(d, "strftime"):
        return d.strftime("%Y-%m-%d")
    d_str = str(d).strip()
    for fmt in ["%Y-%m-%d", "%d-%b-%Y", "%d-%m-%Y", "%Y/%m/%d", "%d/%m/%Y"]:
        try:
            return datetime.strptime(d_str, fmt).strftime("%Y-%m-%d")
        except Exception:
            pass
    return d_str[:10]

def normalize_strategy_code(strategy: str) -> str:
    """Normalizes any strategy name variant to a short canonical code (P1..P4, S1..S2, F1, plus archived codes)."""
    s = str(strategy).lower()
    if "portfolio p1" in s or "afternoon supertrend" in s or re.search(r"\bp1\b", s):
        return "P1"
    if "portfolio p2" in s or "ema20 swing" in s or re.search(r"\bp2\b", s):
        return "P2"
    if "portfolio p3" in s or "ibs swing" in s or re.search(r"\bp3\b", s):
        return "P3"
    if "portfolio p4" in s or "pullback-reclaim" in s or re.search(r"\bp4\b", s):
        return "P4"
    if "futures" in s or "f1" in s or "sma 10/30" in s:
        return "F1"
    if "das" in s or "strangle" in s:
        return "DAS"
    if "bank" in s:
        return "S1"
    if "nifty 15m" in s or ("nifty" in s and "directional" in s):
        return "N15"
    if "strategy 1" in s or re.search(r"\bs1\b", s):
        return "S1"
    if "scalp" in s or "pullback" in s or "1m" in s or "strategy 2" in s or "strategy 3" in s or "strategy 4" in s or re.search(r"\bs[234]\b", s):
        return "S2"
    return re.sub(r'[^A-Z0-9]', '', str(strategy).upper())[:4]

def extract_time_hhmm(val) -> str:
    """Extracts canonical HH:MM time from string/datetime to ensure deterministic deduplication."""
    if not val:
        return ""
    if hasattr(val, "strftime"):
        return val.strftime("%H:%M")
    val_str = str(val).strip()
    m_time = re.search(r'[T\s](\d{2}:\d{2})', val_str)
    if m_time:
        return m_time.group(1)
    m_start = re.search(r'^(\d{2}:\d{2})', val_str)
    if m_start:
        return m_start.group(1)
    m_any = re.search(r'(\d{2}:\d{2})', val_str)
    if m_any:
        return m_any.group(1)
    return val_str[:5]

def normalize_contract_key(ce_str: str = "", pe_str: str = "", strike: str = "", opt_type: str = "") -> str:
    """Creates a clean alphanumeric identifier for strikes/contracts."""
    tokens = []
    for val in [ce_str, pe_str, strike, opt_type]:
        if val:
            cleaned = re.sub(r'[^A-Za-z0-9]', '', str(val)).upper()
            if cleaned and cleaned not in tokens:
                tokens.append(cleaned)
    return "+".join(tokens) if tokens else "CONTRACT"

def get_main_keyboard_markup() -> dict:
    """Returns the persistent interactive Reply Keyboard with 1-tap buttons."""
    if os.getenv("NFOP_NINE")=="1":
        from src.portfolios import BUTTONS
        keys=[{"text":title} for title,_ in BUTTONS]
        return dict(keyboard=[keys[i:i+2] for i in range(0,len(keys),2)],
                    resize_keyboard=True,is_persistent=True)
    return {
        "keyboard": [
            [{"text": "📊 Live Status & PnL"}, {"text": "📜 Today's Trades"}],
            [{"text": "💼 Portfolio Balance"}, {"text": "📖 Trade Journal"}],
            [{"text": "📑 All Trade Logs"}, {"text": "📥 Download Journal Files"}]
        ],
        "resize_keyboard": True,
        "is_persistent": True
    }

def get_inline_status_markup() -> dict:
    """Returns inline keyboard markup with status and refresh buttons."""
    if os.getenv("NFOP_NINE")=="1":
        return {"inline_keyboard":[[{"text":"📊 Dashboard","callback_data":"status"},
                                    {"text":"💰 Today","callback_data":"today"}],
                                   [{"text":"📖 Journal","callback_data":"journal"},
                                    {"text":"🔄 Refresh","callback_data":"refresh"}]]}
    return {
        "inline_keyboard": [
            [
                {"text": "📊 Live Status & PnL", "callback_data": "status"},
                {"text": "📜 Today's Trades", "callback_data": "today"}
            ],
            [
                {"text": "💼 Portfolio Balance", "callback_data": "summary"},
                {"text": "🔄 Refresh", "callback_data": "refresh"}
            ]
        ]
    }

def is_alert_already_sent(alert_key: str) -> bool:
    """Checks if an alert key has already been sent to prevent duplicate notifications."""
    if not alert_key or not os.path.exists(SENT_ALERTS_FILE):
        return False
    try:
        with open(SENT_ALERTS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            value = data.get(alert_key)
            return bool(value) and not (isinstance(value, dict) and value.get("pending"))
    except Exception:
        return False

import threading
_alert_lock = threading.RLock()
_in_flight = set()


def _save_alert(alert_key, record):
    with _alert_lock:
        _save_alert_locked(alert_key, record)


def _save_alert_locked(alert_key, record):
    """Records an alert key in sent_alerts.json."""
    if not alert_key:
        return
    os.makedirs(os.path.dirname(SENT_ALERTS_FILE) or "data", exist_ok=True)
    data = {}
    if os.path.exists(SENT_ALERTS_FILE):
        try:
            with open(SENT_ALERTS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = {}
    if record.get("pending"):
        data.pop(alert_key, None)  # Move a failed retry behind other pending alerts.
    data[alert_key] = record
    # Prune old keys to keep maximum 2000 records
    if len(data) > 2000:
        keys_to_remove = list(data.keys())[:-2000]
        for k in keys_to_remove:
            del data[k]
    try:
        with open(SENT_ALERTS_FILE + ".tmp", "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(SENT_ALERTS_FILE + ".tmp", SENT_ALERTS_FILE)
    except Exception as e:
        print(f"[WARN] Failed to write sent_alerts.json: {e}")

def mark_alert_as_sent(alert_key, message_id=None):
    _save_alert(alert_key, {"sent_at": datetime.now().astimezone().isoformat(), "message_id": message_id})


def _paper_session():
    return os.getenv("NFOP_SESSION") in ("morning", "afternoon")


def retry_pending_alerts():
    try:
        with open(SENT_ALERTS_FILE, encoding="utf-8") as stream:
            records = json.load(stream)
    except (FileNotFoundError, ValueError, OSError):
        return
    for key, record in records.items():
        if isinstance(record, dict) and record.get("pending"):
            if not isinstance(record.get("message"), str):
                continue
            with _alert_lock:
                if key in _in_flight:
                    continue
            sent = send_telegram_alert(record["message"], record.get("markup"), key, retry=True)
            if _paper_session():
                if not sent:
                    with _alert_lock:
                        if key not in _in_flight and not is_alert_already_sent(key):
                            _save_alert_locked(key, record)
                # At most one delayed send per scanner pass, even during outages.
                break


def send_telegram_alert(
    message: str,
    reply_markup: dict = None,
    alert_key: str = None,
    force: bool = False,
    retry: bool = False
) -> bool:
    """Do not retry an outstanding request from another scanner thread."""
    if not alert_key:
        return _deliver_alert(message, reply_markup, alert_key, force, retry)
    with _alert_lock:
        if alert_key in _in_flight:
            return False
        _in_flight.add(alert_key)
    try:
        return _deliver_alert(message, reply_markup, alert_key, force, retry)
    finally:
        with _alert_lock:
            _in_flight.discard(alert_key)


def _deliver_alert(message, reply_markup, alert_key, force, retry):
    if alert_key and not force:
        if is_alert_already_sent(alert_key):
            print(f"[NOTIFIER] Duplicate alert blocked ({alert_key}). Not sending twice.")
            return True

    if alert_key and not retry:
        _save_alert(alert_key, {"pending": True, "message": message, "markup": reply_markup})
    if retry:
        message = f"Delayed notification ({alert_key})\n{message}"

    import requests
    token = get_telegram_token()
    chat_id = get_or_detect_chat_id()

    if not token:
        print("[NOTIFIER] Telegram Token not configured.")
        return False

    if not chat_id:
        print("[NOTIFIER] Telegram Chat ID not found.")
        return False

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": message,
        "parse_mode": "Markdown",
        "reply_markup": reply_markup if reply_markup is not None else get_main_keyboard_markup()
    }
    headers = {
        "Connection": "close",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
    }

    import time as time_lib
    data_bytes = json.dumps(payload).encode('utf-8')
    headers_req = {
        "Content-Type": "application/json",
        "Connection": "close",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
    }

    message_id = None
    delivered = False
    # The scanner must not wait through long HTTP retries. Keyed alerts
    # are already durable and retried after the decision window.
    bounded = bool(alert_key and _paper_session())
    timeout = 2 if bounded else 15
    for attempt in range(1 if bounded else 4):
        try:
            r = requests.post(url, json=payload, headers=headers, timeout=timeout)
            if r.status_code == 200 and r.json().get("ok"):
                message_id = r.json()["result"]["message_id"]
                delivered = True
                break
            elif "can't parse entities" in r.text or "Bad Request" in r.text:
                payload["parse_mode"] = ""
                r2 = requests.post(url, json=payload, headers=headers, timeout=timeout)
                if r2.status_code == 200 and r2.json().get("ok"):
                    message_id = r2.json()["result"]["message_id"]
                    delivered = True
                    break
            else:
                print(f"[TELEGRAM ERROR] HTTP {r.status_code}: {r.text}")
        except Exception as e:
            pass

        if bounded:
            break
        # Urllib fallback attempt
        try:
            req = urllib.request.Request(url, data=data_bytes, headers=headers_req)
            with urllib.request.urlopen(req, timeout=12) as response:
                result = json.load(response)
                if response.status == 200 and result.get("ok"):
                    message_id = result["result"]["message_id"]
                    delivered = True
                    break
        except Exception:
            pass

        time_lib.sleep(1.5 * (attempt + 1))

    if delivered:
        if alert_key:
            mark_alert_as_sent(alert_key, message_id)
        print(f"[TELEGRAM] Alert delivered successfully.")
        return True

    print(f"[WARN] Failed to deliver Telegram alert after retries.")
    return False

def send_trade_entry_alert(
    strategy: str,
    spot: float = 0.0,
    ce_str: str = "",
    pe_str: str = "",
    ce_p: float = 0.0,
    pe_p: float = 0.0,
    tot_cost: float = 0.0,
    win_target_pct: float = 0.50,
    lose_stop_pct: float = 0.35,
    max_hold_mins: int = 25,
    opt_type: str = "",
    strike: str = "",
    entry_p: float = 0.0,
    time_str: str = "",
    qty: int = 65,
    date_str: str = "",
    alert_key: str = None,
    force: bool = False,
    portfolio=None,
    sl_p: float = 0.0,
    tp_p: float = 0.0,
    capital_used: float = 0.0,
    data_feed: str = "",
    signal_time: str = "",
    max_hold_days: int = 0,
) -> bool:
    """Formats and sends an instant Trade Entry alert with deduplication protection."""
    if not time_str:
        time_str = _get_ist_now().strftime("%I:%M:%S %p")
    norm_date = normalize_date_str(date_str)
    s_code = normalize_strategy_code(strategy)

    # Clean string 'None' inputs
    if str(ce_str).lower() in ["none", ""]:
        ce_str = ""
    if str(pe_str).lower() in ["none", ""]:
        pe_str = ""

    # Detect if single-leg trade (Strategy 1, Strategy 2, or explicit single-leg)
    is_single = (
        (opt_type in ["CE", "PE"])
        or (bool(ce_str) != bool(pe_str))
        or ("Strategy 1" in strategy or "Strategy 2" in strategy)
        or (entry_p > 0 and (not ce_p or not pe_p))
    )

    if is_single:
        if opt_type in ["CE", "PE"]:
            leg_type = opt_type
        elif ce_str and not pe_str:
            leg_type = "CE"
        elif pe_str and not ce_str:
            leg_type = "PE"
        elif "PE" in str(strike) or pe_p > 0:
            leg_type = "PE"
        else:
            leg_type = "CE"

        p_val = entry_p if entry_p > 0 else (ce_p if leg_type == "CE" else pe_p)
        raw_sym = strike or (ce_str if leg_type == "CE" else pe_str) or f"OPTION {leg_type}"
        sym_val = f"{raw_sym} {leg_type}" if leg_type not in str(raw_sym) and not any(x in str(raw_sym) for x in ["CE", "PE"]) else str(raw_sym)
        cost_val = capital_used if capital_used > 0 else (tot_cost if tot_cost > 0 else (p_val * qty))
        tgt_val = tp_p if tp_p > 0 else p_val * (1.0 + win_target_pct)
        sl_val = sl_p if sl_p > 0 else p_val * (1.0 - lose_stop_pct)
        emoji = "🟢" if leg_type == "CE" else "🔴"
        is_paper_only = ("Scalper" in strategy or "Strategy 2" in strategy)
        hold_str = f"{max_hold_days}D Overnight (15:15 IST)" if max_hold_days and int(max_hold_days) > 0 else f"EOD {config.SQUARE_OFF_TIME} IST"
        feed_line = f"📡 *Feed:* `{data_feed}`\n" if data_feed else ""

        msg = (
            f"🚨 *TRADE ENTRY TRIGGERED*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⏰ *Time:* {time_str} | Spot: `{spot:.2f}`\n"
            f"📊 *Strategy:* `{strategy}`\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{emoji} *{leg_type} Option Leg:* BUY 1 Lot ({qty} Qty){' (Paper Only)' if is_paper_only else ''}\n"
            f"   • `{sym_val}` @ *₹{p_val:.2f}*\n"
            f"   • Profit Target (+{win_target_pct*100:.0f}%): *₹{tgt_val:.2f}*\n"
            f"   • Stop Loss (-{lose_stop_pct*100:.1f}%): *₹{sl_val:.2f}*\n"
            f"   • Time Stop: {hold_str}\n"
            f"{feed_line}"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 *Capital Used:* *₹{cost_val:,.2f}* (<= ₹{config.MAX_CAPITAL_PER_TRADE:,.0f} budget)\n"
        )
        contract_k = normalize_contract_key(strike=sym_val, opt_type=leg_type)
        if not alert_key:
            t_part = extract_time_hhmm(time_str)
            alert_key = f"ENTRY:{norm_date}:{s_code}:{contract_k}:{t_part}"
    else:
        # Dual-leg Strangle (Archived DAS / Multi-Leg)
        ce_tgt = ce_p * (1.0 + win_target_pct)
        ce_sl = ce_p * (1.0 - lose_stop_pct)
        pe_tgt = pe_p * (1.0 + win_target_pct)
        pe_sl = pe_p * (1.0 - lose_stop_pct)
        cost_val = tot_cost if tot_cost > 0 else ((ce_p + pe_p) * qty)

        msg = (
            f"🚨 *TRADE ENTRY TRIGGERED*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⏰ *Time:* {time_str} | Spot: `{spot:.2f}`\n"
            f"📊 *Strategy:* `{strategy}`\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🟢 *CALL Leg:* BUY 1 Lot ({qty} Qty)\n"
            f"   • `{ce_str}` @ *₹{ce_p:.2f}*\n"
            f"   • Target (+{int(win_target_pct*100)}%): *₹{ce_tgt:.2f}*\n"
            f"   • Stop (-{int(lose_stop_pct*100)}%): *₹{ce_sl:.2f}*\n\n"
            f"🔴 *PUT Leg:* BUY 1 Lot ({qty} Qty)\n"
            f"   • `{pe_str}` @ *₹{pe_p:.2f}*\n"
            f"   • Target (+{int(win_target_pct*100)}%): *₹{pe_tgt:.2f}*\n"
            f"   • Stop (-{int(lose_stop_pct*100)}%): *₹{pe_sl:.2f}*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 *Capital Used:* *₹{cost_val:,.2f}* (<= ₹{config.MAX_CAPITAL_PER_TRADE:,.0f} budget)\n"
            f"⏱️ *Max Hold:* {max_hold_mins} Minutes\n"
            f"🛡️ *Exit Mode:* Decoupled Asymmetric Profit & SL\n"
        )
        contract_k = normalize_contract_key(ce_str=ce_str, pe_str=pe_str)
        if not alert_key:
            t_part = extract_time_hhmm(time_str)
            alert_key = f"ENTRY:{norm_date}:{s_code}:{contract_k}:{t_part}"

    if portfolio:
        from src.paper_books import LABEL
        if portfolio in ("B","E"):
            alert_key = portfolio + ":" + alert_key
        msg = (f"🟢 BUY · {'NIFTY Options' if os.getenv('NFOP_NINE')=='1' else LABEL[portfolio]} · PAPER\n{strategy}\n"
               f"⏱ {time_str} IST · {strike} × {qty}\n"
               f"🛒 Ask fill ₹{entry_p:.2f} · Debit ₹{capital_used:,.2f}\n"
               f"🛑 SL ₹{sl_p:.2f}   🎯 TP ₹{tp_p:.2f}\n📡 {data_feed}")
    return send_telegram_alert(msg, alert_key=alert_key, force=force)

def send_trade_exit_alert(
    strategy: str,
    exit_reason: str,
    gross_pnl: float,
    charges: float,
    net_pnl: float,
    details: str = "",
    time_str: str = "",
    date_str: str = "",
    entry_time: str = "",
    strike: str = "",
    opt_type: str = "",
    alert_key: str = None,
    force: bool = False,
    portfolio=None
) -> bool:
    """Formats and sends an instant Trade Exit alert with canonical duplicate prevention."""
    if not time_str:
        time_str = _get_ist_now().strftime("%I:%M:%S %p")
    norm_date = normalize_date_str(date_str)
    s_code = normalize_strategy_code(strategy)

    p_emoji = "🎯" if net_pnl > 0 else "🛑"
    g_str = f"+₹{gross_pnl:,.2f}" if gross_pnl >= 0 else f"-₹{abs(gross_pnl):,.2f}"
    n_str = f"+₹{net_pnl:,.2f}" if net_pnl >= 0 else f"-₹{abs(net_pnl):,.2f}"

    msg = (
        f"{p_emoji} *TRADE EXIT NOTIFICATION*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⏰ *Time:* {time_str}\n"
        f"📊 *Strategy:* `{strategy}`\n"
        f"📌 *Exit Reason:* `{exit_reason}`\n"
    )
    if details:
        msg += f"ℹ️ *Trade Summary:* {details}\n"

    msg += (
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"💵 *Gross PnL:* {g_str}\n"
        f"📉 *Charges & STT:* ₹{charges:.2f}\n"
        f"💎 *NET REALIZED PnL:* *{n_str}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
    )

    if not alert_key:
        contract_k = normalize_contract_key(strike=strike, opt_type=opt_type) if strike else ""
        if not contract_k and details:
            # Extract strike tokens from details
            found_contracts = re.findall(r'[A-Za-z0-9]+[CP]E', details)
            if found_contracts:
                contract_k = "+".join(found_contracts)
            else:
                contract_k = re.sub(r'[^A-Za-z0-9]', '', details[:30]).upper()

        e_ref = extract_time_hhmm(entry_time) if entry_time else ""
        if not e_ref and details:
            match_e = re.search(r'Entry:.*?(\d{2}:\d{2})', details)
            if match_e:
                e_ref = match_e.group(1)

        t_part = e_ref if e_ref else extract_time_hhmm(time_str)
        alert_key = f"EXIT:{norm_date}:{s_code}:{contract_k}:{t_part}"

    if portfolio:
        from src.paper_books import LABEL
        if portfolio in ("B","E"):
            alert_key = portfolio + ":" + alert_key
        badge = "🟢" if net_pnl > 0 else "🔴" if net_pnl < 0 else "⚪"
        msg = (f"🏁 SELL · {'NIFTY Options' if os.getenv('NFOP_NINE')=='1' else LABEL[portfolio]} · PAPER\n{strategy}\n"
               f"📌 {exit_reason}\n{details}\n"
               f"💵 Gross ₹{gross_pnl:+,.2f} · Fees ₹{charges:,.2f}\n{badge} Net ₹{net_pnl:+,.2f}")
    return send_telegram_alert(msg, alert_key=alert_key, force=force)

def send_futures_entry_alert(
    strategy: str,
    symbol: str,
    direction: str,
    entry_p: float,
    sl_p: float,
    rsi_val: float = 50.0,
    atr_val: float = 0.0,
    lots: int = 1,
    qty: int = 65,
    margin_cost: float = 165000.0,
    pool_capital: float = 350000.0,
    time_str: str = "",
    date_str: str = "",
    alert_key: str = None,
    force: bool = False,
) -> bool:
    """Formats and sends an instant NIFTY Futures F1 entry alert."""
    if not time_str:
        time_str = _get_ist_now().strftime("%H:%M:%S")
    norm_date = normalize_date_str(date_str)
    dir_u = str(direction).upper()
    emoji = "🟢" if dir_u == "LONG" else "🔴"
    action_lbl = "BUY" if dir_u == "LONG" else "SELL"

    msg = (
        f"⚡ *FUTURES ENTRY TRIGGERED (PAPER)*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⏰ *Time:* `{norm_date} {time_str}` IST\n"
        f"📊 *Strategy:* `{strategy}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{emoji} *{dir_u} NIFTY FUT ({action_lbl}):* {lots} Lot ({qty * lots} Qty)\n"
        f"   • Contract: `{symbol}` @ *₹{entry_p:,.2f}*\n"
        f"   • Stop Loss ({config.F1_ATR_SL_MULT:.1f}x ATR): *₹{sl_p:,.2f}*\n"
        f"   • Exit Mode: Opposite SMA 10/30 Reversal (🌙 Overnight ON)\n"
        f"   • Signals: 15m SMA 10/30 Cross | RSI `{rsi_val:.1f}` | ATR `{atr_val:.1f}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"💰 *Est. Margin:* *₹{margin_cost:,.0f}* (Pool: ₹{pool_capital:,.0f})\n"
    )
    if not alert_key:
        t_part = extract_time_hhmm(time_str)
        alert_key = f"FUTENTRY:{norm_date}:F1:{dir_u}:{normalize_contract_key(strike=symbol)}:{t_part}"
    if os.getenv("NFOP_NINE")=="1":
        msg=(f"⚡ F1 Hybrid 165 · PAPER · {time_str} IST\n"
             f"{emoji} {dir_u} {symbol} × {lots} lot(s) · ₹{entry_p:,.2f}\n"
             f"🛡 Spot stop ₹{sl_p:,.2f} · margin ₹{margin_cost:,.2f}")
    return send_telegram_alert(msg, alert_key=alert_key, force=force)


def send_futures_exit_alert(
    strategy: str,
    symbol: str,
    direction: str,
    entry_p: float,
    exit_p: float,
    exit_reason: str,
    gross_pnl: float,
    charges: float,
    net_pnl: float,
    entry_date: str = "",
    entry_time: str = "",
    exit_date: str = "",
    time_str: str = "",
    alert_key: str = None,
    force: bool = False,
) -> bool:
    """Formats and sends an instant NIFTY Futures F1 exit alert."""
    if not time_str:
        time_str = _get_ist_now().strftime("%H:%M:%S")
    norm_exit_date = normalize_date_str(exit_date)
    norm_entry_date = normalize_date_str(entry_date or norm_exit_date)
    dir_u = str(direction).upper()
    pts = (exit_p - entry_p) if dir_u == "LONG" else (entry_p - exit_p)
    p_emoji = "🎯" if net_pnl > 0 else "🛑"
    g_str = f"+₹{gross_pnl:,.2f}" if gross_pnl >= 0 else f"-₹{abs(gross_pnl):,.2f}"
    n_str = f"+₹{net_pnl:,.2f}" if net_pnl >= 0 else f"-₹{abs(net_pnl):,.2f}"
    pts_str = f"{pts:+.2f} pts"

    msg = (
        f"{p_emoji} *FUTURES EXIT NOTIFICATION*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⏰ *Exit Time:* `{norm_exit_date} {time_str}` IST\n"
        f"📊 *Strategy:* `{strategy}`\n"
        f"📌 *Exit Reason:* `{exit_reason}`\n"
        f"ℹ️ *Trade:* `{dir_u} {symbol}` ({pts_str})\n"
        f"   • Entry: ₹{entry_p:,.2f} (`{norm_entry_date} {entry_time}`)\n"
        f"   • Exit: ₹{exit_p:,.2f}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"💵 *Gross PnL:* {g_str}\n"
        f"📉 *Futures Charges & STT:* ₹{charges:.2f}\n"
        f"💎 *NET REALIZED PnL:* *{n_str}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
    )
    if not alert_key:
        t_part = extract_time_hhmm(time_str)
        e_part = extract_time_hhmm(entry_time)
        alert_key = f"FUTEXIT:{norm_exit_date}:F1:{dir_u}:{e_part}:{t_part}"
    if os.getenv("NFOP_NINE")=="1":
        msg=(f"⚡ F1 · PAPER EXIT · {time_str} IST\n"
             f"{dir_u} {symbol} · ₹{entry_p:,.2f} → ₹{exit_p:,.2f}\n"
             f"{p_emoji} Net {n_str} · fees ₹{charges:.2f} · {exit_reason}")
    return send_telegram_alert(msg, alert_key=alert_key, force=force)


def send_daily_summary_alert(
    date_str: str,
    trades_count: int,
    daily_pnl: float,
    total_pnl: float,
    current_balance: float,
    alert_key: str = None,
    force: bool = False,
    futures_trades_count: int = 0,
    futures_daily_pnl: float = 0.0,
    futures_total_pnl: float = 0.0,
    futures_balance: float = None,
    futures_open_note: str = "",
) -> bool:
    """Formats and sends an EOD portfolio report with separate Options and Futures totals."""
    norm_date = normalize_date_str(date_str)
    d_str = f"+₹{daily_pnl:,.2f}" if daily_pnl >= 0 else f"-₹{abs(daily_pnl):,.2f}"
    c_str = f"+₹{total_pnl:,.2f}" if total_pnl >= 0 else f"-₹{abs(total_pnl):,.2f}"

    fut_section = ""
    if futures_balance is not None or futures_open_note or futures_trades_count > 0:
        fd_str = f"+₹{futures_daily_pnl:,.2f}" if futures_daily_pnl >= 0 else f"-₹{abs(futures_daily_pnl):,.2f}"
        fc_str = f"+₹{futures_total_pnl:,.2f}" if futures_total_pnl >= 0 else f"-₹{abs(futures_total_pnl):,.2f}"
        f_bal_val = futures_balance if futures_balance is not None else (config.FUTURES_INITIAL_CAPITAL + futures_total_pnl)
        open_line = f"🌙 *Overnight Position:* {futures_open_note}\n" if futures_open_note else "⚪ *Overnight Position:* Flat (Waiting for 15m SMA 10/30 cross)\n"
        fut_section = (
            f"⚡ *Futures F1 (₹{config.FUTURES_INITIAL_CAPITAL:,.0f} Pool):*\n"
            f"   • Closed Today: {futures_trades_count} | Net: *{fd_str}*\n"
            f"   • Cumulative PnL: *{fc_str}* | Bal: *₹{f_bal_val:,.2f}*\n"
            f"   {open_line}"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
        )

    msg = (
        f"📈 *DAILY PORTFOLIO SUMMARY*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📅 *Date:* {date_str}\n"
        f"🔢 *Option Trades Today:* {trades_count}\n"
        f"💵 *Options Day Net PnL:* *{d_str}*\n"
        f"💎 *Options Cumulative PnL:* *{c_str}*\n"
        f"💼 *Options Account Balance:* *₹{current_balance:,.2f}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{fut_section}"
        f"🤖 *Trading Bot Status:* EOD Complete · Resuming next market session.\n"
    )
    if not alert_key:
        alert_key = f"SUMMARY:{norm_date}"

    return send_telegram_alert(msg, alert_key=alert_key, force=force)

def send_telegram_document(file_path: str, caption: str = "") -> bool:
    """Sends a document (e.g. trade_journal.md or trade_journal.csv) to the Telegram user."""
    token = get_telegram_token()
    chat_id = get_or_detect_chat_id()
    if not token or not chat_id or not os.path.exists(file_path):
        return False

    url = f"https://api.telegram.org/bot{token}/sendDocument"
    for attempt in range(3):
        try:
            with open(file_path, "rb") as f:
                files = {"document": (os.path.basename(file_path), f)}
                data = {"chat_id": chat_id, "caption": caption, "parse_mode": "Markdown"}
                r = requests.post(url, data=data, files=files, timeout=30)
                if r.status_code == 200:
                    return True
                elif "can't parse entities" in r.text or "Bad Request" in r.text:
                    data["parse_mode"] = ""
                    f.seek(0)
                    r2 = requests.post(url, data=data, files=files, timeout=30)
                    if r2.status_code == 200:
                        return True
        except Exception as e:
            print(f"[WARN] Failed to send Telegram document {file_path}: {e}")
            import time as time_lib
            time_lib.sleep(1.0)
    return False

