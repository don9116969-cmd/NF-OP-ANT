"""
Interactive Telegram Bot Engine for Nifty Option Paper Trading.
Provides 1-tap interactive menu buttons and live commands:
- 📊 Live Status & PnL (/status, /pnl): Displays in-flight open positions, entry price, targets, SL, and live unrealized PnL.
- 📜 Today's Trades (/today): Displays today's executed trades, win/loss breakdown, and net daily PnL.
- 💼 Portfolio Balance (/summary, /balance): Displays cumulative PnL, current capital, and overall performance.
- 📖 Trade Journal (/journal): Shows the latest closed trades from the permanent trade ledger.
"""

from config import config
import os
import time
import json
import threading
import requests
import pandas as pd
from datetime import datetime, timezone, timedelta

from .notifier import (
    get_telegram_token,
    get_or_detect_chat_id,
    get_main_keyboard_markup,
    get_inline_status_markup,
    send_telegram_alert,
    send_telegram_document
)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA_DIR = os.path.join(BASE_DIR, "data")
ACTIVE_POS_FILE = os.path.join(DATA_DIR, "active_positions.json")
JOURNAL_CSV_FILE = os.path.join(DATA_DIR, "trade_journal.csv")
FUTURES_JOURNAL_CSV_FILE = os.path.join(DATA_DIR, "futures_journal.csv")
JOURNAL_MD_FILE = os.path.join(DATA_DIR, "trade_journal.md")

NIFTY_CANDLE_FILE = os.path.join(DATA_DIR, "nifty_1min_real.csv")
BANKNIFTY_CANDLE_FILE = os.path.join(DATA_DIR, "banknifty_1min_real.csv")
FUTURES_CANDLE_FILE = os.path.join(DATA_DIR, "nifty_fut_1min_real.csv")

_LAST_SYNC_TS = 0.0


def _maybe_pull_cloud_state(cooldown_secs: float = 30.0):
    """Refreshes local data/ files from cloud/main when queried locally outside CI."""
    global _LAST_SYNC_TS
    if os.getenv("NFOP_NINE")=="1" or os.getenv("GITHUB_ACTIONS") or not os.path.exists(os.path.join(BASE_DIR, ".git")):
        return
    now_m = time.monotonic()
    if now_m - _LAST_SYNC_TS < cooldown_secs:
        return
    _LAST_SYNC_TS = now_m
    try:
        from src.utils.git_sync import git_sync_pull
        git_sync_pull()
    except Exception:
        pass


def get_ist_now() -> datetime:
    """Returns current datetime in Indian Standard Time (IST) as a timezone-naive datetime."""
    return (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).replace(tzinfo=None)


def get_latest_spot_price(underlying: str = "NIFTY") -> float:
    """Gets the latest recorded spot or futures price from local candle datasets."""
    u = underlying.upper()
    try:
        if "FUT" in u:
            fpath = FUTURES_CANDLE_FILE
        elif "BANK" in u:
            fpath = BANKNIFTY_CANDLE_FILE
        else:
            fpath = NIFTY_CANDLE_FILE
        if os.path.exists(fpath):
            df = pd.read_csv(fpath)
            if not df.empty and "close" in df.columns:
                return float(df["close"].iloc[-1])
    except Exception:
        pass
    return None


def _read_csv_safe(path: str) -> pd.DataFrame:
    if os.path.exists(path):
        try:
            frame = pd.read_csv(path)
            if os.getenv("PAPER_LANE") and path == JOURNAL_CSV_FILE and "record_type" in frame:
                frame = frame[frame.record_type.eq("forward_paper")]
            return frame
        except Exception:
            pass
    return pd.DataFrame()


def _load_combined_ledger() -> pd.DataFrame:
    """Loads Option and Futures trade journals merged chronologically for log/day views."""
    if os.getenv("NFOP_NINE")=="1":
        import csv
        from src.nine import load
        from src.portfolios import ledger
        def read(path):
            with open(path,encoding="utf-8-sig",newline="") as f:
                return list(csv.DictReader(f))
        rows=list(ledger(read(JOURNAL_CSV_FILE),load()["growth"],read(FUTURES_JOURNAL_CSV_FILE)))
        for r in rows:
            r["_bucket"]="FUT" if r["portfolio"]=="FUTURES" else "OPT"
        rows.sort(key=lambda r:(r["date"],r.get("exit_time","")))
        return pd.DataFrame(rows or [],columns=None if rows else
                            ["date","portfolio","strategy","symbol","entry_time","exit_time","net_pnl"])
    frames = []
    df_opt = _read_csv_safe(JOURNAL_CSV_FILE)
    if not df_opt.empty and "date" in df_opt.columns:
        d1 = df_opt.copy()
        d1["_sort_date"] = d1["date"].astype(str)
        d1["_sort_time"] = d1.get("entry_time", "").astype(str)
        d1["_bucket"] = "OPT"
        frames.append(d1)

    df_fut = _read_csv_safe(FUTURES_JOURNAL_CSV_FILE)
    if not df_fut.empty:
        d2 = df_fut.copy()
        d2["date"] = d2.get("exit_date", d2.get("date", "")).astype(str)
        d2["leg"] = d2.get("direction", "")
        d2["strike"] = d2.get("symbol", "NIFTYFUT")
        d2["_sort_date"] = d2["date"].astype(str)
        d2["_sort_time"] = d2.get("exit_time", "").astype(str)
        d2["_bucket"] = "FUT"
        frames.append(d2)

    if not frames:
        return pd.DataFrame()
    df_all = pd.concat(frames, ignore_index=True)
    df_all.sort_values(by=["_sort_date", "_sort_time"], inplace=True)
    return df_all.reset_index(drop=True)

def load_live_active_positions() -> dict:
    """Loads active positions currently in-flight from active_positions.json."""
    if os.path.exists(ACTIVE_POS_FILE):
        try:
            with open(ACTIVE_POS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return {k: v for k, v in data.items() if v is not None}
        except (OSError, ValueError):
            return None
        return None
    return None if os.getenv("PAPER_LANE") else {}

def format_live_status_card(api=None) -> tuple[str, dict]:
    """Generates the live status & PnL message card and inline keyboard."""
    ist_now = get_ist_now()
    active_pos = load_live_active_positions()
    inline_kb = get_inline_status_markup()

    if active_pos is None:
        return "⚠️ Final E position file unavailable. Open positions unverified.", inline_kb
    if not active_pos:
        today_str = str(ist_now.date())
        df_opt = _read_csv_safe(JOURNAL_CSV_FILE)
        df_fut = _read_csv_safe(FUTURES_JOURNAL_CSV_FILE)
        t_opt = df_opt[df_opt["date"].astype(str) == today_str] if (not df_opt.empty and "date" in df_opt.columns) else pd.DataFrame()
        t_fut = df_fut[df_fut["date"].astype(str) == today_str] if (not df_fut.empty and "date" in df_fut.columns) else pd.DataFrame()

        today_trades_count = len(t_opt) + len(t_fut)
        today_net_pnl = (float(t_opt["net_pnl"].sum()) if not t_opt.empty else 0.0) + (float(t_fut["net_pnl"].sum()) if not t_fut.empty else 0.0)

        today_pnl_str = f"+₹{today_net_pnl:,.2f}" if today_net_pnl >= 0 else f"-₹{abs(today_net_pnl):,.2f}"
        today_perf_str = (
            f"• Executed Trades Today: {today_trades_count} (Opt: {len(t_opt)}, Fut: {len(t_fut)})\n"
            f"• Realized Net PnL: *{today_pnl_str}*\n"
        ) if today_trades_count > 0 else "• Closed Trades Today: 0 (No completed exits yet)\n"

        msg = (
            f"⚪ *NO OPEN POSITIONS IN-FLIGHT*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⏰ *Status Time:* {ist_now.strftime('%I:%M:%S %p')} IST\n"
            f"📅 *Date:* {ist_now.strftime('%A, %d-%b-%Y')}\n"
            f"💼 *Options Pool:* ₹0.00 / ₹{config.INITIAL_CAPITAL:,.2f}\n"
            f"⚡ *Futures Pool:* Flat / ₹{config.FUTURES_INITIAL_CAPITAL:,.2f}\n"
            f"🛡️ *State:* `No open trade`\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📈 *Today's Session So Far:*\n"
            f"{today_perf_str}"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Configured options strategies\n"
            f"• P1: {config.P1_STRATEGY_NAME} (SL -{int(config.P1_SL_PCT*100)}%, TP +{int(config.P1_TARGET_PCT*100)}%)\n"
            f"• P2: {config.P2_STRATEGY_NAME} (1D Swing, SL -{int(config.P2_SL_PCT*100)}%, TP +{int(config.P2_TARGET_PCT*100)}%)\n"
            f"• P3: {config.P3_STRATEGY_NAME} (3D Swing, SL -{int(config.P3_SL_PCT*100)}%, TP +{int(config.P3_TARGET_PCT*100)}%)\n"
            f"• P4: {config.P4_STRATEGY_NAME} (SL -{int(config.P4_SL_PCT*100)}%, TP +{int(config.P4_TARGET_PCT*100)}%)\n"
            f"\n{runtime_status()}"
        )
        return msg, inline_kb

    # Format active position(s)
    msg = (
        f"🟢 *ACTIVE IN-FLIGHT POSITION(S) DETECTED*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⏰ *Check Time:* {ist_now.strftime('%I:%M:%S %p')} IST\n"
    )

    for s_key, pos in active_pos.items():
        is_fut = (s_key == "f1") or (pos.get("instrument_type") == "FUTURES")
        s_name = pos.get("strategy_name") or (config.F1_STRATEGY_NAME if is_fut else f"Strategy {s_key.upper()}")
        entry_t_str = str(pos.get("entry_time", ""))
        cost = float(pos.get("cost", 0.0))

        # Elapsed time formatting
        elapsed_str = "Recent"
        try:
            if entry_t_str:
                e_dt = datetime.fromisoformat(entry_t_str.replace("Z", ""))
                mins = max(0, int((ist_now.replace(tzinfo=None) - e_dt.replace(tzinfo=None)).total_seconds() / 60.0))
                if mins >= 1440:
                    elapsed_str = f"{mins // 1440}d {(mins % 1440) // 60}h"
                elif mins >= 60:
                    elapsed_str = f"{mins // 60}h {mins % 60}m"
                else:
                    elapsed_str = f"{mins} mins"
        except Exception:
            pass

        if is_fut:
            direction = str(pos.get("direction", pos.get("opt_type", "LONG"))).upper()
            sym_str = str(pos.get("symbol") or pos.get("strike") or "NIFTYFUT")
            qty = int(pos.get("lot_size", config.LOT_SIZE)) * int(pos.get("lots", config.FUTURES_LOTS))
            entry_p = float(pos.get("entry_p", 0.0))
            sl_p = float(pos.get("sl_p", 0.0))
            cur_p = None
            c_fut = pos.get("contract")
            if api and c_fut and isinstance(c_fut, dict) and c_fut.get("token"):
                try:
                    ltp_res = api.ltpData(c_fut.get("exch_seg", "NFO"), c_fut.get("symbol", sym_str), str(c_fut["token"]))
                    if ltp_res and ltp_res.get("status") and ltp_res.get("data") and float(ltp_res["data"].get("ltp", 0)) > 0:
                        cur_p = round(float(ltp_res["data"]["ltp"]), 2)
                except Exception:
                    pass
            if cur_p is None:
                cur_p = get_latest_spot_price("FUT")

            if cur_p is None:
                msg += f"⚡ {s_name} · SMA 10/30 · {sym_str} · price and P&L unavailable\n"
                continue
            pts = (cur_p - entry_p) if direction == "LONG" else (entry_p - cur_p)
            unrealized_pnl = round(pts * qty, 2)
            p_emoji = "🟢" if unrealized_pnl >= 0 else "🔴"
            pnl_str = f"+₹{unrealized_pnl:,.2f}" if unrealized_pnl >= 0 else f"-₹{abs(unrealized_pnl):,.2f}"

            msg += (
                f"⚡ *Strategy:* `{s_name}`\n"
                f"🎯 *Contract:* `{sym_str}` (`{direction}` · {qty} Qty)\n"
                f"⏰ *Entry Time:* `{entry_t_str}` ({elapsed_str} in-flight 🌙)\n"
                f"💵 *Price:* Entry ₹{entry_p:,.2f} → Live ₹{cur_p:,.2f} ({pts:+.2f} pts)\n"
                f"{p_emoji} *LIVE UNREALIZED MTM:* *{pnl_str}*\n"
                f"🛑 *ATR Stop Loss:* ₹{sl_p:,.2f} | 🔄 *Exit:* `Opposite 15m SMA 10/30 Cross`\n"
                f"💰 *Margin:* ~₹{cost:,.0f} (Futures Pool: ₹{config.FUTURES_INITIAL_CAPITAL:,.0f})\n"
                f"📡 *Feed:* `{pos.get('data_feed', 'Angel One Real Futures')}`\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
            )
            continue

        if pos.get("entry_order"):
            from src.paper_books import bid_mark
            msg += (f"🟢 Final E · {s_name} · PAPER\n{pos['symbol']} · Entry ₹{pos['entry_p']:.2f}\n"
                    f"{bid_mark(pos,api,ist_now)}\n🛑 Base SL ₹{pos['sl_p']:.2f} · 🎯 TP ₹{pos['tp_p']:.2f}\n")
            continue
        is_banknifty = "bank" in s_name.lower() or s_key == "s1"
        lot_size = config.BANKNIFTY_LOT_SIZE if is_banknifty else config.LOT_SIZE
        sym_str = pos.get("strike") or pos.get("symbol") or ""
        p_val = float(pos.get("entry_p", 0.0))
        leg_type = str(pos.get("opt_type", "CE")).upper()
        default_tp = 1.0 + config.S1_TARGET_PCT if is_banknifty else 1.0 + config.S2_TARGET_PCT
        default_sl = 1.0 - config.S1_SL_PCT if is_banknifty else 1.0 - config.S2_SL_PCT
        tgt_p = float(pos.get("tp_p", pos.get("target_p", p_val * default_tp)))
        sl_p = float(pos.get("sl_p", pos.get("stop_p", p_val * default_sl)))

        cur_p = None
        c_opt = pos.get("contract")
        if api and c_opt and isinstance(c_opt, dict) and c_opt.get("token"):
            try:
                ltp_res = api.ltpData(c_opt.get("exch_seg", "NFO"), c_opt.get("symbol", sym_str), str(c_opt["token"]))
                if ltp_res and ltp_res.get("status") and ltp_res.get("data") and float(ltp_res["data"].get("ltp", 0)) > 0:
                    cur_p = round(float(ltp_res["data"]["ltp"]), 2)
            except Exception:
                pass

        if cur_p is None:
            msg += f"⚠️ {s_name} · {sym_str} · premium and P&L unavailable\n"
            continue
        unrealized_pnl = round((cur_p - p_val) * lot_size, 2)
        unrealized_pct = round(((cur_p - p_val) / max(0.1, p_val)) * 100.0, 1)

        p_emoji = "🟢" if unrealized_pnl >= 0 else "🔴"
        pnl_str = f"+₹{unrealized_pnl:,.2f}" if unrealized_pnl >= 0 else f"-₹{abs(unrealized_pnl):,.2f}"
        pct_str = f"+{unrealized_pct:.1f}%" if unrealized_pct >= 0 else f"{unrealized_pct:.1f}%"
        paper_badge = " *(Paper Only)*" if (s_key == "s2" or "scalper" in s_name.lower()) else ""

        msg += (
            f"📊 *Strategy:* `{s_name}`{paper_badge}\n"
            f"🎯 *Contract:* `{sym_str}`\n"
            f"⏰ *Entry Time:* `{entry_t_str}` ({elapsed_str} in-flight)\n"

            f"💰 *Capital Used:* *₹{cost:,.2f}* (1 Lot | Cap: ₹{config.MAX_CAPITAL_PER_TRADE:,.0f})\n"
            f"💵 *Premium:* Entry ₹{p_val:.2f} → Cur ₹{cur_p:.2f}\n"
            f"{p_emoji} *LIVE UNREALIZED PnL:* *{pnl_str}* ({pct_str})\n"
            f"🎯 *Target:* ₹{tgt_p:.2f} | 🛑 *SL:* ₹{sl_p:.2f}\n"
            f"📡 *Feed:* `{pos.get('data_feed', 'Angel One Real Traded')}`\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
        )

    return msg, inline_kb


def format_today_trades_card() -> tuple[str, dict]:
    """Generates today's executed trades report across Options and Futures."""
    ist_now = get_ist_now()
    today_str = str(ist_now.date())
    inline_kb = get_inline_status_markup()

    df_all = _load_combined_ledger()
    if df_all.empty or "date" not in df_all.columns:
        return (
            f"📜 *TODAY'S TRADE SUMMARY: {ist_now.strftime('%A, %d-%b-%Y')}*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"ℹ️ *No closed trades executed yet today.*",
            inline_kb,
        )

    today_trades = df_all[df_all["date"].astype(str) == today_str]
    if today_trades.empty:
        msg = (
            f"📜 *TODAY'S TRADE SUMMARY: {ist_now.strftime('%A, %d-%b-%Y')}*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"ℹ️ *No closed trades executed yet today.*\n\n"
            f"Bot is monitoring live candles during market hours (09:15 to 15:30 IST).\n"
            f"Tap *'📊 Live Status & PnL'* to check active open Options or Overnight Futures."
        )
        return msg, inline_kb

    count = len(today_trades)
    net_pnl = float(today_trades["net_pnl"].sum())
    gross_pnl = float(today_trades["gross_pnl"].sum()) if "gross_pnl" in today_trades.columns else net_pnl
    charges = float(today_trades["charges"].sum()) if "charges" in today_trades.columns else 0.0
    wins = len(today_trades[today_trades["net_pnl"] > 0])
    losses = len(today_trades[today_trades["net_pnl"] <= 0])
    g_str = f"+₹{gross_pnl:,.2f}" if gross_pnl >= 0 else f"-₹{abs(gross_pnl):,.2f}"
    n_str = f"+₹{net_pnl:,.2f}" if net_pnl >= 0 else f"-₹{abs(net_pnl):,.2f}"

    msg = (
        f"📜 *TODAY'S TRADE SUMMARY: {ist_now.strftime('%A, %d-%b-%Y')}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔢 *Total Closed Trades:* {count} ({wins} Wins / {losses} Losses)\n"
        f"💵 *Gross PnL:* {g_str}\n"
        f"📉 *Charges & Taxes:* ₹{charges:,.2f}\n"
        f"💎 *TODAY'S COMBINED NET:* *{n_str}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"*Executed Trades Breakdown:*\n"
    )

    for i, (_, r) in enumerate(today_trades.iterrows(), 1):
        tr_net = float(r.get("net_pnl", 0.0))
        tr_sign = "+" if tr_net > 0 else ""
        tr_emoji = "🟢" if tr_net > 0 else "🔴"
        s_name = str(r.get("strategy", ""))
        strike_str = str(r.get("strike", r.get("symbol", "")))
        entry_t = str(r.get("entry_time", ""))
        exit_t = str(r.get("exit_time", ""))
        reason = str(r.get("exit_reason", ""))
        e_pfx = f"{r.get('entry_date')} " if r.get("_bucket") == "FUT" and r.get("entry_date") else ""

        msg += (
            f"{tr_emoji} *Trade {i}:* `{s_name}`\n"
            f"   • Contract: `{strike_str}` ({r.get('leg', '')})\n"
            f"   • Time: {e_pfx}{entry_t} → {exit_t}\n"
            f"   • Net PnL: *{tr_sign}₹{tr_net:,.2f}* ({reason})\n"
        )

    return msg, inline_kb


def format_portfolio_summary_card() -> tuple[str, dict]:
    """Generates cumulative portfolio balance report separately for Options and Futures pools."""
    inline_kb = get_inline_status_markup()
    df_opt = _read_csv_safe(JOURNAL_CSV_FILE)
    df_fut = _read_csv_safe(FUTURES_JOURNAL_CSV_FILE)

    tot_trades = len(df_opt)
    tot_pnl = float(df_opt["net_pnl"].sum()) if not df_opt.empty and "net_pnl" in df_opt.columns else 0.0
    wins = len(df_opt[df_opt["net_pnl"] > 0]) if not df_opt.empty and "net_pnl" in df_opt.columns else 0
    losses = len(df_opt[df_opt["net_pnl"] <= 0]) if not df_opt.empty and "net_pnl" in df_opt.columns else 0
    wr = (wins / tot_trades * 100.0) if tot_trades > 0 else 0.0
    current_bal = round(config.INITIAL_CAPITAL + tot_pnl, 2)
    ret_pct = ((current_bal - config.INITIAL_CAPITAL) / config.INITIAL_CAPITAL) * 100.0
    pnl_str = f"+₹{tot_pnl:,.2f}" if tot_pnl >= 0 else f"-₹{abs(tot_pnl):,.2f}"
    ret_str = f"+{ret_pct:.1f}%" if ret_pct >= 0 else f"{ret_pct:.1f}%"

    f_trades = len(df_fut)
    f_pnl = float(df_fut["net_pnl"].sum()) if not df_fut.empty and "net_pnl" in df_fut.columns else 0.0
    f_wins = len(df_fut[df_fut["net_pnl"] > 0]) if not df_fut.empty and "net_pnl" in df_fut.columns else 0
    f_losses = len(df_fut[df_fut["net_pnl"] <= 0]) if not df_fut.empty and "net_pnl" in df_fut.columns else 0
    f_wr = (f_wins / f_trades * 100.0) if f_trades > 0 else 0.0
    f_bal = round(config.FUTURES_INITIAL_CAPITAL + f_pnl, 2)
    f_ret_pct = ((f_bal - config.FUTURES_INITIAL_CAPITAL) / config.FUTURES_INITIAL_CAPITAL) * 100.0
    f_pnl_str = f"+₹{f_pnl:,.2f}" if f_pnl >= 0 else f"-₹{abs(f_pnl):,.2f}"
    f_ret_str = f"+{f_ret_pct:.1f}%" if f_ret_pct >= 0 else f"{f_ret_pct:.1f}%"

    msg = (
        f"💼 *PORTFOLIO ACCOUNT BALANCES*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 *FINAL E (P1–P4 Paper-Only):*\n"
        f"   • Starting Capital: INR {config.INITIAL_CAPITAL:,.2f}\n"
        f"   • Cumulative Net PnL: *{pnl_str}*\n"
        f"   • Current Balance: *₹{current_bal:,.2f}* ({ret_str})\n"
        f"   • Trades: {tot_trades} | WR: *{wr:.1f}%* ({wins}W/{losses}L)\n"
        f"   • Max Cap/Trade: ₹{config.MAX_CAPITAL_PER_TRADE:,.0f}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⚡ *FUTURES TREND F1 (separate, off in Final E):*\n"
        f"   • Futures Pool: INR {config.FUTURES_INITIAL_CAPITAL:,.2f}\n"
        f"   • Cumulative Net PnL: *{f_pnl_str}*\n"
        f"   • Current Balance: *₹{f_bal:,.2f}* ({f_ret_str})\n"
        f"   • Closed Trades: {f_trades} | WR: *{f_wr:.1f}%* ({f_wins}W/{f_losses}L)\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🤖 *Sync Status:* Live & Synchronized with GitHub Journals"
    )
    return msg, inline_kb

def format_journal_paginated_card(page: int = 1, page_size: int = 6) -> tuple[str, dict]:
    """
    Generates an interactive, paginated view of the complete trade journal.
    Shows trades sorted newest-first, with interactive inline navigation buttons.
    """
    default_kb = get_inline_status_markup()
    df = _load_combined_ledger()
    if df.empty:
        return "ℹ️ *No closed trades logged yet.*", default_kb

    tot_trades = len(df)
    tot_pages = max(1, (tot_trades + page_size - 1) // page_size)
    page = max(1, min(page, tot_pages))

    tot_pnl = float(df["net_pnl"].sum()) if "net_pnl" in df.columns else 0.0
    wins = len(df[df["net_pnl"] > 0]) if "net_pnl" in df.columns else 0
    losses = len(df[df["net_pnl"] <= 0]) if "net_pnl" in df.columns else 0
    wr = (wins / tot_trades * 100.0) if tot_trades > 0 else 0.0
    cum_pnl_str = f"+₹{tot_pnl:,.2f}" if tot_pnl >= 0 else f"-₹{abs(tot_pnl):,.2f}"

    # Reverse order so newest trades appear first
    df_rev = df.iloc[::-1].reset_index(drop=True)
    start_idx = (page - 1) * page_size
    end_idx = min(start_idx + page_size, tot_trades)
    page_trades = df_rev.iloc[start_idx:end_idx]

    if "portfolio" in df:
        df_opt=df[df["_bucket"]=="OPT"]
        df_fut=df[df["_bucket"]=="FUT"]
    else:
        df_opt = _read_csv_safe(JOURNAL_CSV_FILE)
        df_fut = _read_csv_safe(FUTURES_JOURNAL_CSV_FILE)
    opt_pnl = float(df_opt["net_pnl"].sum()) if not df_opt.empty and "net_pnl" in df_opt.columns else 0.0
    fut_pnl = float(df_fut["net_pnl"].sum()) if not df_fut.empty and "net_pnl" in df_fut.columns else 0.0

    msg = (
        f"📖 *OPTIONS + FUTURES JOURNAL (Page {page} of {tot_pages})*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔢 *Total Trades:* {tot_trades} | Win Rate: *{wr:.1f}%* ({wins}W / {losses}L)\n"
        f"📊 *Options PnL:* *₹{opt_pnl:+,.2f}* | ⚡ *Futures PnL:* *₹{fut_pnl:+,.2f}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"*Trade Logs (Showing #{tot_trades - start_idx} to #{tot_trades - end_idx + 1}):*\n\n"
    )

    if "portfolio" in df:
        from src.portfolios import LABEL
        msg=f"📖 Paper exits · {page}/{tot_pages} · {tot_trades} trades · {wr:.1f}% wins\n"
        for key,label in LABEL.items():
            net=df.loc[df["portfolio"]==key,"net_pnl"].sum()
            msg+=f"{label} · ₹{net:+,.2f}\n"
        msg+="\n"
    for i, (_, r) in enumerate(page_trades.iterrows()):
        actual_trade_num = tot_trades - (start_idx + i)
        net = float(r.get("net_pnl", 0.0))
        sign = "+" if net > 0 else ""
        emoji = "🟢" if net > 0 else "🔴"
        date_str = str(r.get("date", ""))
        strat = str(r.get("strategy", "")).replace("Strategy ", "S")
        strike = str(r.get("strike", ""))
        e_time = str(r.get("entry_time", ""))
        x_time = str(r.get("exit_time", ""))
        e_p = float(r.get("entry_p", 0.0))
        x_p = float(r.get("exit_p", 0.0))
        cost = float(r.get("capital_used", 0.0))
        reason = str(r.get("exit_reason", ""))
        ret_pct = ((net / cost) * 100.0) if cost > 0 else 0.0
        ret_sign = "+" if ret_pct >= 0 else ""

        msg += (
            f"{emoji} *#{actual_trade_num} | {date_str}* • `{strat}`\n"
            f"   • Strike: `{strike}`\n"
            f"   • Time: {e_time} → {x_time}\n"
            f"   • Prices: ₹{e_p:.2f} → ₹{x_p:.2f} (Cost: ₹{cost:,.2f})\n"
            f"   • Net PnL: *{sign}₹{net:,.2f}* ({ret_sign}{ret_pct:.1f}%) | `{reason}`\n\n"
        )

    prev_p = max(1, page - 1)
    next_p = min(tot_pages, page + 1)
    inline_kb = {
        "inline_keyboard": [
            [
                {"text": "◀️ Newer" if page > 1 else "⏺️ Top", "callback_data": f"jp_{prev_p}" if page > 1 else "noop"},
                {"text": f"📄 {page}/{tot_pages}", "callback_data": "noop"},
                {"text": "Older ▶️" if page < tot_pages else "⏺️ End", "callback_data": f"jp_{next_p}" if page < tot_pages else "noop"}
            ],
            [
                {"text": "📑 Full Chat Log", "callback_data": "all_trades_full"},
                {"text": "📥 Download Files", "callback_data": "download_files"}
            ],
            [
                {"text": "📊 Live Status", "callback_data": "status"},
                {"text": "🔄 Refresh", "callback_data": f"jp_{page}"}
            ]
        ]
    }
    return msg, inline_kb

def format_journal_recent_card(page: int = 1) -> tuple[str, dict]:
    """Alias for backwards compatibility with test harnesses and callers."""
    return format_journal_paginated_card(page=page)

def send_all_trade_logs(chat_id: str):
    """Sends the complete trade journal history to the user in clean sequential message batches."""
    df = _load_combined_ledger()
    if df.empty:
        reply_telegram_message(chat_id, "ℹ️ *No trades logged yet.*")
        return

    if "portfolio" in df:
        df_opt=df[df["_bucket"]=="OPT"]
        df_fut=df[df["_bucket"]=="FUT"]
    else:
        df_opt = _read_csv_safe(JOURNAL_CSV_FILE)
        df_fut = _read_csv_safe(FUTURES_JOURNAL_CSV_FILE)
    opt_pnl = float(df_opt["net_pnl"].sum()) if not df_opt.empty and "net_pnl" in df_opt.columns else 0.0
    fut_pnl = float(df_fut["net_pnl"].sum()) if not df_fut.empty and "net_pnl" in df_fut.columns else 0.0
    tot_trades = len(df)
    wins = len(df[df["net_pnl"] > 0]) if "net_pnl" in df.columns else 0
    losses = len(df[df["net_pnl"] <= 0]) if "net_pnl" in df.columns else 0
    wr = (wins / tot_trades * 100.0) if tot_trades > 0 else 0.0
    opt_bal = round((175000 if "portfolio" in df else config.INITIAL_CAPITAL) + opt_pnl, 2)
    fut_bal = round(config.FUTURES_INITIAL_CAPITAL + fut_pnl, 2)

    intro_msg = (
        f"📑 *COMPLETE MULTI-INDEX TRADE JOURNAL LOGS*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔢 *Total Trades Taken:* {tot_trades} (Opt: {len(df_opt)}, Fut: {len(df_fut)})\n"
        f"🎯 *Win Rate:* *{wr:.1f}%* ({wins} Wins / {losses} Losses)\n"
        f"📊 *Options Net PnL:* *₹{opt_pnl:+,.2f}* (Bal: ₹{opt_bal:,.2f})\n"
        f"⚡ *Futures Net PnL:* *₹{fut_pnl:+,.2f}* (Bal: ₹{fut_bal:,.2f})\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⬇️ *Sending all {tot_trades} executed trades chronologically below:*"
    )
    reply_telegram_message(chat_id, intro_msg)
    time.sleep(0.4)

    batch_size = 8
    num_batches = (tot_trades + batch_size - 1) // batch_size

    for b in range(num_batches):
        b_df = df.iloc[b * batch_size : (b + 1) * batch_size]
        batch_msg = (
            f"📜 *TRADE LOGS: #{b * batch_size + 1} to #{min(tot_trades, (b + 1) * batch_size)} (Part {b+1}/{num_batches})*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
        )
        for i, (_, r) in enumerate(b_df.iterrows(), start=b * batch_size + 1):
            net = float(r.get("net_pnl", 0.0))
            sign = "+" if net > 0 else ""
            emoji = "🟢" if net > 0 else "🔴"
            date_str = str(r.get("date", ""))
            strat = str(r.get("strategy", ""))
            strike = str(r.get("strike", ""))
            e_time = str(r.get("entry_time", ""))
            x_time = str(r.get("exit_time", ""))
            e_p = float(r.get("entry_p", 0.0))
            x_p = float(r.get("exit_p", 0.0))
            cost = float(r.get("capital_used", 0.0))
            reason = str(r.get("exit_reason", ""))

            batch_msg += (
                f"{emoji} *#{i} | {date_str}* • `{strat}`\n"
                f"   • Strikes: `{strike}`\n"
                f"   • Time: {e_time} → {x_time}\n"
                f"   • Prices: ₹{e_p:.2f} → ₹{x_p:.2f} (Cost: ₹{cost:,.2f})\n"
                f"   • Net PnL: *{sign}₹{net:,.2f}* | `{reason}`\n\n"
            )
        reply_telegram_message(chat_id, batch_msg)
        time.sleep(0.5)

    send_journal_files(chat_id)

def send_journal_files(chat_id: str):
    """Sends trade_journal.md, trade_journal.csv, and futures_journal.csv directly to chat."""
    if os.getenv("NFOP_NINE")=="1":
        import tempfile
        from src.portfolios import LABEL
        df=_load_combined_ledger()
        with tempfile.TemporaryDirectory() as folder:
            for key,label in LABEL.items():
                file=os.path.join(folder,key.lower()+"_paper.csv")
                rows=df[df["portfolio"]==key].drop(columns=["_bucket"],errors="ignore")
                if not rows.empty:
                    rows=rows.dropna(axis=1,how="all")
                rows.to_csv(file,index=False,encoding="utf-8-sig")
                if not reply_telegram_document(chat_id,file,caption=f"{label} · {len(rows)} closed"):
                    reply_telegram_message(chat_id,"⚠️ Download failed · "+label)
        return
    sent_any = False
    if os.path.exists(JOURNAL_MD_FILE):
        caption = "📄 *Complete Options + Futures Markdown Trade Journal*\nContains live active positions, both pools, and full trade ledger."
        if reply_telegram_document(chat_id, JOURNAL_MD_FILE, caption=caption):
            sent_any = True
    time.sleep(0.4)
    if os.path.exists(JOURNAL_CSV_FILE):
        caption = "📊 *Options Trade Ledger (CSV)*\nReady for Excel, Google Sheets, or custom analytics."
        if reply_telegram_document(chat_id, JOURNAL_CSV_FILE, caption=caption):
            sent_any = True
    time.sleep(0.4)
    if os.path.exists(FUTURES_JOURNAL_CSV_FILE):
        caption = "⚡ *Futures F1 Trade Ledger (CSV)*\nNIFTY 15M SMA 10/30 Overnight Futures trades."
        if reply_telegram_document(chat_id, FUTURES_JOURNAL_CSV_FILE, caption=caption):
            sent_any = True

    if not sent_any:
        reply_telegram_message(chat_id, "ℹ️ *Journal files not found on disk yet.*")

def format_day_trades_card(query_date_str: str) -> tuple[str, dict]:
    """Generates a detailed trade log card for a specific date across Options & Futures."""
    inline_kb = get_inline_status_markup()
    df = _load_combined_ledger()
    if df.empty or "date" not in df.columns:
        return "ℹ️ *No trades found.*", inline_kb

    q = query_date_str.strip().lower()
    ist_now = get_ist_now()
    if q in ["today", "now"]:
        target_date = str(ist_now.date())
    elif q in ["yesterday", "prev"]:
        target_date = str((ist_now - timedelta(days=1)).date())
    else:
        target_date = query_date_str
        all_dates = df["date"].astype(str).unique().tolist()
        matched = [d for d in all_dates if q in d.lower()]
        if matched:
            target_date = matched[-1]

    day_trades = df[df["date"].astype(str) == target_date]
    if day_trades.empty:
        avail_dates = ", ".join(df["date"].astype(str).unique()[-6:])
        return f"ℹ️ *No trades found for date:* `{query_date_str}`\n\n*Available recent dates:* {avail_dates}", inline_kb

    count = len(day_trades)
    net_pnl = float(day_trades["net_pnl"].sum())
    gross_pnl = float(day_trades["gross_pnl"].sum()) if "gross_pnl" in day_trades.columns else net_pnl
    charges = float(day_trades["charges"].sum()) if "charges" in day_trades.columns else 0.0
    wins = len(day_trades[day_trades["net_pnl"] > 0])
    losses = len(day_trades[day_trades["net_pnl"] <= 0])
    g_str = f"+₹{gross_pnl:,.2f}" if gross_pnl >= 0 else f"-₹{abs(gross_pnl):,.2f}"
    n_str = f"+₹{net_pnl:,.2f}" if net_pnl >= 0 else f"-₹{abs(net_pnl):,.2f}"

    msg = (
        f"📜 *TRADE LOGS FOR {target_date}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔢 *Executed Trades:* {count} ({wins} Wins / {losses} Losses)\n"
        f"💵 *Gross PnL:* {g_str}\n"
        f"📉 *Charges & Brokerage:* ₹{charges:,.2f}\n"
        f"💎 *DAY NET PnL:* *{n_str}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"*Executed Trades:*\n\n"
    )

    for i, (_, r) in enumerate(day_trades.iterrows(), 1):
        tr_net = float(r.get("net_pnl", 0.0))
        tr_sign = "+" if tr_net > 0 else ""
        tr_emoji = "🟢" if tr_net > 0 else "🔴"
        s_name = str(r.get("strategy", ""))
        strike_str = str(r.get("strike", ""))
        entry_t = str(r.get("entry_time", ""))
        exit_t = str(r.get("exit_time", ""))
        e_p = float(r.get("entry_p", 0.0))
        x_p = float(r.get("exit_p", 0.0))
        cost = float(r.get("capital_used", 0.0))
        reason = str(r.get("exit_reason", ""))

        msg += (
            f"{tr_emoji} *Trade {i}:* `{s_name}`\n"
            f"   • Strikes: `{strike_str}`\n"
            f"   • Time: {entry_t} → {exit_t}\n"
            f"   • Prices: ₹{e_p:.2f} → ₹{x_p:.2f} (Cost: ₹{cost:,.2f})\n"
            f"   • Net PnL: *{tr_sign}₹{tr_net:,.2f}* | `{reason}`\n\n"
        )

    return msg, inline_kb

def reply_telegram_document(chat_id: str, file_path: str, caption: str = "", reply_to_message_id: int = None) -> bool:
    """Sends a document in response to a user command or button tap."""
    token = get_telegram_token()
    if not token or not chat_id or not os.path.exists(file_path):
        return False
    url = f"https://api.telegram.org/bot{token}/sendDocument"
    for attempt in range(3):
        try:
            with open(file_path, "rb") as f:
                files = {"document": (os.path.basename(file_path), f)}
                data = {"chat_id": chat_id, "caption": caption, "parse_mode": "Markdown"}
                if reply_to_message_id:
                    data["reply_to_message_id"] = reply_to_message_id
                r = requests.post(url, data=data, files=files, timeout=30)
                if r.status_code == 200:
                    return True
                elif "can't parse entities" in r.text or "Bad Request" in r.text:
                    data["parse_mode"] = ""
                    f.seek(0)
                    r2 = requests.post(url, data=data, files=files, timeout=30)
                    if r2.status_code == 200:
                        return True
        except Exception:
            time.sleep(1.0)
    return False

def reply_telegram_message(chat_id: str, text: str, reply_markup: dict = None, reply_to_message_id: int = None) -> bool:
    """Sends a direct response to the user's command or button tap."""
    token = get_telegram_token()
    if not token or not chat_id:
        return False

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "Markdown",
        "reply_markup": reply_markup if reply_markup is not None else get_main_keyboard_markup()
    }
    if reply_to_message_id:
        payload["reply_to_message_id"] = reply_to_message_id

    headers = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
    for attempt in range(3):
        try:
            r = requests.post(url, json=payload, headers=headers, timeout=12)
            if r.status_code == 200:
                return True
            elif "can't parse entities" in r.text:
                payload["parse_mode"] = ""
                r2 = requests.post(url, json=payload, headers=headers, timeout=12)
                return r2.status_code == 200
        except Exception:
            time.sleep(1.0)
    return False

def edit_telegram_message(chat_id: str, message_id: int, text: str, reply_markup: dict = None) -> bool:
    """Edits an existing Telegram message in place for smooth UI updates."""
    token = get_telegram_token()
    if not token or not chat_id or not message_id:
        return False

    url = f"https://api.telegram.org/bot{token}/editMessageText"
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text,
        "parse_mode": "Markdown",
        "reply_markup": reply_markup
    }
    headers = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
    try:
        r = requests.post(url, json=payload, headers=headers, timeout=10)
        if r.status_code == 200:
            return True
        elif "message is not modified" in r.text:
            return True
        elif "can't parse entities" in r.text:
            payload["parse_mode"] = ""
            r2 = requests.post(url, json=payload, headers=headers, timeout=10)
            return r2.status_code == 200
    except Exception:
        pass
    return False

def answer_callback_query(callback_query_id: str, text: str = "") -> bool:
    """Dismisses the Telegram loading state for an inline button tap."""
    token = get_telegram_token()
    if not token or not callback_query_id:
        return False
    url = f"https://api.telegram.org/bot{token}/answerCallbackQuery"
    try:
        requests.post(url, json={"callback_query_id": callback_query_id, "text": text}, timeout=8)
        return True
    except Exception:
        return False

def runtime_status():
    if not os.getenv("PAPER_LANE"):
        return "See the session monitor for live scan coverage."
    if os.getenv("NFOP_NINE")=="1":
        return "🟢 Nine · /status · /nifty · /banknifty · /futures · Real orders disabled."
    return "🟢 Final E · /e · Futures F1 off · Real orders disabled."


def handle_incoming_update(update: dict, api=None):
    """Processes a single incoming Telegram update (Message or Inline Button Callback)."""
    token = get_telegram_token()
    user_chat_id = get_or_detect_chat_id()
    expected_chat_id = str(user_chat_id).strip() if user_chat_id else ""

    if not expected_chat_id:
        return

    # 1. Handle Inline Button Callbacks
    if "callback_query" in update:
        cb = update["callback_query"]
        cb_id = cb.get("id")
        cb_data = cb.get("data", "")
        msg = cb.get("message", {})
        sender_id = str(cb.get("from", {}).get("id") or msg.get("chat", {}).get("id") or "")
        chat_id = str(msg.get("chat", {}).get("id") or user_chat_id)
        msg_id = msg.get("message_id")

        if sender_id != expected_chat_id:
            answer_callback_query(cb_id, text="⚠️ Unauthorized access.")
            return

        answer_callback_query(cb_id, text="Updating status...")
        _maybe_pull_cloud_state()

        text, markup = "", None
        if os.getenv("NFOP_NINE")=="1" and cb_data in ("status","refresh","today","summary","balance"):
            from src.nine import load,summary
            now=get_ist_now()
            text=summary(load(),now.date(),"/"+cb_data,api,now)
            markup=get_inline_status_markup()
        elif cb_data in ["status", "refresh"]:
            text, markup = format_live_status_card(api=api)
        elif cb_data == "today":
            text, markup = format_today_trades_card()
        elif cb_data in ["summary", "balance"]:
            text, markup = format_portfolio_summary_card()
        elif cb_data == "journal":
            text, markup = format_journal_paginated_card(page=1)
        elif cb_data.startswith("jp_"):
            try:
                p_num = int(cb_data.split("_")[1])
            except Exception:
                p_num = 1
            text, markup = format_journal_paginated_card(page=p_num)
        elif cb_data == "all_trades_full":
            send_all_trade_logs(chat_id)
            return
        elif cb_data == "download_files":
            send_journal_files(chat_id)
            return
        elif cb_data == "noop":
            return

        if text:
            edited = False
            if msg_id:
                edited = edit_telegram_message(chat_id, msg_id, text, reply_markup=markup)
            if not edited:
                reply_telegram_message(chat_id, text, reply_markup=markup)
        return

    # 2. Handle Text Messages and Reply Keyboard button presses
    if "message" in update:
        m = update["message"]
        text_raw = str(m.get("text", "")).strip()
        sender_id = str(m.get("from", {}).get("id") or m.get("chat", {}).get("id") or "")
        chat_id = str(m.get("chat", {}).get("id") or user_chat_id)
        msg_id = m.get("message_id")

        if not text_raw:
            return

        if sender_id != expected_chat_id:
            reply_telegram_message(chat_id, "⚠️ *Access Restricted*\nThis trading bot is restricted to its authorized administrator.")
            return

        cmd = text_raw.lower()
        if os.getenv("NFOP_NINE")=="1":
            from src.portfolios import COMMANDS
            cmd=COMMANDS.get(cmd,cmd)
            if cmd.startswith(("📊","📜","📈","💼")):cmd="/status"
            if cmd in ("status","pnl","summary","balance","today","trades"):
                cmd="/"+cmd
        _maybe_pull_cloud_state()

        if os.getenv("NFOP_NINE")=="1" and cmd.split("@")[0] in (
                "/nifty","/banknifty","/e","/status","/pnl","/portfolio","/today","/summary","/balance","/trades","/growth","/futures","/scans","/health","/strategies","/performance","/start","/help"):
            from src.nine import load, summary
            try:
                state=load()
                day=get_ist_now().date()
                command=cmd.split("@")[0]
                text=summary(state,day,command,api,get_ist_now())
            except (KeyError, OSError, TypeError, ValueError):
                text="⚠️ Unified checkpoint unavailable. Check the owner."
            reply_telegram_message(chat_id,text,reply_to_message_id=msg_id)
            return
        if cmd in ("/e","/compare","/a","/b","/journalb"):
            from src.paper_books import card
            from src.data.paper_depth import ist_now
            now = ist_now()
            try:
                summary = card("E",now.date(),depth=api,now=now)
            except (OSError, ValueError, KeyError, TypeError):
                summary = "⚠️ Final E state unavailable. Check journal and positions."
            reply_telegram_message(chat_id,summary,reply_to_message_id=msg_id)
        elif any(cmd.startswith(x) for x in ["/status", "/pnl", "status", "pnl", "📊 live status & pnl", "📊"]):
            resp, markup = format_live_status_card(api=api)
            reply_telegram_message(chat_id, resp, reply_markup=markup, reply_to_message_id=msg_id)

        elif any(cmd.startswith(x) for x in ["/today", "today", "📜 today's trades", "📜"]):
            resp, markup = format_today_trades_card()
            reply_telegram_message(chat_id, resp, reply_markup=markup, reply_to_message_id=msg_id)

        elif any(cmd.startswith(x) for x in ["/summary", "/balance", "summary", "balance", "💼 portfolio balance", "💼"]):
            resp, markup = format_portfolio_summary_card()
            reply_telegram_message(chat_id, resp, reply_markup=markup, reply_to_message_id=msg_id)

        elif any(cmd.startswith(x) for x in ["/alltrades", "/fulllog", "📑 all trade logs", "📑"]):
            send_all_trade_logs(chat_id)

        elif any(cmd.startswith(x) for x in ["/download", "/export", "/files", "/file", "📥 download journal files", "📥"]):
            send_journal_files(chat_id)

        elif cmd.startswith("/day"):
            parts = text_raw.split(maxsplit=1)
            date_arg = parts[1] if len(parts) > 1 else "today"
            resp, markup = format_day_trades_card(date_arg)
            reply_telegram_message(chat_id, resp, reply_markup=markup, reply_to_message_id=msg_id)

        elif any(cmd.startswith(x) for x in ["/journal", "journal", "/trades", "trades", "/logs", "logs", "📖 trade journal", "📖"]):
            parts = text_raw.split()
            page_arg = 1
            if len(parts) > 1:
                arg_str = parts[1].lower()
                if arg_str in ["all", "full"]:
                    send_all_trade_logs(chat_id)
                    return
                elif arg_str in ["download", "file", "csv", "md"]:
                    send_journal_files(chat_id)
                    return
                else:
                    try:
                        page_arg = int(arg_str)
                    except Exception:
                        page_arg = 1
            resp, markup = format_journal_paginated_card(page=page_arg)
            reply_telegram_message(chat_id, resp, reply_markup=markup, reply_to_message_id=msg_id)

        elif any(cmd.startswith(x) for x in ["/start", "/help", "/menu", "help", "menu"]):
            welcome_msg = (
                f"🤖 *Nifty Multi-Index Trading Bot Control Panel*\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"Welcome! Use the permanent buttons below or type commands anytime:\n\n"
                f"• *📊 Live Status & PnL* (`/status`, `/pnl`)\n"
                f"  Check active in-flight trades, entry prices, targets, SL, and live PnL.\n\n"
                f"• *📜 Today's Trades* (`/today`)\n"
                f"  View all trades executed today and daily net return.\n\n"
                f"• *💼 Portfolio Balance* (`/summary`, `/balance`)\n"
                f"  View capital, cumulative PnL, win rate, and total return.\n\n"
                f"• *📖 Trade Journal* (`/journal`, `/trades`)\n"
                f"  Browse complete trade history with interactive ◀️ Newer / Older ▶️ buttons!\n"
                f"  *Tip:* Jump to any page with `/journal 2` or `/trades 3`.\n\n"
                f"• *📑 All Trade Logs* (`/alltrades`, `/fulllog`)\n"
                f"  Sends the entire complete trade journal directly into Telegram.\n\n"
                f"• *📥 Download Journal Files* (`/download`, `/export`)\n"
                f"  Sends `trade_journal.md`, `trade_journal.csv`, and `futures_journal.csv` to your device.\n\n"
                f"• *📅 Specific Day Trades* (`/day YYYY-MM-DD`)\n"
                f"  View all trades for any date (e.g. `/day today`, `/day 2026-10-15`).\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🔔 *All entry and exit alerts are pushed instantly with 0 duplicates!*"
            )
            reply_telegram_message(chat_id, welcome_msg, reply_markup=get_main_keyboard_markup(), reply_to_message_id=msg_id)

def run_telegram_polling_loop(api=None, stop_event: threading.Event = None):
    """Background polling loop that continuously listens for incoming user button taps and commands."""
    token = get_telegram_token()
    if not token:
        print("[TELEGRAM-BOT] Token not found. Interactive listener disabled.")
        return

    print("[TELEGRAM-BOT] Interactive Telegram Listener started (Listening for buttons & commands)...")
    url = f"https://api.telegram.org/bot{token}/getUpdates"
    offset = None

    while stop_event is None or not stop_event.is_set():
        params = {"timeout": 10}
        if offset is not None:
            params["offset"] = offset

        try:
            r = requests.get(url, params=params, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
            if r.status_code == 200:
                data = r.json()
                if data.get("ok") and stop_event is not None:
                    stop_event.last_poll_ok = time.monotonic()
                if data.get("ok") and data.get("result"):
                    for update in data["result"]:
                        offset = update["update_id"] + 1
                        try:
                            handle_incoming_update(update, api=api)
                        except Exception as u_err:
                            print("[WARN] Telegram update failed",type(u_err).__name__)
            elif r.status_code == 409:
                # Conflict (another instance polling) - back off politely
                time.sleep(5)
        except Exception:
            time.sleep(2)

def start_interactive_bot_daemon(api=None) -> tuple[threading.Thread, threading.Event]:
    """Starts the interactive bot listener in a background daemon thread."""
    stop_event = threading.Event()
    stop_event.last_poll_ok = None
    thread = threading.Thread(target=run_telegram_polling_loop, kwargs={"api": api, "stop_event": stop_event}, daemon=True)
    thread.start()
    return thread, stop_event

if __name__ == "__main__":
    print("Starting standalone interactive Telegram bot service...")
    run_telegram_polling_loop()
