"""
Automated Trade Journal Manager & Historical Backfill Engine.
Manages:
1. data/audited_days.json - Tracks all audited historical trading dates to prevent duplicate evaluations.
2. data/active_positions.json - Tracks live in-flight positions across all 4 strategies.
3. data/trade_journal.csv - Single source of truth for all completed trades.
4. data/trade_journal.md - Live formatted markdown journal showing active open positions, performance stats, and trade ledger.
5. auto_catchup_missing_trading_days - Backfills and audits any missed trading days in chronological order.
"""

import os
import re
import sys
import json
import datetime
import pandas as pd
from typing import Dict, Any, List, Optional
from config import config
from src.utils.git_sync import git_sync_push

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA_DIR = os.path.join(BASE_DIR, "data")
TRADE_JOURNAL_CSV = os.path.join(DATA_DIR, "trade_journal.csv")
TRADE_JOURNAL_MD = os.path.join(DATA_DIR, "trade_journal.md")
ACTIVE_POSITIONS_JSON = os.path.join(DATA_DIR, "active_positions.json")
AUDITED_DAYS_JSON = os.path.join(DATA_DIR, "audited_days.json")
LEDGER_CSV = os.path.join(DATA_DIR, "paper_trading_ledger.csv")
DEFAULT_FUTURES_JOURNAL_CSV = os.path.join(DATA_DIR, "futures_journal.csv")
DEFAULT_FUTURES_STATE_JSON = os.path.join(DATA_DIR, "futures_state.json")
FUTURES_JOURNAL_CSV = DEFAULT_FUTURES_JOURNAL_CSV
FUTURES_STATE_JSON = DEFAULT_FUTURES_STATE_JSON


def _get_ist_now() -> datetime.datetime:
    return (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)).replace(tzinfo=None)


def get_futures_journal_path() -> str:
    if FUTURES_JOURNAL_CSV != DEFAULT_FUTURES_JOURNAL_CSV:
        return FUTURES_JOURNAL_CSV
    return os.path.join(DATA_DIR, "futures_journal.csv")


def get_futures_state_path() -> str:
    if FUTURES_STATE_JSON != DEFAULT_FUTURES_STATE_JSON:
        return FUTURES_STATE_JSON
    return os.path.join(DATA_DIR, "futures_state.json")


def load_futures_state() -> Dict[str, Any]:
    """Loads persistent cursor and active contract metadata for Futures F1."""
    path = get_futures_state_path()
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data
        except Exception:
            pass
    return {}


def save_futures_state(state: Dict[str, Any]):
    """Atomically persists Futures F1 cursor and contract tracking state."""
    path = get_futures_state_path()
    os.makedirs(os.path.dirname(path) or DATA_DIR, exist_ok=True)
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, default=str)
    os.replace(path + ".tmp", path)

def load_audited_days() -> List[str]:
    """Loads list of audited trading dates (YYYY-MM-DD)."""
    os.makedirs(DATA_DIR, exist_ok=True)
    if os.path.exists(AUDITED_DAYS_JSON):
        try:
            with open(AUDITED_DAYS_JSON, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    return sorted(list(set(str(d) for d in data)))
        except Exception:
            pass
    # Fallback initialize from trade_journal.csv if audited_days.json doesn't exist
    dates = set()
    if os.path.exists(TRADE_JOURNAL_CSV):
        try:
            df = pd.read_csv(TRADE_JOURNAL_CSV)
            if not df.empty and "date" in df.columns:
                dates = set(df["date"].dropna().astype(str).unique().tolist())
        except Exception:
            pass
    return sorted(list(dates))

def save_audited_days(audited_days: List[str]):
    """Persists audited trading dates list to JSON."""
    os.makedirs(DATA_DIR, exist_ok=True)
    clean_days = sorted(list(set(str(d) for d in audited_days)))
    with open(AUDITED_DAYS_JSON, "w", encoding="utf-8") as f:
        json.dump(clean_days, f, indent=2)

def mark_day_as_audited(date_str: str):
    """Marks a specific trading day as audited."""
    days = load_audited_days()
    d_clean = str(date_str)
    if d_clean not in days:
        days.append(d_clean)
        save_audited_days(days)

def load_active_positions() -> Dict[str, Any]:
    """Loads current live active in-flight positions."""
    if os.path.exists(ACTIVE_POSITIONS_JSON):
        try:
            with open(ACTIVE_POSITIONS_JSON, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data
        except Exception:
            pass
    return {}

def save_active_positions(positions: Dict[str, Any]):
    """Persists active positions to active_positions.json."""
    os.makedirs(DATA_DIR, exist_ok=True)
    clean_pos = {}
    for k, v in positions.items():
        if v is not None:
            c = dict(v)
            if "entry_time" in c and hasattr(c["entry_time"], "isoformat"):
                c["entry_time"] = c["entry_time"].isoformat()
            # remove unpicklable objects like SmartConnect contract objects if present
            if "c_ce" in c and isinstance(c["c_ce"], dict):
                c["c_ce"] = {k1: str(v1) for k1, v1 in c["c_ce"].items() if k1 in ["token", "symbol"]}
            if "c_pe" in c and isinstance(c["c_pe"], dict):
                c["c_pe"] = {k1: str(v1) for k1, v1 in c["c_pe"].items() if k1 in ["token", "symbol"]}
            if "c_opt" in c and isinstance(c["c_opt"], dict):
                c["c_opt"] = {k1: str(v1) for k1, v1 in c["c_opt"].items() if k1 in ["token", "symbol", "expiry"]}
            if "contract" in c and isinstance(c["contract"], dict):
                keep_keys = ["token", "symbol", "expiry", "expiry_date", "exch_seg", "lotsize"]
                c["contract"] = {k1: str(v1) for k1, v1 in c["contract"].items() if k1 in keep_keys}
            clean_pos[k] = c
    with open(ACTIVE_POSITIONS_JSON, "w", encoding="utf-8") as f:
        json.dump(clean_pos, f, indent=2, default=str)

def _normalize_hms(val: Any) -> str:
    """Extracts canonical HH:MM:SS string from timestamps or time strings."""
    if hasattr(val, "strftime"):
        return val.strftime("%H:%M:%S")
    s = str(val or "").strip()
    m = re.search(r"(\d{2}:\d{2}:\d{2})", s)
    if m:
        return m.group(1)
    m_hm = re.search(r"(\d{2}:\d{2})", s)
    if m_hm:
        return f"{m_hm.group(1)}:00"
    return s


def _parse_hms_seconds(val: Any) -> Optional[int]:
    """Converts HH:MM:SS timestamp string into seconds since midnight, or None."""
    hms = _normalize_hms(val)
    try:
        dt = datetime.datetime.strptime(hms[:8], "%H:%M:%S")
        return dt.hour * 3600 + dt.minute * 60 + dt.second
    except Exception:
        return None


def log_trade_to_journal(target_date, strategy_name: str, trade_res: Dict[str, Any], *, book="A"):
    """
    Appends a closed trade to trade_journal.csv without duplicates,
    and updates paper_trading_ledger.csv and trade_journal.md.
    """
    os.makedirs(DATA_DIR, exist_ok=True)
    df_j = pd.DataFrame()
    from src.paper_books import filename
    journal_csv = TRADE_JOURNAL_CSV if book == "A" else os.path.join(DATA_DIR, filename("trade_journal.csv",book))
    if os.path.exists(journal_csv):
        try:
            df_j = pd.read_csv(journal_csv)
        except Exception as exc:
            raise ValueError("Cannot read existing trade journal") from exc

    entry_t = _normalize_hms(trade_res.get("entry_time", ""))
    exit_t = _normalize_hms(trade_res.get("exit_time", ""))
    leg_str = str(trade_res.get("leg", trade_res.get("opt_type", "CE+PE")))
    strike_str = str(trade_res.get("strike", ""))

    # Robust Deduplication check (canonical across renumbered S1/S2 and legacy S2/S3/S4 names)
    if not df_j.empty and "date" in df_j.columns:
        s_lower = str(strategy_name).lower()
        row_strat_l = df_j["strategy"].astype(str).str.lower()
        if "banknifty 15m" in s_lower:
            strat_mask = row_strat_l.str.contains("banknifty 15m", na=False)
        elif "pullback scalper" in s_lower:
            strat_mask = row_strat_l.str.contains("pullback scalper", na=False)
        else:
            strat_mask = (df_j["strategy"] == strategy_name)
        sub = df_j[(df_j["date"].astype(str) == str(target_date)) & strat_mask]
        if not sub.empty:
            # Single-trade per day strategies (Portfolio P1-P4 + BankNIFTY 15M Breakout + legacy aliases)
            single_strats = [
                "Portfolio P1",
                "Portfolio P2",
                "Portfolio P3",
                "Portfolio P4",
                "BankNIFTY 15M",
                "Nifty 15M Directional Breakout",
                "Decoupled Asymmetric Strangle",
            ]
            if trade_res.get("order_id"):
                if "order_id" in sub and sub["order_id"].eq(trade_res["order_id"]).any():
                    return
                sub = sub.iloc[0:0]
            elif any(s in strategy_name for s in single_strats):
                # Already logged today!
                return
            # Multi-trade strategies (Strategy 2 Nifty 1M Pullback Scalper):
            # deduplicate exact match, <=2m entry clock drift, or overlapping [entry, exit] windows.
            new_e_sec = _parse_hms_seconds(entry_t)
            new_x_sec = _parse_hms_seconds(exit_t)
            for _, exist_row in sub.iterrows():
                exist_e_str = _normalize_hms(exist_row.get("entry_time", ""))
                if entry_t and exist_e_str == entry_t:
                    return
                old_e_sec = _parse_hms_seconds(exist_e_str)
                old_x_sec = _parse_hms_seconds(exist_row.get("exit_time", ""))
                if new_e_sec is not None and old_e_sec is not None:
                    if abs(new_e_sec - old_e_sec) <= 120:
                        return
                    if new_x_sec is not None and old_x_sec is not None:
                        if new_e_sec < old_x_sec and new_x_sec > old_e_sec:
                            return

    entry_d = str(trade_res.get("entry_date") or str(target_date))
    row = {
        "date": str(target_date),
        "entry_date": entry_d,
        "strategy": strategy_name,
        "quoted_net_pnl": trade_res.get("quoted_net_pnl"),
        "entry_depth": json.dumps(trade_res.get("entry_depth")),
        "exit_depth": json.dumps(trade_res.get("exit_depth")),
        "entry_alert_accepted": trade_res.get("entry_alert_accepted"),
        "exit_alert_accepted": trade_res.get("exit_alert_accepted"),
        "record_type": trade_res.get("record_type", "reconstruction"),
        "signal_time": trade_res.get("signal_time", ""),
        "leg": leg_str,
        "strike": strike_str,
        "entry_time": entry_t,
        "exit_time": exit_t,
        "entry_p": round(float(trade_res.get("entry_p", 0.0)), 2),
        "exit_p": round(float(trade_res.get("exit_p", 0.0)), 2),
        "capital_used": round(float(trade_res.get("cost", trade_res.get("capital_used", 0.0))), 2),
        "gross_pnl": round(float(trade_res.get("gross_pnl", trade_res.get("gross", 0.0))), 2),
        "charges": round(float(trade_res.get("charges", 0.0)), 2),
        "net_pnl": round(float(trade_res.get("net_pnl", trade_res.get("net", 0.0))), 2),
        "exit_reason": str(trade_res.get("exit_reason", "")),
        "data_feed": str(trade_res.get("data_feed", "Angel One Real Traded"))
    }

    if trade_res.get("order_id"):
        for field in ("order_id", "exit_order_id", "model_net_pnl", "pessimistic_net_pnl", "lot_size", "lots", "symbol"):
            row[field] = trade_res.get(field)
        for side in ("entry", "exit"):
            execution = trade_res[side + "_depth"]["execution"]
            for field in ("latency_ms", "adverse_bps", "quote_age_ms", "signal_to_submit_ms", "signal_to_fill_ms"):
                row[side + "_" + field] = execution.get(field)
    df_j = pd.concat([df_j, pd.DataFrame([row])], ignore_index=True)
    df_j.sort_values(by=["date", "entry_time"], inplace=True)
    df_j.to_csv(journal_csv + ".tmp", index=False)
    os.replace(journal_csv + ".tmp", journal_csv)

    if book == "B":
        return
    # Sync ledger
    if os.path.exists(LEDGER_CSV):
        try:
            df_ledger = pd.read_csv(LEDGER_CSV)
            if not ((df_ledger["date"].astype(str) == str(target_date)) & (df_ledger["entry_time"].astype(str) == entry_t)).any():
                last_cum = df_ledger["cum_net"].iloc[-1] if not df_ledger.empty and "cum_net" in df_ledger.columns else 0.0
                new_cum = round(last_cum + row["net_pnl"], 2)
                l_row = {
                    "entry_time": row["entry_time"], "exit_time": row["exit_time"],
                    "gross": row["gross_pnl"], "charges": row["charges"], "net": row["net_pnl"],
                    "exit_reason": row["exit_reason"], "bars": 26, "cum_net": new_cum,
                    "date": row["date"], "net_pnl": row["net_pnl"], "gross_pnl": row["gross_pnl"]
                }
                df_ledger = pd.concat([df_ledger, pd.DataFrame([l_row])], ignore_index=True)
                df_ledger.to_csv(LEDGER_CSV, index=False)
        except Exception:
            pass

    refresh_markdown_journal()


def log_futures_trade_to_journal(trade_res: Dict[str, Any]):
    """
    Appends a closed Futures F1 trade to data/futures_journal.csv without duplicates,
    preserving separate Futures capital metrics and refreshing trade_journal.md.
    """
    fut_csv = get_futures_journal_path()
    os.makedirs(os.path.dirname(fut_csv) or DATA_DIR, exist_ok=True)
    df_f = pd.DataFrame()
    if os.path.exists(fut_csv):
        try:
            df_f = pd.read_csv(fut_csv)
        except Exception as exc:
            raise ValueError("Cannot read existing futures journal") from exc

    exit_date = str(trade_res.get("exit_date") or trade_res.get("date") or _get_ist_now().date())
    entry_date = str(trade_res.get("entry_date") or exit_date)
    entry_t = _normalize_hms(trade_res.get("entry_time", ""))
    exit_t = _normalize_hms(trade_res.get("exit_time", ""))
    direction = str(trade_res.get("direction") or trade_res.get("leg") or "LONG").upper()
    symbol = str(trade_res.get("symbol") or trade_res.get("strike") or "NIFTYFUT")

    if not df_f.empty and "exit_date" in df_f.columns:
        dup = df_f[
            (df_f["entry_date"].astype(str) == entry_date)
            & (df_f["entry_time"].astype(str) == entry_t)
            & (df_f["exit_date"].astype(str) == exit_date)
            & (df_f["exit_time"].astype(str) == exit_t)
            & (df_f["direction"].astype(str).str.upper() == direction)
        ]
        if not dup.empty:
            return

    row = {
        "date": exit_date,
        "entry_date": entry_date,
        "exit_date": exit_date,
        "strategy": str(trade_res.get("strategy", config.F1_STRATEGY_NAME)),
        "direction": direction,
        "symbol": symbol,
        "entry_time": entry_t,
        "exit_time": exit_t,
        "entry_p": round(float(trade_res.get("entry_p", 0.0)), 2),
        "exit_p": round(float(trade_res.get("exit_p", 0.0)), 2),
        "sl_p": round(float(trade_res.get("sl_p", 0.0)), 2),
        "capital_used": round(float(trade_res.get("cost", trade_res.get("capital_used", config.FUTURES_MARGIN_PER_LOT))), 2),
        "lots": int(trade_res.get("lots", config.FUTURES_LOTS)),
        "lot_size": int(trade_res.get("lot_size", config.LOT_SIZE)),
        "gross_pnl": round(float(trade_res.get("gross_pnl", 0.0)), 2),
        "charges": round(float(trade_res.get("charges", 0.0)), 2),
        "net_pnl": round(float(trade_res.get("net_pnl", 0.0)), 2),
        "exit_reason": str(trade_res.get("exit_reason", "")),
        "data_feed": str(trade_res.get("data_feed", "Angel One Real Futures")),
        "quoted_net_pnl": trade_res.get("quoted_net_pnl"),
        "entry_depth": json.dumps(trade_res.get("entry_depth")),
        "exit_depth": json.dumps(trade_res.get("exit_depth")),
        "entry_alert_accepted": trade_res.get("entry_alert_accepted"),
        "exit_alert_accepted": trade_res.get("exit_alert_accepted"),
        "record_type": trade_res.get("record_type", "forward_paper"),
        "signal_time": trade_res.get("signal_time", ""),
    }

    df_f = pd.concat([df_f, pd.DataFrame([row])], ignore_index=True)
    df_f.sort_values(by=["exit_date", "exit_time"], inplace=True)
    df_f.to_csv(fut_csv + ".tmp", index=False)
    os.replace(fut_csv + ".tmp", fut_csv)
    refresh_markdown_journal()


def refresh_markdown_journal():
    """
    Regenerates data/trade_journal.md with:
    1. Live Active Open Positions (Options + Overnight Futures)
    2. Options Core Performance Summary (INR 100,000 Pool: S1, S2 Paper-Only)
    3. Futures Trend F1 Performance Summary & Ledger (INR 3,50,000 Pool)
    4. Complete Chronological Option Trade Ledger
    """
    now_str = _get_ist_now().strftime("%Y-%m-%d %H:%M:%S")

    # Load active positions
    active_pos = load_active_positions()
    active_rows = []
    for s_key, pos in active_pos.items():
        if pos:
            raw_et = pos.get("entry_time", "")
            e_date_disp = str(pos.get("entry_date", ""))
            if isinstance(raw_et, str) and "T" in raw_et:
                if not e_date_disp:
                    e_date_disp = raw_et.split("T")[0]
                e_time = raw_et.split("T")[-1].split(".")[0]
            elif hasattr(raw_et, "strftime"):
                if not e_date_disp:
                    e_date_disp = raw_et.strftime("%Y-%m-%d")
                e_time = raw_et.strftime("%H:%M:%S")
            else:
                e_time = str(raw_et)

            is_fut = (s_key == "f1") or (pos.get("instrument_type") == "FUTURES")
            strat_label = pos.get("strategy_name") or (
                config.F1_STRATEGY_NAME if is_fut else f"Strategy {s_key.upper()}"
            )
            strike = pos.get("strike") or pos.get("symbol") or ""
            side = pos.get("direction", pos.get("opt_type", "CE"))
            entry_p = pos.get("entry_p", 0.0)
            cost = pos.get("cost", 0.0)

            tgt = pos.get("tp_p", pos.get("target_p", 0.0))
            tgt_str = "Opposite SMA 10/30 Reversal" if is_fut or not tgt else f"₹{float(tgt):.2f}"
            sl = pos.get("stop_p", pos.get("sl_p", 0.0))
            sl_str = f"₹{float(sl):.2f}" if sl else "N/A"
            entry_disp = f"{e_date_disp} {e_time}".strip() if is_fut else str(e_time)

            active_rows.append({
                "strategy": strat_label,
                "side": side,
                "strike": strike,
                "entry_time": entry_disp,
                "entry_p": f"₹{float(entry_p):,.2f}" if is_fut else f"₹{float(entry_p):.2f}",
                "tgt": tgt_str,
                "sl": sl_str,
                "cost": f"₹{float(cost):,.2f}",
                "status": "🌙 OVERNIGHT ACTIVE" if is_fut else "🟢 ACTIVE / IN-PROGRESS",
            })

    # Load option ledger
    df_j = pd.DataFrame()
    if os.path.exists(TRADE_JOURNAL_CSV):
        try:
            df_j = pd.read_csv(TRADE_JOURNAL_CSV)
            if not df_j.empty and "date" in df_j.columns and "entry_time" in df_j.columns:
                df_j.sort_values(by=["date", "entry_time"], inplace=True)
        except Exception:
            df_j = pd.DataFrame()

    # Load futures ledger
    df_f = pd.DataFrame()
    fut_csv = get_futures_journal_path()
    if os.path.exists(fut_csv):
        try:
            df_f = pd.read_csv(fut_csv)
            if not df_f.empty and "exit_date" in df_f.columns and "exit_time" in df_f.columns:
                df_f.sort_values(by=["exit_date", "exit_time"], inplace=True)
        except Exception:
            df_f = pd.DataFrame()

    with open(TRADE_JOURNAL_MD, "w", encoding="utf-8") as f:
        f.write("# 📈 Live Options + Futures Trading Journal & Paper Execution Log\n\n")
        f.write(f"*Last Updated: {now_str} IST*\n\n")
        f.write("---\n\n")

        # 1. Active Positions Section
        f.write("## 🟢 Live Active Open Positions (In-Flight)\n\n")
        if active_rows:
            f.write("| Strategy | Side | Strike / Contract | Entry Time | Entry Price | Target / Exit Rule | Stop Loss | Capital / Margin | Status |\n")
            f.write("|:---|:---:|:---|:---:|:---:|:---:|:---:|:---:|:---:|\n")
            for ar in active_rows:
                f.write(f"| **{ar['strategy']}** | `{ar['side']}` | {ar['strike']} | {ar['entry_time']} | {ar['entry_p']} | {ar['tgt']} | {ar['sl']} | {ar['cost']} | `{ar['status']}` |\n")
            f.write("\n")
        else:
            f.write("> No open positions recorded.\n")
            f.write("> See the session audit for scanner coverage.\n\n")

        f.write("---\n\n")

        # 2. Options Core Performance Summary
        f.write("## 📊 Options Portfolio Summary (P1–P4 · ₹1,00,000 Pool)\n\n")
        tot = len(df_j) if not df_j.empty else 0
        wins = len(df_j[df_j["net_pnl"] > 0]) if not df_j.empty and "net_pnl" in df_j.columns else 0
        losses = len(df_j[df_j["net_pnl"] <= 0]) if not df_j.empty and "net_pnl" in df_j.columns else 0
        wr = (wins / tot * 100) if tot > 0 else 0.0
        tot_pnl = float(df_j["net_pnl"].sum()) if not df_j.empty and "net_pnl" in df_j.columns else 0.0
        current_bal = config.INITIAL_CAPITAL + tot_pnl

        f.write(f"- **Starting Options Pool**: INR {config.INITIAL_CAPITAL:,.2f}\n")
        f.write(f"- **Total Executed Option Trades**: {tot}\n")
        f.write(f"- **Win Rate**: {wr:.1f}% ({wins} Wins / {losses} Losses)\n")
        f.write(f"- **Net Realized Options PnL**: **INR {tot_pnl:+,.2f}**\n")
        f.write(f"- **Current Options Balance**: **INR {current_bal:+,.2f}** ({((current_bal-config.INITIAL_CAPITAL)/config.INITIAL_CAPITAL*100):+.1f}% Return)\n\n")

        f.write("---\n\n")

        # 3. Dedicated Futures Performance Summary & Ledger
        f.write("## ⚡ Futures F1: Nifty 15M SMA 10/30 Trend (Dedicated ₹3,50,000 Pool · Overnight ON)\n\n")
        ftot = len(df_f) if not df_f.empty else 0
        fwins = len(df_f[df_f["net_pnl"] > 0]) if not df_f.empty and "net_pnl" in df_f.columns else 0
        flosses = len(df_f[df_f["net_pnl"] <= 0]) if not df_f.empty and "net_pnl" in df_f.columns else 0
        fwr = (fwins / ftot * 100) if ftot > 0 else 0.0
        fpnl = float(df_f["net_pnl"].sum()) if not df_f.empty and "net_pnl" in df_f.columns else 0.0
        fbal = config.FUTURES_INITIAL_CAPITAL + fpnl

        f.write(f"- **Starting Futures Pool**: INR {config.FUTURES_INITIAL_CAPITAL:,.2f} (1 Lot Margin ~INR {config.FUTURES_MARGIN_PER_LOT:,.0f})\n")
        f.write(f"- **Total Closed Futures Trades**: {ftot}\n")
        f.write(f"- **Win Rate**: {fwr:.1f}% ({fwins} Wins / {flosses} Losses)\n")
        f.write(f"- **Net Realized Futures PnL**: **INR {fpnl:+,.2f}**\n")
        f.write(f"- **Current Futures Balance**: **INR {fbal:+,.2f}** ({((fbal-config.FUTURES_INITIAL_CAPITAL)/config.FUTURES_INITIAL_CAPITAL*100):+.1f}% Return)\n\n")

        if not df_f.empty:
            f.write("| Entry | Exit | Dir | Contract | Entry P | Exit P | ATR SL | Charges | Net PnL | Exit Reason |\n")
            f.write("|:---|:---|:---:|:---|---:|---:|---:|---:|---:|:---|\n")
            for _, r in df_f.iterrows():
                fn = float(r.get("net_pnl", 0.0))
                fns = f"**+₹{fn:,.2f}**" if fn > 0 else f"**-₹{abs(fn):,.2f}**"
                f.write(
                    f"| {r.get('entry_date', '')} {r.get('entry_time', '')} | {r.get('exit_date', '')} {r.get('exit_time', '')} | "
                    f"{r.get('direction', '')} | {r.get('symbol', '')} | ₹{float(r.get('entry_p', 0)):,.2f} | "
                    f"₹{float(r.get('exit_p', 0)):,.2f} | ₹{float(r.get('sl_p', 0)):,.2f} | "
                    f"₹{float(r.get('charges', 0)):.2f} | {fns} | {r.get('exit_reason', '')} |\n"
                )
            f.write("\n")
        else:
            f.write("*No closed futures trades recorded.*\n\n")

        f.write("---\n\n")

        if "record_type" in df_j:
            forward = df_j[df_j["record_type"] == "forward_paper"]
            f.write("## Forward paper results by strategy (Options)\n\n")
            if forward.empty:
                f.write("No closed forward option trades recorded under the new tracking format.\n\n")
            else:
                f.write("| Strategy | Closed trades | Net paper P&L | Trades with paired quotes | Net at sampled quotes |\n|---|---:|---:|---:|---:|\n")
                for name, trades in forward.groupby("strategy"):
                    quoted = pd.to_numeric(trades["quoted_net_pnl"], errors="coerce").dropna()
                    sampled = f"INR {quoted.sum():+,.2f}" if len(quoted) else "Unavailable"
                    f.write(f"| {name} | {len(trades)} | INR {trades['net_pnl'].sum():+,.2f} | {len(quoted)} | {sampled} |\n")
                f.write("\n")
        # 4. Complete Trade Ledger
        f.write("## 📜 Complete Historical Option Trade Ledger\n\n")
        if not df_j.empty:
            f.write("| Date | Strategy | Leg | Strike | Entry | Exit | Entry P | Exit P | Capital | Net PnL | Exit Reason | Data Feed |\n")
            f.write("|:---|:---|:---:|:---|:---:|:---:|:---:|:---:|:---:|:---:|:---|:---|\n")
            for _, r in df_j.iterrows():
                net_val = float(r["net_pnl"])
                net_str = f"**+₹{net_val:.2f}**" if net_val > 0 else f"**-₹{abs(net_val):.2f}**"
                f.write(f"| {r['date']} | {r['strategy']} | {r['leg']} | {r['strike']} | {r['entry_time']} | {r['exit_time']} | ₹{float(r['entry_p']):.2f} | ₹{float(r['exit_p']):.2f} | ₹{float(r['capital_used']):.2f} | {net_str} | {r['exit_reason']} | {r['data_feed']} |\n")
            f.write("\n")
        else:
            f.write("*No closed option trades logged yet.*\n")

def auto_catchup_missing_trading_days(api, df_all: pd.DataFrame, df_bn: pd.DataFrame, up_to_date=None) -> List[str]:
    """
    Detects any historical trading days present in candles that have not yet been audited.
    Runs evaluation chronologically for each missing day and records trades to journal.
    Returns list of dates that were caught up.
    """
    if df_all.empty:
        return []

    # Import strategy evaluation functions lazily to avoid circular imports
    from daily_result_checker import evaluate_strategy_1
    from src.strategies.nifty_1m_scalper import evaluate_strategy_2

    df_all_dt = df_all.copy()
    df_all_dt["date_only"] = pd.to_datetime(df_all_dt["timestamp"]).dt.date
    min_date = datetime.date(2026, 9, 21) # Start date of active paper trading journal
    available_dates = sorted([d for d in df_all_dt["date_only"].unique().tolist() if d >= min_date])

    if up_to_date is not None:
        available_dates = [d for d in available_dates if d <= up_to_date]

    audited_days = set(load_audited_days())
    # Also include any days already present in trade_journal.csv to prevent double-logging
    if os.path.exists(TRADE_JOURNAL_CSV):
        try:
            df_existing_j = pd.read_csv(TRADE_JOURNAL_CSV)
            if not df_existing_j.empty and "date" in df_existing_j.columns:
                for existing_d in df_existing_j["date"].dropna().astype(str).unique():
                    audited_days.add(str(existing_d).strip())
        except Exception:
            pass

    from src.utils.market_calendar import is_trading_day

    # Filter out non-trading sessions (weekends and official NSE holidays)
    trading_dates = []
    for d in available_dates:
        if not is_trading_day(d):
            mark_day_as_audited(str(d))
            continue
        trading_dates.append(d)

    missed_dates = [d for d in trading_dates if str(d) not in audited_days]

    if not missed_dates:
        print(f"[AUTO-CATCHUP] All {len(trading_dates)} historical trading days are already audited in journal. Up to date!")
        return []

    print(f"\n[AUTO-CATCHUP] [NOTICE] Found {len(missed_dates)} un-audited historical trading day(s): {[str(d) for d in missed_dates]}")
    print("[AUTO-CATCHUP] Automatically evaluating and backfilling missed days in chronological order...\n")

    caught_up = []
    for d in missed_dates:
        print(f"=== [AUTO-CATCHUP] Auditing Missed Day: {d.strftime('%A, %d-%b-%Y')} ===")
        s1_res = evaluate_strategy_1(df_bn, d, api=api) if (not df_bn.empty and config.S1_ENABLED) else {"trade_occurred": False}
        s2_res = evaluate_strategy_2(df_all, d, api=api) if config.S2_ENABLED else {"trade_occurred": False}

        day_trades_count = 0
        day_net_pnl = 0.0
        day_trades = []

        # Log any trades that occurred across the 2 active Options strategies
        eval_list = []
        if config.S1_ENABLED: eval_list.append(("Strategy 1: BankNIFTY 15M Directional Breakout", s1_res))
        if config.S2_ENABLED: eval_list.append(("Strategy 2: Nifty 1M Pullback Scalper", s2_res))

        for s_name, s_res in eval_list:
            if s_res.get("trade_occurred", False):
                trades_to_log = s_res["all_trades"] if ("all_trades" in s_res and len(s_res["all_trades"]) > 1) else [s_res]
                for sub_tr in trades_to_log:
                    log_trade_to_journal(d, s_name, sub_tr)
                    day_trades_count += 1
                    sub_net = float(sub_tr.get("net_pnl", sub_tr.get("net", 0.0)))
                    day_net_pnl += sub_net
                    day_trades.append((s_name, sub_tr))
                    print(f"  -> Recorded Trade: {s_name} | Net: INR {sub_net:+.2f} ({sub_tr.get('exit_reason', '')})")

        # In Auto-Catchup for historical missed days, do NOT spam real-time exit sirens!
        # Send at most one clean backfill notification per day.
        try:
            from src.notifications.notifier import send_telegram_alert
            if day_trades:
                send_telegram_alert(
                    f"📋 *Auto-Catchup Trade Ledger Backfill*\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"📅 *Session Date:* {d.strftime('%A, %d-%b-%Y')}\n"
                    f"🔔 *Executed Trades:* {day_trades_count}\n"
                    f"💰 *Session Net PnL:* {'+' if day_net_pnl > 0 else ''}₹{day_net_pnl:.2f}\n"
                    f"Backfilled historical session into ledger and trade journal.",
                    alert_key=f"CATCHUP_SUMMARY:{d}"
                )
        except Exception as tel_err:
            print(f"[WARN] Failed to dispatch auto-catchup Telegram alerts: {tel_err}")

        mark_day_as_audited(str(d))
        caught_up.append(str(d))
        print(f"=== [AUTO-CATCHUP] Completed Audit for {d} ===\n")

    # Refresh journal & push changes
    refresh_markdown_journal()
    git_sync_push(f"Auto-Catchup: Backfilled missed trading days: {', '.join(caught_up)}")
    return caught_up
