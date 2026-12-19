"""
Multi-Index Options + Futures Daily Result Checker & Portfolio Auditor.
Options Core (INR 100,000 Pool):
1. Strategy 1: BankNIFTY 15M Directional Breakout (Trend Aligned 100-pt OTM, SL -25%, TP +80%)
2. Strategy 2: Nifty 1M Pullback Option Scalper (Paper Only, Target +10%, SL -11.5%, 1-Loss Kill Switch)

Futures Core (Dedicated INR 3,50,000 Pool · Overnight ON):
F1. Futures F1: Nifty 15M SMA 10/30 Trend (2.0x ATR SL, RSI 50/50, Opposite-Cross Reversal)
"""

import os
import sys
import argparse
import datetime
import pandas as pd
import numpy as np
from tabulate import tabulate
from dotenv import dotenv_values
import pyotp
from src.data.smartapi_client import SmartConnect

from src.features.greeks import black_scholes_price
from src.strategies.nifty_1m_scalper import evaluate_strategy_2
from src.strategies.nifty_futures_trend import (
    resample_completed_15m_bars,
    compute_futures_15m_indicators,
    step_futures_bars,
)
from src.data.real_option_feed import (
    get_active_option_contract,
    get_active_futures_contract,
    fetch_real_option_candles,
    get_candle_feed,
    select_dynamic_affordable_strike
)
from config import config, option_charges

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ENV_PATH = os.path.join(BASE_DIR, ".env")
LEDGER_PATH = os.path.join(BASE_DIR, "data", "paper_trading_ledger.csv")
CANDLE_FILE = os.path.join(BASE_DIR, "data", "nifty_1min_real.csv")
BANKNIFTY_CANDLE_FILE = os.path.join(BASE_DIR, "data", "banknifty_1min_real.csv")
FUTURES_CANDLE_FILE = os.path.join(BASE_DIR, "data", "nifty_fut_1min_real.csv")
TRADE_JOURNAL_CSV = os.path.join(BASE_DIR, "data", "trade_journal.csv")
TRADE_JOURNAL_MD = os.path.join(BASE_DIR, "data", "trade_journal.md")

def get_smart_api() -> SmartConnect:
    env = dotenv_values(ENV_PATH) if os.path.exists(ENV_PATH) else {}
    api_key = os.getenv("ANGEL_API_KEY") or env.get("ANGEL_API_KEY")
    client_code = os.getenv("ANGEL_CLIENT_CODE") or env.get("ANGEL_CLIENT_CODE")
    password = os.getenv("ANGEL_PASSWORD") or os.getenv("ANGEL_PIN") or os.getenv("ANGEI_PASSWORD") or env.get("ANGEL_PASSWORD")
    totp_secret = os.getenv("ANGEL_TOTP_SECRET") or env.get("ANGEL_TOTP_SECRET")

    if not all([api_key, client_code, password, totp_secret]):
        return None

    import time as time_lib
    for attempt in range(3):
        try:
            api = SmartConnect(api_key=api_key, timeout=30)
            totp = pyotp.TOTP(totp_secret).now()
            session = api.generateSession(client_code, password, totp)
            if session and session.get("status"):
                return api
            elif session and "exceeding access rate" in str(session):
                time_lib.sleep(1.5)
        except Exception as e:
            if attempt < 2:
                time_lib.sleep(1.5)
            else:
                print(f"[WARN] Angel One login connection error: {e}")
    return None

def sync_and_update_candles(
    api: SmartConnect,
    local_file: str = CANDLE_FILE,
    symbol_token: str = "99926000",
    exchange: str = "NSE",
    instrument_name: str = None,
    lookback_days: int = 5,
    refresh_overlap: bool = False,
) -> pd.DataFrame:
    os.makedirs(os.path.dirname(local_file), exist_ok=True)
    df_existing = pd.DataFrame()
    last_dt = None

    if os.path.exists(local_file):
        try:
            df_existing = pd.read_csv(local_file)
            if not df_existing.empty and "timestamp" in df_existing.columns:
                df_existing["timestamp"] = pd.to_datetime(df_existing["timestamp"], errors="coerce").dt.tz_localize(None)
                df_existing.dropna(subset=["timestamp"], inplace=True)
                if not df_existing.empty:
                    last_dt = df_existing["timestamp"].max()
        except Exception as e:
            print(f"[WARN] Error reading {local_file}: {e}")

    now = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)
    now = now.replace(tzinfo=None)
    if last_dt is None:
        from_dt = now - datetime.timedelta(days=lookback_days)
    else:
        from_dt = last_dt

    from src.data.session_feed import CandleFeed
    paced = isinstance(api, CandleFeed)
    if paced and refresh_overlap:
        # Only persist closed minutes. Replace partial legacy rows, including after a restart.
        end = now.replace(second=0, microsecond=0) - datetime.timedelta(minutes=1)
        if last_dt is not None:
            df_existing = df_existing[df_existing.timestamp <= end].copy()
            from_dt = min(end,last_dt)-datetime.timedelta(minutes=2)
            if paced and not api.spot_seeded:
                # Repair partial rows from the previous session on first sync, too.
                from_dt = min(from_dt, last_dt.replace(hour=9,minute=15,second=0,microsecond=0))
        now = end

    if api and ((paced and refresh_overlap) or (now - last_dt if last_dt is not None else datetime.timedelta(days=1)) >= datetime.timedelta(minutes=1)):
        label = instrument_name or ("BankNIFTY" if symbol_token == "99926009" else "NIFTY 50")
        to_str = now.strftime("%Y-%m-%d %H:%M")

        import time as time_lib
        # Chunk ranges <= 14 days so Angel One SmartAPI returns full 1-min history on cold start
        chunks = []
        cursor = from_dt
        while cursor < now:
            chunk_end = min(now, cursor + datetime.timedelta(days=14))
            chunks.append((cursor.strftime("%Y-%m-%d %H:%M"), chunk_end.strftime("%Y-%m-%d %H:%M")))
            cursor = chunk_end

        downloaded_parts = []
        print(f"[AUTO-SYNC] Checking Angel One for new {label} candles from {from_dt.strftime('%Y-%m-%d %H:%M')} to {to_str}...")
        for idx_c, (c_from, c_to) in enumerate(chunks):
            if paced:
                res = api.spot(dict(exchange=exchange,symboltoken=str(symbol_token),
                                    interval="ONE_MINUTE",fromdate=c_from,todate=c_to))
                if res and res.get("data"):
                    downloaded_parts.append(pd.DataFrame(res["data"], columns=[
                        "timestamp","open","high","low","close","volume"]))
                continue
            res = None
            for attempt in range(2):
                try:
                    if idx_c > 0:
                        time_lib.sleep(0.5)
                    res = api.getCandleData({
                        "exchange": exchange,
                        "symboltoken": str(symbol_token),
                        "interval": "ONE_MINUTE",
                        "fromdate": c_from,
                        "todate": c_to
                    })
                    break
                except Exception as e:
                    if ("exceeding access rate" in str(e) or "Access denied" in str(e)) and attempt == 0:
                        time_lib.sleep(2.5)
                        continue
                    print(f"[WARN] Auto-sync failed: {e}")
                    break
            if res and res.get("status") and res.get("data"):
                downloaded_parts.append(
                    pd.DataFrame(res["data"], columns=["timestamp", "open", "high", "low", "close", "volume"])
                )

        if downloaded_parts:
            new_bars = pd.concat(downloaded_parts, ignore_index=True)
            new_bars["timestamp"] = pd.to_datetime(new_bars["timestamp"]).dt.tz_localize(None)
            if paced and refresh_overlap:
                new_bars = new_bars[new_bars.timestamp <= now]
                if paced:
                    api.spot_seeded = bool((new_bars.timestamp == now).any())
            print(f"[AUTO-SYNC] Downloaded {len(new_bars)} live/recent candles for {label}.")

            if not df_existing.empty:
                df_combined = pd.concat([df_existing, new_bars], ignore_index=True)
            else:
                df_combined = new_bars

            df_combined.drop_duplicates(subset=["timestamp"], keep="last" if refresh_overlap else "first", inplace=True)
            df_combined.sort_values("timestamp", inplace=True)
            df_combined.reset_index(drop=True, inplace=True)
            if paced:
                df_combined.attrs["confirmed"] = set(new_bars.timestamp)
            df_combined.to_csv(local_file, index=False)
            print(f"[AUTO-SYNC] Successfully updated {local_file}! Total dataset: {len(df_combined)} candles (Latest: {df_combined['timestamp'].max()}).")
            return df_combined
        else:
            print(f"[AUTO-SYNC] No confirmed update for {label}")

    return df_existing


def sync_futures_candles(
    api: SmartConnect = None,
    target_date: datetime.date = None,
    local_file: str = FUTURES_CANDLE_FILE,
    exclude_expiry_today: bool = False,
) -> tuple[pd.DataFrame, dict]:
    """
    Resolves active front-month NIFTY FUTIDX contract and keeps `data/nifty_fut_1min_real.csv`
    warm and free of contract-switch basis jumps.
    """
    now_ist = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)).replace(tzinfo=None)
    ref_date = target_date or now_ist.date()
    contract = get_active_futures_contract(ref_date, "NIFTY", exclude_expiry_today=exclude_expiry_today)

    from src.utils.journal_manager import load_futures_state, save_futures_state
    f_state = load_futures_state()

    if contract and str(contract["expiry_date"])[:10] == str(ref_date) and str(f_state.get("expiry_date", ""))[:10] > str(ref_date):
        contract = get_active_futures_contract(ref_date, "NIFTY", exclude_expiry_today=True)
    if contract and api:
        from tempfile import TemporaryDirectory
        prev_sym = f_state.get("active_symbol")
        changed = prev_sym != contract["symbol"]
        kwargs = dict(symbol_token=contract["token"], exchange=contract.get("exch_seg", "NFO"),
                      instrument_name=contract["symbol"], lookback_days=25, refresh_overlap=True)
        if changed:
            directory = os.path.dirname(os.path.abspath(local_file))
            os.makedirs(directory, exist_ok=True)
            with TemporaryDirectory(dir=directory) as staging:
                staged = os.path.join(staging, "candles.csv")
                df_fut = sync_and_update_candles(api, local_file=staged, **kwargs)
                if df_fut.empty:
                    return df_fut, contract
                os.replace(staged, local_file)
            f_state.update(active_symbol=contract["symbol"], active_token=str(contract["token"]),
                           expiry_date=str(contract["expiry_date"]))
            save_futures_state(f_state)
        else:
            df_fut = sync_and_update_candles(api, local_file=local_file, **kwargs)
        return df_fut, contract

    if not contract or contract["symbol"] != f_state.get("active_symbol"):
        return pd.DataFrame(), None
    df_local = pd.read_csv(local_file) if os.path.exists(local_file) else pd.DataFrame()
    if not df_local.empty and "timestamp" in df_local.columns:
        df_local["timestamp"] = pd.to_datetime(df_local["timestamp"], errors="coerce").dt.tz_localize(None)
        df_local.dropna(subset=["timestamp"], inplace=True)
    return df_local, contract

def evaluate_strategy_1(df_banknifty: pd.DataFrame, target_date: datetime.date, api: SmartConnect = None) -> dict:
    """
    Strategy 1: BankNIFTY 15M Directional Breakout (Trend Aligned 100-pt OTM; formerly Strategy 2)
    Morning 15-minute Box (09:15 - 09:30).
    Filters: Box range <= 1.20% of spot open.
    Triggers: Upper = box_high + 40.0, Lower = box_low - 40.0.
    Trend Filter: Confirms Spot > 20-EMA for CE, Spot < 20-EMA for PE.
    Strikes: 100-pt OTM.
    Exits: +80% Target, -25% SL, +50% -> +10% floor lock, 15:15 EOD.
    """
    if "ema_20" in df_banknifty.columns and "date" in df_banknifty.columns:
        data = df_banknifty
    else:
        data = df_banknifty.copy()
        data['timestamp'] = pd.to_datetime(data['timestamp']).dt.tz_localize(None)
        data = data.sort_values("timestamp").reset_index(drop=True)
        data['ema_20'] = data['close'].ewm(span=20, adjust=False).mean()
        data['date'] = data['timestamp'].dt.date

    day_bars = data[data['date'] == target_date].copy().reset_index(drop=True)
    if day_bars.empty or len(day_bars) < 15:
        return {"status": "NO_DATA", "trade_occurred": False, "reason": "No market data (holiday/weekend)"}

    box_bars = day_bars[(day_bars["timestamp"].dt.time >= datetime.time(9, 15)) & (day_bars["timestamp"].dt.time <= datetime.time(9, 30))]
    if len(box_bars) < 10:
        return {"status": "INCOMPLETE", "trade_occurred": False, "reason": "15-minute box is forming"}

    box_h = float(box_bars["high"].max())
    box_l = float(box_bars["low"].min())
    box_range = box_h - box_l
    spot_open = float(box_bars["close"].iloc[0])
    box_pct = (box_range / spot_open) * 100.0

    u_trig = round(box_h + config.S1_BUFFER_PTS, 2)
    l_trig = round(box_l - config.S1_BUFFER_PTS, 2)

    info = {
        "box_high": round(box_h, 2), "box_low": round(box_l, 2),
        "box_range_pts": round(box_range, 2), "box_pct": round(box_pct, 2),
        "upper_trigger": u_trig, "lower_trigger": l_trig
    }

    if box_pct > config.S1_MAX_BOX_PCT:
        info["status"] = "FILTERED_WIDE_BOX"
        info["trade_occurred"] = False
        info["reason"] = f"Box width {box_range:.1f} pts ({box_pct:.2f}% > {config.S1_MAX_BOX_PCT:.2f}%). Filtered out to avoid chop."
        return info

    # 20-EMA pre-calculated with full historical warm-up
    cutoff_h1, cutoff_m1 = map(int, getattr(config, "S1_ENTRY_CUTOFF", "13:00").split(":"))
    post_bars = day_bars[(day_bars["timestamp"].dt.time > datetime.time(9, 30)) & (day_bars["timestamp"].dt.time <= datetime.time(cutoff_h1, cutoff_m1))]

    trade_entry = None
    for _, row in post_bars.iterrows():
        c = float(row["close"])
        ema = float(row["ema_20"])
        ts = row["timestamp"]

        if c >= u_trig and (not config.S1_USE_EMA_TREND or c > ema):
            atm = int(round(c / 100.0) * 100)
            trade_entry = (ts, "CE", atm + config.S1_OTM_OFFSET)
            break
        elif c <= l_trig and (not config.S1_USE_EMA_TREND or c < ema):
            atm = int(round(c / 100.0) * 100)
            trade_entry = (ts, "PE", atm - config.S1_OTM_OFFSET)
            break

    if not trade_entry:
        info["status"] = "NO_BREAKOUT"
        info["trade_occurred"] = False
        info["reason"] = f"Price stayed within triggers ({l_trig} - {u_trig}) or failed 20-EMA trend alignment."
        return info

    entry_ts, opt_type, initial_strike = trade_entry
    entry_spot = float(post_bars.loc[post_bars["timestamp"] == entry_ts, "close"].iloc[0])

    if config.DYNAMIC_STRIKE_ENABLED:
        strike, df_opt, sym, feed_label, _, _ = select_dynamic_affordable_strike(
            api, target_date, entry_spot, opt_type, "BANKNIFTY", day_bars, entry_ts=entry_ts, max_budget=config.MAX_CAPITAL_PER_TRADE
        )
    else:
        strike = initial_strike
        df_opt, sym, feed_label = get_candle_feed(api, target_date, strike, opt_type, "BANKNIFTY", day_bars)

    if df_opt.empty:
        info["status"] = "NO_OPTION_DATA"
        info["trade_occurred"] = False
        info["reason"] = "Could not fetch option candle data or find affordable strike within budget."
        return info

    sub_opt = df_opt[df_opt.index >= entry_ts]
    if sub_opt.empty:
        info["status"] = "NO_OPTION_DATA"
        info["trade_occurred"] = False
        info["reason"] = "Could not fetch option candle data."
        return info

    entry_p = round(float(sub_opt.iloc[0]["close"]) * (1.0 + config.SLIPPAGE_PCT), 2)
    cost = round(entry_p * config.BANKNIFTY_LOT_SIZE, 2)
    if cost > config.MAX_CAPITAL_PER_TRADE:
        info["status"] = "BUDGET_EXCEEDED"
        info["trade_occurred"] = False
        info["reason"] = f"Option premium INR {entry_p} exceeds budget limit (Cost: INR {cost:,.2f})."
        return info

    tgt_p = entry_p * (1.0 + config.S1_TARGET_PCT)
    sl_p = entry_p * (1.0 - config.S1_SL_PCT)
    trig_pct = getattr(config, "S1_TRAIL_TRIGGER_PCT", 0.50)
    floor_pct = getattr(config, "S1_TRAIL_FLOOR_PCT", 0.10)
    trig_p = round(entry_p * (1.0 + trig_pct), 2)
    floor_p = round(entry_p * (1.0 + floor_pct), 2)
    trailed = False

    exit_p = entry_p
    exit_ts = sub_opt.index[-1]
    exit_reason = "EOD (15:15)"
    hit_exit = False

    for o_ts, o_row in sub_opt.iloc[1:].iterrows():
        # Evaluate Stop Loss before Target for strict conservative modeling (no lookahead bias)
        if float(o_row["low"]) <= sl_p:
            exit_p = round(sl_p * (1.0 - config.SLIPPAGE_PCT), 2)
            exit_ts = o_ts
            exit_reason = f"Profit Floor Hit (+{int(floor_pct*100)}%)" if trailed else f"SL Hit (-{int(config.S1_SL_PCT*100)}%)"
            hit_exit = True
            break
        elif float(o_row["high"]) >= tgt_p:
            exit_p = round(tgt_p * (1.0 - config.SLIPPAGE_PCT), 2)
            exit_ts = o_ts
            exit_reason = f"Target Hit (+{int(config.S1_TARGET_PCT*100)}%)"
            hit_exit = True
            break
        # Arm the new floor for subsequent candles.
        if not trailed and float(o_row["high"]) >= trig_p:
            trailed = True
            sl_p = max(sl_p, floor_p)

        if o_ts.time() >= datetime.time(15, 15):
            exit_p = round(float(o_row["close"]) * (1.0 - config.SLIPPAGE_PCT), 2)
            exit_ts = o_ts
            exit_reason = "EOD (15:15)"
            hit_exit = True
            break

    is_open = False
    if not hit_exit:
        if sub_opt.index[-1].time() >= datetime.time(15, 15):
            exit_p = round(float(sub_opt.iloc[-1]["close"]) * (1.0 - config.SLIPPAGE_PCT), 2)
            exit_ts = sub_opt.index[-1]
            exit_reason = "EOD (15:15)"
        else:
            is_open = True
            exit_reason = "IN PROGRESS"
            exit_p = round(float(sub_opt.iloc[-1]["close"]), 2)
            exit_ts = sub_opt.index[-1]

    gross = (exit_p - entry_p) * config.BANKNIFTY_LOT_SIZE
    charges = option_charges(entry_p * config.BANKNIFTY_LOT_SIZE, exit_p * config.BANKNIFTY_LOT_SIZE, target_date)
    net = round(gross - charges, 2)

    info.update({
        "status": "TRADE_EXECUTED",
        "trade_occurred": True,
        "strategy": "Strategy 1: BankNIFTY 15M Directional Breakout",
        "symbol": sym,
        "entry_time": entry_ts.strftime("%H:%M:%S") if hasattr(entry_ts, 'strftime') else str(entry_ts),
        "exit_time": exit_ts.strftime("%H:%M:%S") if hasattr(exit_ts, 'strftime') else str(exit_ts),
        "strike": sym if sym else strike,
        "opt_type": opt_type,
        "entry_p": entry_p,
        "exit_p": exit_p,
        "cost": cost,
        "gross_pnl": round(gross, 2),
        "charges": charges,
        "net_pnl": net,
        "exit_reason": exit_reason,
        "data_feed": feed_label
    })
    return info

def print_portfolio_dashboard(target_date: datetime.date, s1: dict, s2: dict, f1_summary: dict = None):
    print("\n" + "=" * 95)
    print(f"   OPTIONS + FUTURES PORTFOLIO DAILY RESULT CHECKER: {target_date.strftime('%A, %d-%b-%Y')}")
    print("=" * 95)

    def print_strategy_box(title, s):
        print(f"[{title}]")
        if s.get("status") == "TRADE_IN_PROGRESS" or s.get("is_open", False):
            print(f"-> STATUS: TRADE IN PROGRESS (LIVE OPEN POSITION)")
            sym_lbl = s.get("symbol") or f"{s.get('strike')} ({s.get('opt_type', s.get('leg', ''))})"
            print(f"   BUY {sym_lbl} @ INR {float(s.get('entry_p', 0)):.2f} (Capital: INR {float(s.get('cost', 0)):.2f})")
            print(f"   Entry: {s.get('entry_time')} | Target: INR {float(s.get('target_p', 0)):.2f} | Stop Loss: INR {float(s.get('sl_p', 0)):.2f}")
            print(f"   Position is currently active and managed live by cloud runner.")
            if "data_feed" in s:
                print(f"   Option Data Feed: {s.get('data_feed')}")
        elif s.get("trade_occurred", False):
            p_col = "+" if s.get("net_pnl", 0) > 0 else ""
            n_trades = s.get("num_trades_day", 1)
            t_str = f" ({n_trades} Trades Executed Today)" if n_trades > 1 else ""
            print(f"-> STATUS: TRADE EXECUTED | Net PnL: INR {p_col}{s.get('net_pnl', 0.0):.2f}{t_str}")

            all_t = s.get("all_trades") if (s.get("all_trades") and len(s.get("all_trades")) > 1) else [s]
            for idx, tr in enumerate(all_t):
                prefix = f"   Trade {idx+1}: " if len(all_t) > 1 else "   "
                tr_pnl = float(tr.get("net_pnl", tr.get("net", 0.0)))
                p_c = "+" if tr_pnl > 0 else ""
                leg_str = f"BUY {tr.get('strike', '')} ({tr.get('opt_type', tr.get('leg', ''))})"
                print(f"{prefix}{leg_str} @ INR {float(tr.get('entry_p', 0)):.2f} (Capital: INR {float(tr.get('cost', tr.get('capital_used', 0))):.2f})")
                print(f"   Entry: {tr.get('entry_time')} | Exit: {tr.get('exit_time')} @ INR {float(tr.get('exit_p', 0)):.2f} | Reason: {tr.get('exit_reason')}")
                print(f"   Gross PnL: INR {float(tr.get('gross_pnl', tr.get('gross', 0))):.2f} | Brokerage+Govt Charges: INR {float(tr.get('charges', 0)):.2f} | Net: INR {p_c}{tr_pnl:.2f}")
                if "data_feed" in tr:
                    print(f"   Option Data Feed: {tr.get('data_feed')}")
        else:
            print(f"-> STATUS: NO TRADE TODAY ({s.get('status', 'IDLE')})")
            print(f"   Reason: {s.get('reason', '')}")
        print("-" * 95)

    print_strategy_box("STRATEGY 1: BANKNIFTY 15M DIRECTIONAL BREAKOUT", s1)
    print_strategy_box("STRATEGY 2: NIFTY 1M PULLBACK OPTION SCALPER (PAPER ONLY)", s2)

    if f1_summary:
        print("[FUTURES F1: NIFTY 15M SMA 10/30 TREND (OVERNIGHT ON · ₹3.50L POOL)]")
        print(f"-> {f1_summary.get('status_line', 'Scanning 15m bars')}")
        if f1_summary.get("open_note"):
            print(f"   Open Position: {f1_summary['open_note']}")
        print("-" * 95)

    # Dynamic computation of option portfolio table directly from trade_journal.csv
    portfolio_table = []
    tot_trades_all = 0
    tot_wins_all = 0
    tot_net_all = 0.0
    tot_gross_win_all = 0.0
    tot_gross_loss_all = 0.0

    if os.path.exists(TRADE_JOURNAL_CSV):
        try:
            df_j = pd.read_csv(TRADE_JOURNAL_CSV)
        except Exception:
            df_j = pd.DataFrame()
    else:
        df_j = pd.DataFrame()

    strategies_list = [
        ("BankNIFTY 15M", "Strategy 1: BankNIFTY 15M Directional Breakout"),
        ("Pullback Scalper", "Strategy 2: Nifty 1M Pullback Scalper (Paper Only)"),
        (r"\bNifty 15M", "Archived: Nifty 15M Breakout (Removed)"),
        ("Decoupled Asymmetric Strangle", "Archived: Nifty DAS Strangle (Removed)"),
    ]

    for key_pattern, label in strategies_list:
        if not df_j.empty and "strategy" in df_j.columns:
            g = df_j[df_j["strategy"].str.contains(key_pattern, na=False, case=False)]
        else:
            g = pd.DataFrame()

        t_count = len(g)
        if t_count > 0:
            wins = len(g[g["net_pnl"] > 0])
            wr = (wins / t_count) * 100.0
            g_win = float(g[g["net_pnl"] > 0]["net_pnl"].sum())
            g_loss = float(abs(g[g["net_pnl"] <= 0]["net_pnl"].sum()))
            pf = round(g_win / g_loss, 2) if g_loss > 0 else (99.0 if g_win > 0 else 0.0)
            net_val = float(g["net_pnl"].sum())
            cum = g["net_pnl"].cumsum()
            dd = float((cum.cummax() - cum).max()) if not cum.empty else 0.0

            tot_trades_all += t_count
            tot_wins_all += wins
            tot_net_all += net_val
            tot_gross_win_all += g_win
            tot_gross_loss_all += g_loss

            p_sign = "+" if net_val >= 0 else ""
            portfolio_table.append([label, f"{t_count} Trades", f"{wr:.1f}% Win Rate", f"{pf:.2f} PF", f"Max DD: INR {dd:,.0f}", f"{p_sign}INR {net_val:,.2f}"])
        elif "Archived" not in label:
            portfolio_table.append([label, "0 Trades", "0.0% Win Rate", "0.00 PF", "Max DD: INR 0", "INR 0.00"])

    comb_wr = (tot_wins_all / tot_trades_all * 100.0) if tot_trades_all > 0 else 0.0
    comb_pf = round(tot_gross_win_all / tot_gross_loss_all, 2) if tot_gross_loss_all > 0 else 0.0
    comb_cum = df_j["net_pnl"].cumsum() if not df_j.empty and "net_pnl" in df_j.columns else pd.Series([0.0])
    comb_dd = float((comb_cum.cummax() - comb_cum).max()) if not comb_cum.empty else 0.0
    comb_sign = "+" if tot_net_all >= 0 else ""

    portfolio_table.append([
        "COMBINED OPTIONS PORTFOLIO",
        f"{tot_trades_all} Trades",
        f"{comb_wr:.1f}% Win Rate",
        f"{comb_pf:.2f} PF",
        f"Max DD: INR {comb_dd:,.0f}",
        f"{comb_sign}INR {tot_net_all:,.2f}"
    ])

    print("\n" + " " * 20 + "--- CUMULATIVE OPTIONS PORTFOLIO SUMMARY ---")
    print(tabulate(portfolio_table, headers=["Strategy", "Trades", "Win Rate", "Profit Factor", "Risk (Max DD)", "Net Return"], tablefmt="grid"))
    curr_bal = config.INITIAL_CAPITAL + tot_net_all
    ret_pct = (tot_net_all / config.INITIAL_CAPITAL) * 100.0
    r_sign = "+" if ret_pct >= 0 else ""
    print(f"\nOptions Pool: INR {config.INITIAL_CAPITAL:,.2f}  -->  Current Balance: INR {curr_bal:,.2f} ({r_sign}{ret_pct:.1f}% Growth)")

    from src.utils.journal_manager import get_futures_journal_path
    fut_csv = get_futures_journal_path()
    df_f = pd.read_csv(fut_csv) if os.path.exists(fut_csv) else pd.DataFrame()
    ft_cnt = len(df_f)
    f_net = float(df_f["net_pnl"].sum()) if not df_f.empty and "net_pnl" in df_f.columns else 0.0
    f_bal = config.FUTURES_INITIAL_CAPITAL + f_net
    print(f"Futures Pool: INR {config.FUTURES_INITIAL_CAPITAL:,.2f}  -->  Current Balance: INR {f_bal:,.2f} ({ft_cnt} Closed Trades, Net: INR {f_net:+,.2f})")
    print("=" * 95 + "\n")

def log_trade_to_journal(target_date, strategy_name: str, trade_res: dict):
    from src.utils.journal_manager import log_trade_to_journal as _log_trade
    _log_trade(target_date, strategy_name, trade_res)

def run():
    parser = argparse.ArgumentParser(description="Options (S1-S2) & Futures (F1) Daily Result Checker")
    parser.add_argument("--date", type=str, default=None, help="Date to check (YYYY-MM-DD).")
    parser.add_argument("--telegram", action="store_true", default=True, help="Sync and push complete daily result summary to Telegram (default: True).")
    parser.add_argument("--no-telegram", action="store_true", help="Disable Telegram push.")
    parser.add_argument("--force-catchup", action="store_true", help="Allow offline auto-catchup even if remote cloud/main sync failed.")
    args = parser.parse_args()

    from src.utils.journal_manager import (
        auto_catchup_missing_trading_days,
        mark_day_as_audited,
        refresh_markdown_journal
    )
    from src.utils.git_sync import git_sync_push, git_sync_pull

    # 1. First ensure local state is synchronized with remote live trader commits
    synced = git_sync_pull()

    api = get_smart_api()
    df_fut = pd.DataFrame()
    fut_contract = None
    if api:
        print("[CONNECTED] Angel One SmartAPI connected successfully.")
        import time as time_lib
        df_all = sync_and_update_candles(api, CANDLE_FILE, "99926000")
        time_lib.sleep(1.5)  # Enforce 1.5s pause to prevent Angel One rate limit between instruments
        df_bn = sync_and_update_candles(api, BANKNIFTY_CANDLE_FILE, "99926009")
        time_lib.sleep(1.5)
        df_fut, fut_contract = sync_futures_candles(api)
    else:
        print("[OFFLINE] Running with local candle dataset.")
        df_all = pd.read_csv(CANDLE_FILE) if os.path.exists(CANDLE_FILE) else pd.DataFrame()
        df_bn = pd.read_csv(BANKNIFTY_CANDLE_FILE) if os.path.exists(BANKNIFTY_CANDLE_FILE) else pd.DataFrame()
        df_fut, fut_contract = sync_futures_candles(None)

    if df_all.empty:
        print("[ERROR] No Nifty data available.")
        return

    df_all["timestamp"] = pd.to_datetime(df_all["timestamp"]).dt.tz_localize(None)
    if not df_bn.empty:
        df_bn["timestamp"] = pd.to_datetime(df_bn["timestamp"]).dt.tz_localize(None)

    if args.date:
        target_date = datetime.datetime.strptime(args.date, "%Y-%m-%d").date()
    else:
        target_date = df_all["timestamp"].dt.date.max()
        prior_date = target_date - datetime.timedelta(days=1)
        if synced or args.force_catchup or os.getenv("GITHUB_ACTIONS"):
            auto_catchup_missing_trading_days(api, df_all, df_bn, up_to_date=prior_date)
        else:
            print("[WARN] Remote cloud/main sync failed. Skipping offline auto-catchup to protect live cloud journal.")

    from src.utils.market_calendar import is_trading_day, get_nse_holiday_name
    if not is_trading_day(target_date):
        h_name = get_nse_holiday_name(target_date) or "Weekend"
        print(f"\n[NSE HOLIDAY / NON-TRADING] {target_date.strftime('%A, %d-%b-%Y')} is not an active NSE market session ({h_name}). No trades evaluated.")
        mark_day_as_audited(str(target_date))
        return

    # Check if live trades were already recorded today in trade_journal.csv
    today_live_trades = []
    if os.path.exists(TRADE_JOURNAL_CSV):
        try:
            df_j = pd.read_csv(TRADE_JOURNAL_CSV)
            if not df_j.empty and "date" in df_j.columns:
                today_live_trades = df_j[df_j["date"].astype(str) == str(target_date)].to_dict("records")
        except Exception:
            today_live_trades = []

    def get_strategy_evaluation(strat_key, strat_full_name, eval_func, df_candles):
        # 1. Check if this strategy has an ACTIVE live open position in active_positions.json for target_date
        from src.utils.journal_manager import load_active_positions
        active_pos = load_active_positions()
        short_k = strat_key.lower().replace("strategy ", "s").strip()
        if short_k in active_pos and active_pos[short_k]:
            pos = active_pos[short_k]
            pos_date = str(pos.get("entry_time", ""))[:10]
            if pos_date == str(target_date):
                e_t = str(pos.get("entry_time", ""))
                if "T" in e_t:
                    e_t = e_t.split("T")[-1].split(".")[0]
                tgt_val = pos.get("target_p", 0.0)
                sl_val = pos.get("stop_p", pos.get("sl_p", 0.0))
                return {
                    "trade_occurred": True,
                    "status": "TRADE_IN_PROGRESS",
                    "is_open": True,
                    "strategy": strat_full_name,
                    "num_trades_day": 1,
                    "entry_time": e_t,
                    "exit_time": "OPEN (In-Flight)",
                    "strike": pos.get("strike", ""),
                    "opt_type": pos.get("opt_type", "CE"),
                    "symbol": pos.get("symbol", f"{pos.get('strike')}{pos.get('opt_type')}"),
                    "entry_p": pos.get("entry_p", 0.0),
                    "exit_p": pos.get("entry_p", 0.0),
                    "target_p": tgt_val,
                    "sl_p": sl_val,
                    "cost": pos.get("cost", 0.0),
                    "gross_pnl": 0.0,
                    "charges": 0.0,
                    "net_pnl": 0.0,
                    "exit_reason": "IN PROGRESS (Live Market)",
                    "data_feed": pos.get("data_feed", "Angel One Real Traded LTP"),
                    "reason": f"Active position open in live market | Target: {tgt_val} | SL: {sl_val}"
                }

        # 2. Check if actual live trades occurred today for this strategy
        strat_trades = [
            t for t in today_live_trades
            if (
                strat_full_name.lower() in str(t.get("strategy", "")).lower()
                or ("banknifty 15m" in strat_full_name.lower() and "banknifty 15m" in str(t.get("strategy", "")).lower())
                or ("pullback" in strat_full_name.lower() and "pullback scalper" in str(t.get("strategy", "")).lower())
            )
        ]
        if strat_trades:
            net_tot = round(sum(float(t.get("net_pnl", 0.0)) for t in strat_trades), 2)
            gross_tot = round(sum(float(t.get("gross_pnl", 0.0)) for t in strat_trades), 2)
            charges_tot = round(sum(float(t.get("charges", 0.0)) for t in strat_trades), 2)
            cost_tot = round(sum(float(t.get("capital_used", 0.0)) for t in strat_trades), 2)
            reasons = " | ".join(str(t.get("exit_reason", "")) for t in strat_trades)
            return {
                "trade_occurred": True,
                "status": "TRADE_EXECUTED",
                "strategy": strat_full_name,
                "num_trades_day": len(strat_trades),
                "entry_time": strat_trades[0].get("entry_time"),
                "exit_time": strat_trades[-1].get("exit_time"),
                "strike": strat_trades[0].get("strike"),
                "opt_type": strat_trades[0].get("leg", "CE+PE"),
                "entry_p": strat_trades[0].get("entry_p"),
                "exit_p": strat_trades[-1].get("exit_p"),
                "cost": cost_tot,
                "gross_pnl": gross_tot,
                "charges": charges_tot,
                "net_pnl": net_tot,
                "exit_reason": reasons,
                "data_feed": strat_trades[0].get("data_feed", "Angel One Real Traded"),
                "all_trades": strat_trades
            }
        # Fallback to simulation to provide explanation why no trade occurred
        if df_candles.empty:
            return {"status": "NO_DATA", "trade_occurred": False, "reason": "No market data available"}
        return eval_func(df_candles, target_date, api=api)

    s1_res = get_strategy_evaluation("Strategy 1", "Strategy 1: BankNIFTY 15M Directional Breakout", evaluate_strategy_1, df_bn) if config.S1_ENABLED else {"status": "DISABLED", "trade_occurred": False, "reason": "Strategy disabled"}
    s2_res = get_strategy_evaluation("Strategy 2", "Strategy 2: Nifty 1M Pullback Scalper", evaluate_strategy_2, df_all) if config.S2_ENABLED else {"status": "DISABLED", "trade_occurred": False, "reason": "Strategy disabled"}

    # Record any unrecorded simulation trades for option strategies that haven't traded yet today
    active_evals = []
    if config.S1_ENABLED: active_evals.append(("Strategy 1: BankNIFTY 15M Directional Breakout", s1_res))
    if config.S2_ENABLED: active_evals.append(("Strategy 2: Nifty 1M Pullback Scalper", s2_res))

    for s_name, s_res in active_evals:
        # Never reconcile or log in-progress / open live positions
        if s_res.get("is_open", False) or s_res.get("status") == "TRADE_IN_PROGRESS":
            continue
        match_key = "pullback scalper" if "Pullback" in s_name else ("banknifty 15m" if "BankNIFTY" in s_name else s_name.lower())
        has_strat_trade = any(match_key in str(t.get("strategy", "")).lower() for t in today_live_trades)
        if not has_strat_trade and s_res.get("trade_occurred", False):
            trades_to_log = s_res["all_trades"] if ("all_trades" in s_res and len(s_res["all_trades"]) > 1) else [s_res]
            for sub_tr in trades_to_log:
                sub_tr = dict(sub_tr)
                if args.telegram and not args.no_telegram:
                    # Send immediate Telegram notification for reconciled trades only when Telegram is enabled
                    sym_lbl = str(sub_tr.get("symbol") or sub_tr.get("strike", ""))
                    try:
                        from src.notifications.notifier import send_trade_exit_alert
                        sub_tr["exit_alert_accepted"] = send_trade_exit_alert(
                            strategy=s_name,
                            exit_reason=f"Historical reconstruction - {sub_tr.get('exit_reason', 'audit')}",
                            gross_pnl=float(sub_tr.get("gross_pnl", 0.0)),
                            charges=float(sub_tr.get("charges", 0.0)),
                            net_pnl=float(sub_tr.get("net_pnl", 0.0)),
                            details=f"{sym_lbl} | Entry: Rs {float(sub_tr.get('entry_p', 0)):.2f} ({sub_tr.get('entry_time', '')}) -> Exit: Rs {float(sub_tr.get('exit_p', 0)):.2f} ({sub_tr.get('exit_time', '')})",
                            time_str=str(sub_tr.get("exit_time", "")),
                            date_str=str(target_date),
                            entry_time=str(sub_tr.get("entry_time", "")),
                            strike=sym_lbl
                        )
                    except Exception as e:
                        print(f"[WARN] Failed to send reconciled trade alert: {e}")
                log_trade_to_journal(target_date, s_name, sub_tr)

    from src.utils.journal_manager import (
        load_active_positions,
        save_active_positions,
        load_futures_state,
        save_futures_state,
        log_futures_trade_to_journal,
        get_futures_journal_path,
    )
    now_ist_pre = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)).replace(tzinfo=None)
    if not args.date and config.F1_ENABLED and not df_fut.empty and now_ist_pre.time() >= datetime.time(15, 15):
        all_pos = load_active_positions()
        f_state = load_futures_state()
        f_cur = all_pos.get("f1")
        l1m = datetime.datetime.fromisoformat(f_state["last_1m_bar"]) if f_state.get("last_1m_bar") else None
        l15m = datetime.datetime.fromisoformat(f_state["last_15m_bar"]) if f_state.get("last_15m_bar") else None
        new_f, opened_f, closed_f, nl1m, nl15m = step_futures_bars(
            df_fut_1m=df_fut,
            active_pos=f_cur,
            last_1m_ts=l1m,
            last_15m_ts=l15m,
            now_dt=now_ist_pre,
            contract=fut_contract,
        )
        for cf in closed_f:
            cf["record_type"] = "forward_paper"
            log_futures_trade_to_journal(cf)
            if args.telegram and not args.no_telegram:
                try:
                    from src.notifications.notifier import send_futures_exit_alert
                    send_futures_exit_alert(
                        strategy=config.F1_STRATEGY_NAME,
                        symbol=str(cf.get("symbol", "")),
                        direction=str(cf.get("direction", "LONG")),
                        entry_p=float(cf.get("entry_p", 0.0)),
                        exit_p=float(cf.get("exit_p", 0.0)),
                        exit_reason=str(cf.get("exit_reason", "")),
                        gross_pnl=float(cf.get("gross_pnl", 0.0)),
                        charges=float(cf.get("charges", 0.0)),
                        net_pnl=float(cf.get("net_pnl", 0.0)),
                        entry_date=str(cf.get("entry_date", "")),
                        entry_time=str(cf.get("entry_time", "")),
                        exit_date=str(cf.get("exit_date", "")),
                        time_str=str(cf.get("exit_time", "")),
                    )
                except Exception as e:
                    print(f"[WARN] Failed to send post-market F1 exit alert: {e}")
        if opened_f and new_f is not None and args.telegram and not args.no_telegram:
            e_dt = new_f["entry_time"]
            try:
                from src.notifications.notifier import send_futures_entry_alert
                send_futures_entry_alert(
                    strategy=config.F1_STRATEGY_NAME,
                    symbol=str(new_f.get("symbol", "")),
                    direction=str(new_f.get("direction", "LONG")),
                    entry_p=float(new_f.get("entry_p", 0.0)),
                    sl_p=float(new_f.get("sl_p", 0.0)),
                    rsi_val=float(new_f.get("rsi_entry", 50.0)),
                    atr_val=float(new_f.get("atr_entry", 0.0)),
                    lots=int(new_f.get("lots", config.FUTURES_LOTS)),
                    qty=int(new_f.get("lot_size", config.LOT_SIZE)),
                    margin_cost=float(new_f.get("cost", config.FUTURES_MARGIN_PER_LOT)),
                    pool_capital=config.FUTURES_INITIAL_CAPITAL,
                    time_str=e_dt.strftime("%H:%M:%S") if hasattr(e_dt, "strftime") else str(e_dt),
                    date_str=e_dt.strftime("%Y-%m-%d") if hasattr(e_dt, "strftime") else str(target_date),
                )
            except Exception as e:
                print(f"[WARN] Failed to send post-market F1 entry alert: {e}")
        if new_f != f_cur:
            all_pos["f1"] = new_f
            save_active_positions(all_pos)
        if nl1m or nl15m:
            if nl1m: f_state["last_1m_bar"] = nl1m.isoformat()
            if nl15m: f_state["last_15m_bar"] = nl15m.isoformat()
            save_futures_state(f_state)

    f_active = load_active_positions().get("f1")
    fut_csv = get_futures_journal_path()
    df_f_today = pd.DataFrame()
    if os.path.exists(fut_csv):
        try:
            df_f_all = pd.read_csv(fut_csv)
            df_f_today = df_f_all[df_f_all["date"].astype(str) == str(target_date)] if not df_f_all.empty else pd.DataFrame()
        except Exception:
            df_f_all = pd.DataFrame()
    else:
        df_f_all = pd.DataFrame()

    open_note = ""
    if f_active:
        open_note = f"{f_active.get('direction', f_active.get('opt_type'))} {f_active.get('symbol')} @ ₹{float(f_active.get('entry_p', 0)):,.2f} (SL ₹{float(f_active.get('sl_p', 0)):,.2f})"
    f1_summary = {
        "status_line": f"Closed Today: {len(df_f_today)} | Day Net: INR {(float(df_f_today['net_pnl'].sum()) if not df_f_today.empty else 0.0):+,.2f}",
        "open_note": open_note,
    }

    print_portfolio_dashboard(target_date, s1_res, s2_res, f1_summary=f1_summary)

    # Mark day as audited ONLY if market session is finished (past date OR today >= 15:15 IST)
    now_ist = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)).replace(tzinfo=None)
    is_today = (target_date == now_ist.date())
    is_market_closed = (now_ist.time() >= datetime.time(15, 15))

    if not is_today or is_market_closed:
        mark_day_as_audited(str(target_date))
    else:
        print(f"[INTRADAY] Market session for {target_date} is still active. Daily audit will finalize post-15:15 EOD.")
    refresh_markdown_journal()

    # Automatically push journal update to GitHub
    git_sync_push(f"Daily Result Audit: {target_date.strftime('%d-%b-%Y')}")

    should_push_telegram = args.telegram and not args.no_telegram
    if should_push_telegram:
        tot_pnl = 0.0
        daily_trades_count = 0
        daily_net_pnl = 0.0

        if os.path.exists(TRADE_JOURNAL_CSV):
            try:
                df_j = pd.read_csv(TRADE_JOURNAL_CSV)
                if not df_j.empty and "net_pnl" in df_j.columns:
                    tot_pnl = round(float(df_j["net_pnl"].sum()), 2)
                    today_rows = df_j[df_j["date"].astype(str) == str(target_date)]
                    daily_trades_count = len(today_rows)
                    daily_net_pnl = round(float(today_rows["net_pnl"].sum()), 2)
            except Exception:
                pass

        f_tot_pnl = round(float(df_f_all["net_pnl"].sum()), 2) if not df_f_all.empty and "net_pnl" in df_f_all.columns else 0.0
        f_day_cnt = len(df_f_today)
        f_day_pnl = round(float(df_f_today["net_pnl"].sum()), 2) if not df_f_today.empty and "net_pnl" in df_f_today.columns else 0.0
        f_bal = round(config.FUTURES_INITIAL_CAPITAL + f_tot_pnl, 2)

        try:
            from src.notifications.notifier import (
                send_daily_summary_alert,
                is_alert_already_sent,
            )
            summary_key = f"SUMMARY:{target_date}"
            if not is_alert_already_sent(summary_key):
                print(f"[TELEGRAM] Pushing daily portfolio summary to Telegram for {target_date.strftime('%d-%b-%Y')}...")
                send_daily_summary_alert(
                    date_str=target_date.strftime("%d-%b-%Y"),
                    trades_count=daily_trades_count,
                    daily_pnl=round(daily_net_pnl, 2),
                    total_pnl=tot_pnl,
                    current_balance=round(config.INITIAL_CAPITAL + tot_pnl, 2),
                    futures_trades_count=f_day_cnt,
                    futures_daily_pnl=f_day_pnl,
                    futures_total_pnl=f_tot_pnl,
                    futures_balance=f_bal,
                    futures_open_note=open_note,
                )

            else:
                print(f"[TELEGRAM] Daily summary for {target_date} was already sent today. Skipping duplicate.")
        except Exception as e:
            print(f"[WARN] Failed to push Telegram sync: {e}")

if __name__ == "__main__":
    run()
