"""
Shared causal technical engine, zero-lookahead resampling, liquidity gates,
and real-option bar-by-bar execution/trailing/expiry logic for Portfolio P1-P4.
Zero Black-Scholes or synthetic option pricing fallbacks anywhere.
"""
from __future__ import annotations

import datetime as dt
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from config import config, option_charges
from src.data.real_option_feed import is_liquid_real_bar


def prepare_regular_spot(spot_df: pd.DataFrame) -> pd.DataFrame:
    """Normalizes timestamps and keeps strictly regular NSE sessions (09:15..15:29)."""
    if spot_df is None or spot_df.empty:
        return pd.DataFrame()
    df = spot_df.copy()
    if "timestamp" not in df.columns:
        df = df.reset_index().rename(columns={df.index.name or "index": "timestamp"})
    df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.tz_localize(None)
    df = df.sort_values("timestamp").drop_duplicates(subset=["timestamp"]).reset_index(drop=True)
    df["day"] = df["timestamp"].dt.strftime("%Y-%m-%d")
    mins_from_open = df["timestamp"].dt.hour * 60 + df["timestamp"].dt.minute - 555
    df["m"] = mins_from_open.astype(int)
    df = df[(df["m"] >= 0) & (df["m"] < 375)].reset_index(drop=True)
    return df


def causal_resample_bars(spot_df: pd.DataFrame, tf_mins: int) -> pd.DataFrame:
    """
    Vectorized causal resampler for sorted regular 1m spot candles into completed tf_mins bars.
    Bar k covers minute offsets [k*tf, (k+1)*tf - 1] and executes at exec_m = (k+1)*tf.
    Incomplete bins are never emitted so indicators never see uncompleted bars.
    """
    reg = prepare_regular_spot(spot_df)
    if reg.empty or tf_mins <= 0:
        return pd.DataFrame()

    reg["bin_id"] = reg["m"].astype(int) // tf_mins
    grp = reg.groupby(["day", "bin_id"], sort=True, as_index=False)
    agg = grp.agg(
        cnt=("close", "count"),
        sig_ts=("timestamp", "last"),
        bar_m=("m", "first"),
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
    )
    agg = agg[agg["cnt"] == tf_mins].drop(columns=["cnt"]).reset_index(drop=True)
    if agg.empty:
        return agg

    agg["sig_m"] = (agg["bin_id"].astype(int) + 1) * tf_mins - 1
    agg["exec_m"] = (agg["bin_id"].astype(int) + 1) * tf_mins
    agg["exec_ts"] = pd.to_datetime(agg["day"]) + pd.to_timedelta(9 * 60 + 15 + agg["exec_m"], unit="m")
    return agg[["sig_ts", "bar_m", "open", "high", "low", "close", "day", "sig_m", "exec_m", "exec_ts"]]


def wilder_rma(arr: np.ndarray, length: int) -> np.ndarray:
    """Exact Wilder RMA matching research_engine.py."""
    n = len(arr)
    out = np.full(n, np.nan, dtype=np.float64)
    if n < length or length <= 0:
        return out
    alpha = 1.0 / length
    first_valid = 0
    while first_valid < n and np.isnan(arr[first_valid]):
        first_valid += 1
    if first_valid + length > n:
        return out
    init_val = float(np.mean(arr[first_valid:first_valid + length]))
    idx0 = first_valid + length - 1
    out[idx0] = init_val
    prev = init_val
    for i in range(idx0 + 1, n):
        v = arr[i]
        if np.isnan(v):
            out[i] = prev
        else:
            prev = alpha * v + (1.0 - alpha) * prev
            out[i] = prev
    return out


def compute_supertrend_arr(h: np.ndarray, l: np.ndarray, c: np.ndarray, atr: np.ndarray, mult: float = 2.0) -> np.ndarray:
    """Pure causal SuperTrend direction (+1/-1) array matching research backtest."""
    n = len(c)
    direction = np.ones(n, dtype=np.int8)
    hl2 = 0.5 * (h + l)
    atr_clean = np.nan_to_num(atr, nan=0.0)
    upper = hl2 + mult * atr_clean
    lower = hl2 - mult * atr_clean
    curr_u = upper.copy()
    curr_l = lower.copy()
    for i in range(1, n):
        if np.isnan(atr[i]):
            direction[i] = direction[i - 1]
            continue
        curr_l[i] = lower[i] if (lower[i] > curr_l[i - 1] or c[i - 1] < curr_l[i - 1]) else curr_l[i - 1]
        curr_u[i] = upper[i] if (upper[i] < curr_u[i - 1] or c[i - 1] > curr_u[i - 1]) else curr_u[i - 1]
        if c[i] > curr_u[i]:
            direction[i] = 1
        elif c[i] < curr_l[i]:
            direction[i] = -1
        else:
            direction[i] = direction[i - 1]
    return direction


def enrich_resampled_indicators(spot_1m: pd.DataFrame, tf_mins: int) -> pd.DataFrame:
    """Computes causal resampled OHLCV + Spot VWAP + ATR14 + SuperTrend(2.0) + EMA(9,20,50) + RSI14."""
    reg = prepare_regular_spot(spot_1m)
    bars = causal_resample_bars(reg, tf_mins)
    if bars.empty:
        return bars

    reg["hlc3"] = (reg["high"] + reg["low"] + reg["close"]) / 3.0
    reg["spot_vwap"] = reg.groupby("day")["hlc3"].expanding().mean().reset_index(level=0, drop=True)
    vwap_df = reg[["day", "m", "spot_vwap"]].rename(columns={"m": "sig_m"})

    out = bars.merge(vwap_df, on=["day", "sig_m"], how="left")
    c = out["close"].to_numpy(dtype=np.float64)
    h = out["high"].to_numpy(dtype=np.float64)
    l = out["low"].to_numpy(dtype=np.float64)
    s_c = pd.Series(c)

    out["ema_9"] = s_c.ewm(span=9, adjust=False).mean().to_numpy()
    out["ema_20"] = s_c.ewm(span=20, adjust=False).mean().to_numpy()
    out["ema_50"] = s_c.ewm(span=50, adjust=False).mean().to_numpy()

    prev_c = np.empty(len(c), dtype=np.float64)
    prev_c[0] = c[0]
    prev_c[1:] = c[:-1]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    out["atr_14"] = wilder_rma(tr, 14)
    out["st_20"] = compute_supertrend_arr(h, l, c, out["atr_14"].to_numpy(), 2.0)

    diff = np.diff(c, prepend=c[0])
    gain = np.where(diff > 0, diff, 0.0)
    loss = np.where(diff < 0, -diff, 0.0)
    gain[0] = np.nan
    loss[0] = np.nan
    avg_g = wilder_rma(gain, 14)
    avg_l = wilder_rma(loss, 14)
    rs = avg_g / np.maximum(1e-12, avg_l)
    out["rsi_14"] = np.where(np.isnan(avg_g), np.nan, 100.0 - 100.0 / (1.0 + rs))

    grp = out.groupby("day", sort=False)
    out["prev_close"] = grp["close"].shift(1)
    out["prev_ema9"] = grp["ema_9"].shift(1)
    day_hi = grp["high"].cummax()
    day_lo = grp["low"].cummin()
    out["day_rng_pct"] = (day_hi - day_lo) / np.maximum(1.0, out["close"])
    return out


def compute_prior_daily_ema20(spot_1m: pd.DataFrame, target_date_str: str) -> Optional[float]:
    """Returns prior-session EOD EMA(20) strictly using sessions before target_date_str."""
    reg = prepare_regular_spot(spot_1m)
    if reg.empty:
        return None
    daily = reg[reg["day"] < target_date_str].groupby("day", sort=True)["close"].last()
    if daily.empty:
        return None
    return float(daily.ewm(span=20, adjust=False).mean().iloc[-1])


def normalize_option_df(df_opt: pd.DataFrame) -> pd.DataFrame:
    if df_opt is None or df_opt.empty:
        return pd.DataFrame()
    df = df_opt.copy()
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.tz_localize(None)
        df = df.set_index("timestamp", drop=False)
    else:
        df.index = pd.to_datetime(df.index).tz_localize(None)
        df["timestamp"] = df.index
    return df.sort_index()


def resolve_execution_open(
    df_opt: pd.DataFrame,
    exec_ts: pd.Timestamp,
    allow_zero_oi: bool = True,
) -> Optional[Tuple[pd.Timestamp, float]]:
    """
    Finds the exact real liquid bar open at exec_ts (strict bar t+1 open rule matching research_engine).
    """
    df = normalize_option_df(df_opt)
    if df.empty or exec_ts not in df.index:
        return None
    row = df.loc[exec_ts]
    if isinstance(row, pd.DataFrame):
        row = row.iloc[-1]
    if not is_liquid_real_bar(row, allow_zero_oi=allow_zero_oi):
        return None
    op = float(row["open"])
    if op < float(config.DYNAMIC_MIN_PREMIUM):
        return None
    return pd.Timestamp(exec_ts), round(op * (1.0 + config.SLIPPAGE_PCT), 2)


def step_option_position_on_bars(
    pos: dict,
    df_opt: pd.DataFrame,
    today_date: dt.date,
    force_eod: bool = False,
    slippage_pct: Optional[float] = None,
) -> Optional[dict]:
    """
    Advances an open option position bar-by-bar using ONLY real OHLCV candles:
      1. On entry bar (ts == entry_ts), checks conservative SL ONLY (never TP/trail/time).
      2. On bars strictly > entry_ts, checks SL strictly BEFORE TP and BEFORE trailing updates.
      3. Trailing updates arm after bar k closes and take effect starting from bar k+1.
      4. Intraday time-stop / 15:15 EOD or overnight final-hold / expiry-day 15:15 exit.
    Returns closed trade dict if exited, otherwise updates pos in-place and returns None.
    """
    df = normalize_option_df(df_opt)
    if df.empty:
        return None

    slip = config.SLIPPAGE_PCT if slippage_pct is None else float(slippage_pct)
    lot = int(pos.get("lot_size", config.LOT_SIZE))
    entry_ts = pd.Timestamp(pos["entry_time"]).tz_localize(None)
    entry_p = float(pos["entry_p"])
    cost = float(pos.get("cost", entry_p * lot))

    sl_p = float(pos["sl_p"])
    tp_p = float(pos["tp_p"])
    trail_trig = pos.get("trail_trigger_pct")
    trail_floor = pos.get("trail_floor_pct")
    trail_giveback = pos.get("trail_giveback_pct")
    trig_p = entry_p * (1.0 + float(trail_trig)) if trail_trig is not None else None
    flr_p = round(entry_p * (1.0 + float(trail_floor)), 2) if trail_floor is not None else None
    trail_armed = bool(pos.get("trail_armed", False))
    peak_p = float(pos.get("peak_p", entry_p))

    last_ts = pd.Timestamp(pos["last_checked_ts"]).tz_localize(None) if pos.get("last_checked_ts") else entry_ts
    if not pos.get("entry_bar_evaluated", False):
        bars = df[df.index >= entry_ts]
    else:
        bars = df[df.index > last_ts]

    max_hold_mins = pos.get("max_hold_mins")
    max_hold_days = int(pos.get("max_hold_days", 0))
    hold_days_elapsed = int(pos.get("hold_days_elapsed", 0))
    exp_date_str = str(pos.get("expiry_date", ""))
    today_str = today_date.strftime("%Y-%m-%d")

    exit_ts = None
    exit_raw_p = None
    exit_reason = None

    for ts_idx, row in bars.iterrows():
        cur_day_str = ts_idx.strftime("%Y-%m-%d")
        if cur_day_str > today_str:
            break
        last_session_day = pos.get("last_session_day", entry_ts.strftime("%Y-%m-%d"))
        if cur_day_str > last_session_day:
            hold_days_elapsed += 1
            pos["hold_days_elapsed"] = hold_days_elapsed
        pos["last_session_day"] = cur_day_str

        if not is_liquid_real_bar(row, min_volume=lot if pos.get("entry_order") else None):
            continue
        is_entry_bar = (ts_idx == entry_ts) and (not pos.get("entry_bar_evaluated", False))
        pos["entry_bar_evaluated"] = True
        pos["last_checked_ts"] = ts_idx.strftime("%Y-%m-%d %H:%M:%S")
        hi = float(row["high"])
        lo = float(row["low"])
        cl = float(row["close"])

        # Match research_engine: check conservative SL on entry bar itself, never TP/trail/time on entry minute
        if is_entry_bar:
            if sl_p > 0 and lo <= sl_p:
                exit_ts = ts_idx
                exit_raw_p = min(sl_p, float(row["open"])) if float(row["open"]) < sl_p else sl_p
                exit_reason = "SL Hit (Entry Bar)"
                break
            continue

        eff_sl = sl_p
        if trail_armed and flr_p is not None:
            eff_sl = max(eff_sl, flr_p)
        if trail_armed and trail_giveback is not None:
            eff_sl = max(eff_sl, round(peak_p * (1.0 - float(trail_giveback)), 2))

        # 1. Stop Loss strictly BEFORE Target / Trailing activation
        if lo <= eff_sl:
            exit_ts = ts_idx
            exit_raw_p = min(eff_sl, float(row["open"])) if float(row["open"]) < eff_sl else eff_sl
            exit_reason = "Trail Stop Hit" if trail_armed else "SL Hit"
            break

        # 2. Target check BEFORE updating trailing for NEXT bar
        if hi >= tp_p:
            exit_ts = ts_idx
            exit_raw_p = max(tp_p, float(row["open"])) if float(row["open"]) > tp_p else tp_p
            exit_reason = "TP Hit"
            break

        # 3. Time-stop / 15:15 EOD / Final Hold / Expiry Exit (fills at bar open -> zero close lookahead)
        ts_m = ts_idx.hour * 60 + ts_idx.minute - 555
        if max_hold_mins is not None and max_hold_days == 0:
            entry_m = entry_ts.hour * 60 + entry_ts.minute - 555
            deadline_m = min(360, entry_m + int(max_hold_mins))
            if ts_m >= deadline_m:
                exit_ts = ts_idx
                exit_raw_p = float(row["open"])
                exit_reason = "Time/EOD Exit"
                break
        elif max_hold_days > 0:
            is_expiry_today = bool(exp_date_str and cur_day_str >= exp_date_str)
            is_final_day = hold_days_elapsed >= max_hold_days
            if (is_expiry_today or is_final_day) and ts_m >= 360:
                exit_ts = ts_idx
                exit_raw_p = float(row["open"])
                exit_reason = "Expiry Exit" if is_expiry_today else "MaxHold Exit"
                break

        # 4. Arm / update trailing levels ONLY AFTER bar closes -> affects bar k+1 onward
        if trig_p is not None and hi >= trig_p:
            trail_armed = True
            pos["trail_armed"] = True
        if trail_armed and hi > peak_p:
            peak_p = hi
            pos["peak_p"] = peak_p

    if exit_ts is None and force_eod:
        day_liq = bars[(bars.index.strftime("%Y-%m-%d") == today_str)]
        valid_liq = [row for _, row in day_liq.iterrows() if is_liquid_real_bar(row)]
        if not valid_liq:
            day_all = df[(df.index.strftime("%Y-%m-%d") == today_str)]
            valid_liq = [row for _, row in day_all.iterrows() if is_liquid_real_bar(row)]
        if valid_liq:
            last_row = valid_liq[-1]
            if max_hold_days == 0:
                exit_ts = pd.Timestamp(last_row["timestamp"])
                exit_raw_p = float(last_row["close"])
                exit_reason = "EOD Squareoff"
            else:
                is_expiry_today = bool(exp_date_str and today_str >= exp_date_str)
                is_final_day = hold_days_elapsed >= max_hold_days
                if is_expiry_today or is_final_day:
                    exit_ts = pd.Timestamp(last_row["timestamp"])
                    exit_raw_p = float(last_row["close"])
                    exit_reason = "Expiry Exit" if is_expiry_today else "MaxHold Exit"

    if exit_ts is None:
        return None

    exit_p = max(0.05, round(float(exit_raw_p) * (1.0 - slip), 2))
    gross = round((exit_p - entry_p) * lot, 2)
    charges = option_charges(entry_p * lot, exit_p * lot, exit_ts.strftime("%Y-%m-%d"), legs=1)
    net = round(gross - charges, 2)
    return {
        "date": exit_ts.strftime("%Y-%m-%d"),
        "entry_date": entry_ts.strftime("%Y-%m-%d"),
        "strategy": pos["strategy_name"],
        "leg": pos["opt_type"],
        "strike": str(pos["strike"]),
        "entry_time": entry_ts.strftime("%H:%M:%S"),
        "exit_time": exit_ts.strftime("%H:%M:%S"),
        "entry_p": entry_p,
        "exit_p": exit_p,
        "capital_used": round(cost, 2),
        "gross_pnl": gross,
        "charges": charges,
        "net_pnl": net,
        "exit_reason": exit_reason,
        "data_feed": pos.get("feed", "Real Option Tick"),
        "signal_time": pos.get("signal_time", entry_ts.strftime("%H:%M:%S")),
    }
