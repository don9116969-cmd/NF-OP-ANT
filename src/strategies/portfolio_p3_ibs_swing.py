"""
Portfolio Pillar P3: Daily Close Internal Bar Strength (IBS > 0.75 / < 0.25)
3-Day Next-Week Overnight Swing (Signal at 14:59, Entry at 15:00 open).
"""
from __future__ import annotations

import datetime as dt
from typing import Dict, Optional, Tuple

import pandas as pd

from config import config
from src.data.session_feed import CandleFeed
from src.data.real_option_feed import select_real_portfolio_strike
from src.strategies.portfolio_core import prepare_regular_spot, resolve_execution_open


def evaluate_p3_entry(
    api,
    spot_1m_df: pd.DataFrame,
    target_date: dt.date,
    now_ts: dt.datetime,
    candles_override: Optional[Dict[Tuple[int, str], pd.DataFrame]] = None,
    max_entry_lag_mins: Optional[int] = None,
    signal_only: bool = False,
) -> Optional[dict]:
    """
    Evaluates P3 at 14:59 IST completed bar: requires session range >= 0.30%,
    IBS = (C_1459 - Low_0..1459) / (High_0..1459 - Low_0..1459) > 0.75 (CE) or < 0.25 (PE).
    Buys next-week contract (expiry_rank=2) closest to Rs 80 (<= INR 6,000) at 15:00 open.
    """
    if not config.P3_ENABLED or spot_1m_df is None or spot_1m_df.empty:
        return None

    date_str = target_date.strftime("%Y-%m-%d")
    now_pd = pd.Timestamp(now_ts).tz_localize(None)
    sig_ts = pd.Timestamp(f"{date_str} 14:59:00")
    exec_ts = pd.Timestamp(f"{date_str} 15:00:00")
    if exec_ts > now_pd:
        return None
    if max_entry_lag_mins is not None and (now_pd - exec_ts) > pd.Timedelta(minutes=max_entry_lag_mins):
        return None
    if not signal_only and candles_override is None and api is not None and now_pd < exec_ts + pd.Timedelta(minutes=1):
        return None

    spot_cut = spot_1m_df.copy()
    spot_cut["timestamp"] = pd.to_datetime(spot_cut["timestamp"]).dt.tz_localize(None)
    spot_cut = spot_cut[(spot_cut["timestamp"].dt.strftime("%Y-%m-%d") == date_str) & (spot_cut["timestamp"] < now_pd.floor("min"))]
    reg = prepare_regular_spot(spot_cut)
    if reg.empty:
        return None

    day_df = reg[reg["day"] == date_str].set_index("m").sort_index()
    if 0 not in day_df.index or config.P3_SIGNAL_MIN not in day_df.index:
        return None

    sub = day_df.loc[0:config.P3_SIGNAL_MIN]
    c_1459 = float(day_df.loc[config.P3_SIGNAL_MIN, "close"])
    h_day = float(sub["high"].max())
    l_day = float(sub["low"].min())
    if c_1459 <= 0.0 or (h_day - l_day) / c_1459 < config.P3_MIN_DAY_RANGE_PCT:
        if signal_only and isinstance(api, CandleFeed):
            api.spot_reason = ("Invalid spot close" if c_1459 <= 0 else
                               f"Range {(h_day-l_day)/c_1459:.4%} below {config.P3_MIN_DAY_RANGE_PCT:.2%}")
        return None

    ibs = (c_1459 - l_day) / max(1e-6, h_day - l_day)
    dir_ = 1 if ibs > config.P3_IBS_HIGH else (-1 if ibs < config.P3_IBS_LOW else 0)
    if dir_ == 0:
        if signal_only and isinstance(api, CandleFeed):
            api.spot_reason = f"IBS {ibs:.6f} · needs < {config.P3_IBS_LOW} or > {config.P3_IBS_HIGH}"
        return None

    opt_type = "CE" if dir_ == 1 else "PE"
    sel = select_real_portfolio_strike(
        api=api,
        target_date=target_date,
        spot_sig=c_1459,
        sig_ts=sig_ts,
        opt_type=opt_type,
        expiry_rank=2,
        min_prem=config.DYNAMIC_MIN_PREMIUM,
        max_budget=config.P3_MAX_BUDGET,
        target_prem=config.P3_TARGET_PREMIUM,
        require_opt_vwap=False,
        underlying="NIFTY",
        candles_override=candles_override,
        require_live_contract=signal_only,
    )
    if sel is None:
        return None

    fill = (exec_ts, sel["sig_close"]) if signal_only else resolve_execution_open(
        sel["df_opt"], exec_ts,
        allow_zero_oi=(api is not None and candles_override is None),
    )
    if fill is None:
        return None
    fill_ts, entry_p = fill
    cost = 0.0 if signal_only else round(entry_p * config.LOT_SIZE, 2)
    if cost > config.P3_MAX_BUDGET:
        return None

    exp_d = sel["contract"]["expiry_date"].strftime("%Y-%m-%d") if sel.get("contract") and sel["contract"].get("expiry_date") else ""
    return {
        "slot_key": "p3",
        "strategy_name": config.P3_STRATEGY_NAME,
        "instrument_type": "OPT_SWING",
        "symbol": sel["symbol"],
        "strike": sel["strike"],
        "opt_type": opt_type,
        "expiry_rank": 2,
        "expiry_date": exp_d,
        "contract": sel.get("contract"),
        "lot_size": config.LOT_SIZE,
        "entry_p": entry_p,
        "cost": cost,
        "sl_p": round(entry_p * (1.0 - config.P3_SL_PCT), 2),
        "tp_p": round(entry_p * (1.0 + config.P3_TARGET_PCT), 2),
        "trail_trigger_pct": config.P3_TRAIL_TRIGGER_PCT,
        "trail_floor_pct": config.P3_TRAIL_FLOOR_PCT,
        "trail_giveback_pct": config.P3_TRAIL_GIVEBACK_PCT,
        "trail_armed": False,
        "peak_p": entry_p,
        "max_hold_mins": None,
        "max_hold_days": config.P3_MAX_HOLD_DAYS,
        "hold_days_elapsed": 0,
        "entry_time": fill_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "signal_time": sig_ts.strftime("%H:%M:%S"),
        "last_checked_ts": fill_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "entry_bar_evaluated": False,
        "feed": sel["feed"],
    }
