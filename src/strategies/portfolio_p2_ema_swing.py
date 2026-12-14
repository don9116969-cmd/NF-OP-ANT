"""
Portfolio Pillar P2: Disjoint EOD EMA(20) + Session-Open Overnight Swing (Next-Week Expiry).
Triggers strictly at 14:59 completed bar ONLY on days when P3 (Daily IBS) did NOT trigger.
"""
from __future__ import annotations

import datetime as dt
from typing import Dict, Optional, Tuple

import numpy as np
import pandas as pd

from config import config
from src.data.session_feed import CandleFeed
from src.data.real_option_feed import select_real_portfolio_strike
from src.strategies.portfolio_core import (
    compute_prior_daily_ema20,
    prepare_regular_spot,
    resolve_execution_open,
)


def evaluate_p2_entry(
    api,
    spot_1m_df: pd.DataFrame,
    target_date: dt.date,
    now_ts: dt.datetime,
    p3_entered_today: bool = False,
    candles_override: Optional[Dict[Tuple[int, str], pd.DataFrame]] = None,
    max_entry_lag_mins: Optional[int] = None,
    signal_only: bool = False,
) -> Optional[dict]:
    """
    Evaluates P2 at 14:59 IST completed bar (m=344) ONLY when p3_entered_today is False.
    Direction: close_1459 > prior Daily EMA20 AND > today 09:15 Open -> CE; symmetric -> PE.
    Buys next-week contract (expiry_rank=2) near target_prem=80 (<= INR 6,000) at 15:00 open.
    """
    if not config.P2_ENABLED or p3_entered_today or spot_1m_df is None or spot_1m_df.empty:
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

    reg = prepare_regular_spot(spot_1m_df)
    reg = reg[reg["timestamp"] < now_pd.floor("min")]
    if reg.empty:
        return None
    if (reg["timestamp"].max() - reg["timestamp"].min()).days > 110:
        reg = reg[reg["timestamp"] >= (now_pd - pd.Timedelta(days=110))]

    day_df = reg[reg["day"] == date_str].set_index("m").sort_index()
    if 0 not in day_df.index or config.P2_SIGNAL_MIN not in day_df.index:
        return None

    ema20_prev = compute_prior_daily_ema20(reg, date_str)
    if ema20_prev is None or not np.isfinite(ema20_prev):
        if signal_only and isinstance(api, CandleFeed):
            api.spot_reason = "Prior daily EMA20 unavailable"
        return None

    c_1459 = float(day_df.loc[config.P2_SIGNAL_MIN, "close"])
    o_open = float(day_df.loc[0, "open"])
    dir_ = 1 if (c_1459 > ema20_prev and c_1459 > o_open) else (-1 if (c_1459 < ema20_prev and c_1459 < o_open) else 0)
    if dir_ == 0:
        if signal_only and isinstance(api, CandleFeed):
            api.spot_reason = (f"Close {c_1459:.2f} not on same side of both "
                               f"open {o_open:.2f} and prior EMA20 {ema20_prev:.2f}")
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
        max_budget=config.P2_MAX_BUDGET,
        target_prem=config.P2_TARGET_PREMIUM,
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
    if cost > config.P2_MAX_BUDGET:
        return None

    exp_d = sel["contract"]["expiry_date"].strftime("%Y-%m-%d") if sel.get("contract") and sel["contract"].get("expiry_date") else ""
    return {
        "slot_key": "p2",
        "strategy_name": config.P2_STRATEGY_NAME,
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
        "sl_p": round(entry_p * (1.0 - config.P2_SL_PCT), 2),
        "tp_p": round(entry_p * (1.0 + config.P2_TARGET_PCT), 2),
        "trail_trigger_pct": config.P2_TRAIL_TRIGGER_PCT,
        "trail_floor_pct": config.P2_TRAIL_FLOOR_PCT,
        "trail_giveback_pct": config.P2_TRAIL_GIVEBACK_PCT,
        "trail_armed": False,
        "peak_p": entry_p,
        "max_hold_mins": None,
        "max_hold_days": config.P2_MAX_HOLD_DAYS,
        "hold_days_elapsed": 0,
        "entry_time": fill_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "signal_time": sig_ts.strftime("%H:%M:%S"),
        "last_checked_ts": fill_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "entry_bar_evaluated": False,
        "feed": sel["feed"],
    }
