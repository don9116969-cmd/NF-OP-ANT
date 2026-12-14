"""
Portfolio Pillar P1: Nifty 15M Afternoon SuperTrend(14, 2.0) + Spot VWAP + Option VWAP.
Intraday Nearest-Expiry High-Delta Buying (12:15-14:30 IST).
"""
from __future__ import annotations

import datetime as dt
from typing import Dict, Optional, Tuple

import numpy as np
import pandas as pd

from config import config
from src.data.session_feed import CandleFeed
from src.data.real_option_feed import select_real_portfolio_strike
from src.strategies.portfolio_core import enrich_resampled_indicators, resolve_execution_open


def evaluate_p1_entry(
    api,
    spot_1m_df: pd.DataFrame,
    target_date: dt.date,
    now_ts: dt.datetime,
    candles_override: Optional[Dict[Tuple[int, str], pd.DataFrame]] = None,
    max_entry_lag_mins: Optional[int] = None,
    signal_only: bool = False,
) -> Optional[dict]:
    """
    Checks completed 15m bars on target_date in [12:15, 14:30] for a SuperTrend(14, 2.0) flip
    aligned with Spot VWAP and Day Range >= 0.40%, selects highest-delta real liquid option
    in [80, 9500/65] confirming Option VWAP, and executes at completed bar t+1 open + slippage.
    Returns position dict ready for LivePaperTrader or None.
    """
    if not config.P1_ENABLED or spot_1m_df is None or spot_1m_df.empty:
        return None

    date_str = target_date.strftime("%Y-%m-%d")
    now_pd = pd.Timestamp(now_ts).tz_localize(None)
    spot_cut = spot_1m_df.copy()
    spot_cut["timestamp"] = pd.to_datetime(spot_cut["timestamp"]).dt.tz_localize(None)
    spot_cut = spot_cut[spot_cut["timestamp"] < now_pd.floor("min")]
    if not spot_cut.empty and (spot_cut["timestamp"].max() - spot_cut["timestamp"].min()).days > 110:
        spot_cut = spot_cut[spot_cut["timestamp"] >= (now_pd - pd.Timedelta(days=110))]

    bars_all = enrich_resampled_indicators(spot_cut, 15)
    if bars_all.empty:
        return None
    day_bars = bars_all[bars_all["day"] == date_str].reset_index(drop=True)
    if len(day_bars) < 2:
        return None

    prev_st = 0
    for row in day_bars.itertuples(index=False):
        em = int(row.exec_m)
        exec_ts = pd.Timestamp(row.exec_ts)
        if signal_only and isinstance(api, CandleFeed) and exec_ts == now_pd.floor("min"):
            if row.day_rng_pct < config.P1_MIN_DAY_RANGE_PCT:
                api.spot_reason = f"Range {row.day_rng_pct:.4%} below {config.P1_MIN_DAY_RANGE_PCT:.2%}"
            elif not np.isfinite(row.spot_vwap):
                api.spot_reason = "Spot VWAP unavailable"
            elif (prev_st,row.st_20) not in ((-1,1),(1,-1)):
                api.spot_reason = "No SuperTrend flip"
            elif (row.close-row.spot_vwap)*row.st_20 <= 0:
                api.spot_reason = f"Flip opposed by VWAP · close {row.close:.2f}, VWAP {row.spot_vwap:.2f}"
        if config.P1_START_MIN <= em <= config.P1_END_MIN and float(row.day_rng_pct) >= config.P1_MIN_DAY_RANGE_PCT:
            lag_ok = (max_entry_lag_mins is None) or ((now_pd - exec_ts) <= pd.Timedelta(minutes=max_entry_lag_mins))
            bar_closed = signal_only or (candles_override is not None) or (api is None) or (now_pd >= exec_ts + pd.Timedelta(minutes=1))
            if exec_ts <= now_pd and lag_ok and bar_closed and np.isfinite(row.spot_vwap):
                dir_ = 0
                if int(row.st_20) == 1 and prev_st == -1 and float(row.close) > float(row.spot_vwap):
                    dir_ = 1
                elif int(row.st_20) == -1 and prev_st == 1 and float(row.close) < float(row.spot_vwap):
                    dir_ = -1

                if dir_ != 0:
                    opt_type = "CE" if dir_ == 1 else "PE"
                    sel = select_real_portfolio_strike(
                        api=api,
                        target_date=target_date,
                        spot_sig=float(row.close),
                        sig_ts=pd.Timestamp(row.sig_ts),
                        opt_type=opt_type,
                        expiry_rank=1,
                        min_prem=config.P1_MIN_PREMIUM,
                        max_budget=config.P1_MAX_BUDGET,
                        target_prem=None,
                        require_opt_vwap=True,
                        underlying="NIFTY",
                        candles_override=candles_override,
                        require_live_contract=signal_only,
                    )
                    if sel is not None:
                        fill = (exec_ts, sel["sig_close"]) if signal_only else resolve_execution_open(
                            sel["df_opt"], exec_ts,
                            allow_zero_oi=(api is not None and candles_override is None),
                        )
                        if fill is not None:
                            fill_ts, entry_p = fill
                            cost = 0.0 if signal_only else round(entry_p * config.LOT_SIZE, 2)
                            if cost <= config.P1_MAX_BUDGET:
                                exp_d = sel["contract"]["expiry_date"].strftime("%Y-%m-%d") if sel.get("contract") and sel["contract"].get("expiry_date") else date_str
                                return {
                                    "slot_key": "p1",
                                    "strategy_name": config.P1_STRATEGY_NAME,
                                    "instrument_type": "OPT_INTRADAY",
                                    "symbol": sel["symbol"],
                                    "strike": sel["strike"],
                                    "opt_type": opt_type,
                                    "expiry_rank": 1,
                                    "expiry_date": exp_d,
                                    "contract": sel.get("contract"),
                                    "lot_size": config.LOT_SIZE,
                                    "entry_p": entry_p,
                                    "cost": cost,
                                    "sl_p": round(entry_p * (1.0 - config.P1_SL_PCT), 2),
                                    "tp_p": round(entry_p * (1.0 + config.P1_TARGET_PCT), 2),
                                    "trail_trigger_pct": None,
                                    "trail_floor_pct": None,
                                    "trail_giveback_pct": None,
                                    "trail_armed": False,
                                    "peak_p": entry_p,
                                    "max_hold_mins": config.P1_MAX_HOLD_MINS,
                                    "max_hold_days": 0,
                                    "hold_days_elapsed": 0,
                                    "entry_time": fill_ts.strftime("%Y-%m-%d %H:%M:%S"),
                                    "signal_time": pd.Timestamp(row.sig_ts).strftime("%H:%M:%S"),
                                    "last_checked_ts": fill_ts.strftime("%Y-%m-%d %H:%M:%S"),
                                    "entry_bar_evaluated": False,
                                    "feed": sel["feed"],
                                }
        prev_st = int(row.st_20)
    return None
