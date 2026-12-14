"""
Portfolio Pillar P4: Nifty 10M Morning Trend Pullback-Reclaim (Next-Week Expiry, Intraday).
10:00-12:15 IST (exec_m 45..180): EMA20>EMA50 & Close>SpotVWAP reclaim of EMA9 in RSI sweet spot.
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


def evaluate_p4_entry(
    api,
    spot_1m_df: pd.DataFrame,
    target_date: dt.date,
    now_ts: dt.datetime,
    candles_override: Optional[Dict[Tuple[int, str], pd.DataFrame]] = None,
    max_entry_lag_mins: Optional[int] = None,
    signal_only: bool = False,
) -> Optional[dict]:
    """
    Evaluates completed 10m bars on target_date inside [10:00, 12:15] IST (exec_m 45..180).
    Bull: EMA20 > EMA50, close > spot_vwap, prev_close <= prev_ema9, close > ema9 & close > open, 48 <= RSI14 <= 68.
    Bear: EMA20 < EMA50, close < spot_vwap, prev_close >= prev_ema9, close < ema9 & close < open, 32 <= RSI14 <= 52.
    Selects next-week (expiry_rank=2) contract closest to Rs 85 in [65, 6000/65] confirming Option VWAP.
    """
    if not config.P4_ENABLED or spot_1m_df is None or spot_1m_df.empty:
        return None

    date_str = target_date.strftime("%Y-%m-%d")
    now_pd = pd.Timestamp(now_ts).tz_localize(None)
    spot_cut = spot_1m_df.copy()
    spot_cut["timestamp"] = pd.to_datetime(spot_cut["timestamp"]).dt.tz_localize(None)
    spot_cut = spot_cut[spot_cut["timestamp"] < now_pd.floor("min")]
    if not spot_cut.empty and (spot_cut["timestamp"].max() - spot_cut["timestamp"].min()).days > 110:
        spot_cut = spot_cut[spot_cut["timestamp"] >= (now_pd - pd.Timedelta(days=110))]

    bars_all = enrich_resampled_indicators(spot_cut, 10)
    if bars_all.empty:
        return None
    day_bars = bars_all[bars_all["day"] == date_str].reset_index(drop=True)
    if day_bars.empty:
        return None

    for row in day_bars.itertuples(index=False):
        em = int(row.exec_m)
        exec_ts = pd.Timestamp(row.exec_ts)
        lag_ok = (max_entry_lag_mins is None) or ((now_pd - exec_ts) <= pd.Timedelta(minutes=max_entry_lag_mins))
        bar_closed = signal_only or (candles_override is not None) or (api is None) or (now_pd >= exec_ts + pd.Timedelta(minutes=1))
        if not (config.P4_START_MIN <= em <= config.P4_END_MIN) or exec_ts > now_pd or not lag_ok or not bar_closed:
            continue
        if not (np.isfinite(row.rsi_14) and np.isfinite(row.prev_close) and np.isfinite(row.prev_ema9) and np.isfinite(row.spot_vwap)):
            if signal_only and isinstance(api, CandleFeed):
                api.spot_reason = "RSI, prior close, EMA9 or spot VWAP unavailable"
            continue

        dir_ = 0
        if (
            float(row.ema_20) > float(row.ema_50)
            and float(row.close) > float(row.spot_vwap)
            and float(row.prev_close) <= float(row.prev_ema9)
            and float(row.close) > float(row.ema_9)
            and float(row.close) > float(row.open)
            and config.P4_RSI_LONG_LO <= float(row.rsi_14) <= config.P4_RSI_LONG_HI
        ):
            dir_ = 1
        elif (
            float(row.ema_20) < float(row.ema_50)
            and float(row.close) < float(row.spot_vwap)
            and float(row.prev_close) >= float(row.prev_ema9)
            and float(row.close) < float(row.ema_9)
            and float(row.close) < float(row.open)
            and config.P4_RSI_SHORT_LO <= float(row.rsi_14) <= config.P4_RSI_SHORT_HI
        ):
            dir_ = -1

        if dir_ == 0:
            if signal_only and isinstance(api, CandleFeed):
                from src.scan_report import pullback_reason
                api.spot_reason = pullback_reason(row)
            continue

        opt_type = "CE" if dir_ == 1 else "PE"
        sel = select_real_portfolio_strike(
            api=api,
            target_date=target_date,
            spot_sig=float(row.close),
            sig_ts=pd.Timestamp(row.sig_ts),
            opt_type=opt_type,
            expiry_rank=2,
            min_prem=config.P4_MIN_PREMIUM,
            max_budget=config.P4_MAX_BUDGET,
            target_prem=config.P4_TARGET_PREMIUM,
            require_opt_vwap=True,
            underlying="NIFTY",
            candles_override=candles_override,
            require_live_contract=signal_only,
        )
        if sel is None:
            continue

        fill = (exec_ts, sel["sig_close"]) if signal_only else resolve_execution_open(
            sel["df_opt"], exec_ts,
            allow_zero_oi=(api is not None and candles_override is None),
        )
        if fill is None:
            continue
        fill_ts, entry_p = fill
        cost = 0.0 if signal_only else round(entry_p * config.LOT_SIZE, 2)
        if cost > config.P4_MAX_BUDGET:
            continue

        exp_d = sel["contract"]["expiry_date"].strftime("%Y-%m-%d") if sel.get("contract") and sel["contract"].get("expiry_date") else ""
        return {
            "slot_key": "p4",
            "strategy_name": config.P4_STRATEGY_NAME,
            "instrument_type": "OPT_INTRADAY",
            "symbol": sel["symbol"],
            "strike": sel["strike"],
            "opt_type": opt_type,
            "expiry_rank": 2,
            "expiry_date": exp_d,
            "contract": sel.get("contract"),
            "lot_size": config.LOT_SIZE,
            "entry_p": entry_p,
            "cost": cost,
            "sl_p": round(entry_p * (1.0 - config.P4_SL_PCT), 2),
            "tp_p": round(entry_p * (1.0 + config.P4_TARGET_PCT), 2),
            "trail_trigger_pct": None,
            "trail_floor_pct": None,
            "trail_giveback_pct": None,
            "trail_armed": False,
            "peak_p": entry_p,
            "max_hold_mins": config.P4_MAX_HOLD_MINS,
            "max_hold_days": 0,
            "hold_days_elapsed": 0,
            "entry_time": fill_ts.strftime("%Y-%m-%d %H:%M:%S"),
            "signal_time": pd.Timestamp(row.sig_ts).strftime("%H:%M:%S"),
            "last_checked_ts": fill_ts.strftime("%Y-%m-%d %H:%M:%S"),
            "entry_bar_evaluated": False,
            "feed": sel["feed"],
        }
    return None
