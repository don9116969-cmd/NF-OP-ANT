"""F1 hybrid paper execution. Only synchronized real opens can fill orders."""
import math
from datetime import time

import pandas as pd

from config import config
from src.strategies.hybrid_indicators import (
    _build_closed_trade_record, compute_futures_15m_indicators, step_futures_bars,
)


def tighten_stop(pos):
    """Run after checking the previous stop, only at a completed 15m close."""
    side = 1 if pos["direction"] == "LONG" else -1
    ref, peak = pos["spot_entry"], pos["peak_pts"]
    floor = side * (pos["sl_p"] - ref)
    if peak >= config.F1_BE_TRIGGER_R * pos["init_risk"]:
        pos["be_armed"] = True
        if floor < config.F1_BE_OFFSET_PTS:
            floor, pos["stop_stage"] = config.F1_BE_OFFSET_PTS, "BE +15"
    if peak >= config.F1_LOCK_TRIGGER and floor < config.F1_LOCK_POINTS:
        floor, pos["stop_stage"] = config.F1_LOCK_POINTS, "Lock +50"
    trail = math.floor(peak * config.F1_TRAIL_SHARE * 20 + 0.5) / 20
    if peak >= config.F1_TRAIL_TRIGGER and trail > floor:
        floor, pos["stop_stage"] = trail, "Trail 60%"
    pos["sl_p"] = ref + side * floor


def _minutes(df, now):
    # Retain ample Wilder warm-up without rescanning years of spot history on every poll.
    frame = df.tail(30000).copy()
    frame["timestamp"] = pd.to_datetime(frame["timestamp"]).dt.tz_localize(None)
    frame = frame.drop_duplicates("timestamp", keep="last").set_index("timestamp").sort_index()
    return frame.loc[:now].between_time("09:15", "15:29")


def _bars(spot, minutes):
    grouped = spot.groupby(spot.index.floor(f"{minutes}min"))
    bars = grouped.agg({"high": "max", "low": "min", "close": "last"})
    return bars[grouped.size() == minutes]


def step_hybrid_f1(df_fut_1m, active_pos, last_1m_ts, last_15m_ts, now_dt,
                   contract, df_spot_1m, equity, live_ltp=None, allow_entries=True, live_exit=None):
    """At each 5m open, process the preceding closed spot bar, then fill on futures.

    last_1m_bar records the last processed opening minute. The next session's
    first open executes decisions from the prior session's final bar.
    """
    idle = (active_pos, [], [], last_1m_ts, last_15m_ts)
    if not contract or (active_pos and active_pos.get("symbol") != contract["symbol"]):
        return idle
    if active_pos and not active_pos.get("hybrid_165"):
        # A pre-upgrade futures stop must never be compared with index prices.
        return step_futures_bars(df_fut_1m, active_pos, last_1m_ts, last_15m_ts,
                                 now_dt, contract, live_ltp=live_ltp, be_trigger_r=1.5,
                                 close_only=True)
    if df_spot_1m is None or df_spot_1m.empty or df_fut_1m.empty:
        return idle
    now = pd.Timestamp(now_dt).tz_localize(None).floor("min")
    spot = _minutes(df_spot_1m, now)
    fut = _minutes(df_fut_1m, now)
    if spot.empty or fut.empty:
        return idle
    opens = spot.index[spot.index.minute % 5 == 0]
    if last_1m_ts is None and not active_pos:
        # Bootstrap without firing historical entries.
        return None, [], [], min(spot.index[-1], fut.index[-1]).to_pydatetime(), last_15m_ts
    pos = dict(active_pos) if active_pos else None
    cursor = pd.Timestamp(last_1m_ts or pos["entry_time"])
    if pos:
        cursor = max(cursor, pd.Timestamp(pos["entry_time"]).floor("5min"))
    todo = opens[(opens > cursor) & (opens <= fut.index[-1])]
    if todo.empty:
        return idle
    # The current minute contributes only its open, even in replay.
    completed = spot.loc[spot.index < now].dropna(subset=["high", "low", "close"])
    five = _bars(completed, 5)
    fifteen = _bars(completed, 15)
    signals = compute_futures_15m_indicators(fifteen.reset_index())
    if not signals.empty:
        signals = signals.set_index("timestamp")
    opened, closed = [], []
    slip = config.FUTURES_SLIPPAGE_PTS
    for ts in todo:
        # A missing boundary cannot be replaced with a later price.
        if ts.date() != cursor.date() and ts.time() != time(9, 15):
            raise ValueError(f"Missing F1 session open on {ts.date()}")
        if ts.time() == time(9, 15):
            if pos and cursor.date()!=ts.date():
                from src.utils.market_calendar import get_next_trading_day
                if cursor.time()<time(15,25) or get_next_trading_day(cursor.date())!=ts.date():
                    raise ValueError("F1 incomplete prior session")
            prior = five.index[five.index < ts]
            if prior.empty or (pos and prior[-1].date()!=cursor.date()):
                if pos:
                    raise ValueError("F1 missing overnight spot history")
                last_1m_ts = ts.to_pydatetime()
                continue
            prev = prior[-1].normalize() + pd.Timedelta(hours=15, minutes=25)
        else:
            prev = ts - pd.Timedelta(minutes=5)
            if ts - cursor > pd.Timedelta(minutes=5) and cursor.date() == ts.date():
                raise ValueError(f"F1 missing spot boundary after {cursor}")
        if prev not in five.index or ts not in fut.index:
            raise ValueError(f"F1 missing spot bar or futures open at {ts}")
        raw, so = float(fut.at[ts, "open"]), float(spot.at[ts, "open"])
        if not all(math.isfinite(x) and x > 0 for x in (raw, so)):
            raise ValueError(f"Invalid F1 opening prices at {ts}")
        bar = five.loc[prev]
        sig_ts = prev - pd.Timedelta(minutes=10)
        signal = 0
        ready = prev.minute % 15 == 10 and sig_ts in signals.index
        if ready:
            row = signals.loc[sig_ts]
            signal = int(row.signal)
            last_15m_ts = sig_ts.to_pydatetime()
        dt = ts.to_pydatetime()
        sizing_equity = equity
        expired = live_exit is not None and (pd.Timestamp(now_dt)-ts).total_seconds()>=60
        if expired and signal:
            print("[F1] Late entry suppressed", dt)
        can_enter = allow_entries and not expired
        if pos:
            side = 1 if pos["direction"] == "LONG" else -1
            hit = bar.low <= pos["sl_p"] if side == 1 else bar.high >= pos["sl_p"]
            if hit or signal == -side:
                if signal and can_enter:
                    # Reversal size is decided at the signal close, before the next fill.
                    mark_ts = prev + pd.Timedelta(minutes=4)
                    if mark_ts not in fut.index or not math.isfinite(fut.at[mark_ts, "close"]):
                        raise ValueError(f"Missing F1 reversal mark at {mark_ts}")
                    move = side * (float(fut.at[mark_ts, "close"]) - pos["entry_p"])
                    sizing_equity += move * pos["lot_size"] * pos["lots"]
                reason = pos["stop_stage"] + " spot SL" if hit else "Reversal Signal"
                exit_raw,exit_at = raw,dt
                if expired:
                    exit_raw,exit_at = live_exit(pos)
                    reason += " (delayed from "+dt.isoformat()+")"
                trade = _build_closed_trade_record(pos, exit_raw, exit_at, reason, pos["lot_size"], pos["lots"], slip)
                equity = round(equity + trade["net_pnl"], 2)
                closed.append(trade)
                pos = None
            else:
                extreme = bar.high if side == 1 else bar.low
                peak = round(side * (float(extreme) - pos["spot_entry"]), 8)
                pos["peak_pts"] = max(pos["peak_pts"], peak)
                if ready:
                    tighten_stop(pos)
        if signal and not pos and can_enter:
            lots = max(1, math.floor(sizing_equity / config.F1_EQUITY_PER_LOT))
            # A reversal can realize a gap loss after the signal-close sizing mark.
            # Keep the exit and advance the cursor even if the new leg is unaffordable.
            if not math.isfinite(equity) or equity < config.FUTURES_MARGIN_PER_LOT * lots:
                print("[F1] Paper entry skipped: insufficient futures margin", dt)
                cursor = ts
                last_1m_ts = dt
                continue
            risk = float(row.atr) * config.F1_ATR_SL_MULT
            direction = "LONG" if signal == 1 else "SHORT"
            ref = round(so + signal * config.F1_SPOT_OFFSET, 2)
            fill = round(raw + signal * slip, 2)
            pos = dict(
                hybrid_165=True, direction=direction, opt_type=direction, instrument_type="FUTURES",
                signal_time=(sig_ts + pd.Timedelta(minutes=15)).isoformat(), signal_15m_bar=sig_ts.isoformat(),
                entry_time=dt, entry_date=str(dt.date()), entry_p=fill, spot_entry=ref,
                sl_p=float(row.close) - signal * risk, init_risk=risk, stop_stage="ATR",
                peak_pts=0.0, be_armed=False, be_trigger_p=ref + signal * config.F1_BE_TRIGGER_R * risk,
                atr_entry=float(row.atr), rsi_entry=float(row.rsi), sma_fast=float(row.sma_fast),
                sma_slow=float(row.sma_slow), high_p=fill, low_p=fill, target_p=0.0,
                lots=lots, lot_size=int(contract.get("lotsize") or config.LOT_SIZE),
                cost=config.FUTURES_MARGIN_PER_LOT * lots, pool_equity=equity,
                contract=contract, symbol=contract["symbol"], strike=contract["symbol"],
                overnight=True, data_feed="Angel One NIFTY spot / futures (165)",
            )
            opened.append(dict(pos))
        cursor = ts
        last_1m_ts = dt
    return pos, opened, closed, last_1m_ts, last_15m_ts
