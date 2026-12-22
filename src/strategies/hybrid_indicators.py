"""
Legacy futures-only replay and shared indicators. See f1_hybrid.py for current F1.
Futures F1: Nifty 15M SMA 10/30 Trend Engine (Overnight Persistent Swing System).
Matches the verified 12-year PineScript/Python backtest rules:
- Timeframe: Completed 15-Minute NIFTY Futures candles (built from 1m OHLCV bars)
- Indicators: SMA(10), SMA(30), Wilder ATR(14), Wilder RSI(14)
- Entry Rules:
    * LONG : SMA(10) crosses above SMA(30) and RSI(14) > F1_RSI_BULL (default 50)
    * SHORT: SMA(10) crosses below SMA(30) and RSI(14) < 100 - F1_RSI_BEAR (default 40)
- Stop Loss & Breakeven Lock:
    * 2.0 * ATR(14) from signal close
    * Breakeven Stop Lock: Once favorable excursion reaches +1.5R (entry +/- 1.5 * initial risk),
      lock SL at Entry +/- 15.0 pts starting from the next 1m bar/tick (zero intra-bar lookahead)
    * Checked chronologically on every completed 1m bar (with 09:15 IST gap-open protection)
      plus real-time LTP monitoring.
- Take Profit / Exit:
    * Overnight = ON (never force-exits at EOD; only rolls over on contract expiry day)
    * Exit on Stop Loss hit OR opposite SMA 10/30 crossover ("Reversal Signal")
"""

import datetime
import numpy as np
import pandas as pd
from typing import Dict, Any, List, Optional, Tuple

from config import config, futures_charges


def tv_rma(arr: np.ndarray, length: int) -> np.ndarray:
    """TradingView Wilder RMA calculation matching PineScript ta.atr / ta.rsi."""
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


def resample_completed_15m_bars(
    df_1m: pd.DataFrame,
    now_dt: Optional[datetime.datetime] = None,
    tf_mins: int = None,
) -> pd.DataFrame:
    """
    Resamples 1-minute NSE candles into strictly COMPLETED 15-minute bars (09:15, 09:30, ...).
    Never emits an incomplete/forming bar when `now_dt` is supplied, preventing signal repainting.
    """
    if df_1m is None or df_1m.empty:
        return pd.DataFrame(columns=["timestamp", "open", "high", "low", "close", "volume", "close_ts"])

    tf_m = int(tf_mins or config.F1_TIMEFRAME_MINS)
    df = df_1m.copy()
    df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.tz_localize(None)
    df = df.dropna(subset=["timestamp"]).drop_duplicates(subset=["timestamp"], keep="last").sort_values("timestamp")
    df = df[
        (df["timestamp"].dt.time >= datetime.time(9, 15))
        & (df["timestamp"].dt.time <= datetime.time(15, 29))
    ]
    if now_dt is not None:
        floor_now = pd.Timestamp(now_dt).tz_localize(None).floor("min")
        df = df[df["timestamp"] < floor_now]
    if df.empty:
        return pd.DataFrame(columns=["timestamp", "open", "high", "low", "close", "volume", "close_ts"])

    df["bin_ts"] = df["timestamp"].dt.floor(f"{tf_m}min")
    if "volume" not in df.columns:
        df["volume"] = 0

    grp = df.groupby("bin_ts", sort=True)
    df_tf = pd.DataFrame({
        "timestamp": grp["bin_ts"].first().values,
        "open": grp["open"].first().astype(float).values,
        "high": grp["high"].max().astype(float).values,
        "low": grp["low"].min().astype(float).values,
        "close": grp["close"].last().astype(float).values,
        "volume": grp["volume"].sum().astype(float).values,
    })
    df_tf["close_ts"] = df_tf["timestamp"] + pd.Timedelta(minutes=tf_m)

    if now_dt is not None:
        floor_now = pd.Timestamp(now_dt).tz_localize(None).floor("min")
        last_1m_date = df["timestamp"].dt.date.max()
        # A 15m bin is complete once current time reached its close boundary OR the market day ended later
        is_completed = (df_tf["close_ts"] <= floor_now) | (df_tf["timestamp"].dt.date < last_1m_date)
        df_tf = df_tf[is_completed]

    return df_tf.reset_index(drop=True)


def compute_futures_15m_indicators(
    df_tf: pd.DataFrame,
    fast_len: int = None,
    slow_len: int = None,
    atr_len: int = None,
    rsi_len: int = None,
    rsi_bull: float = None,
    rsi_bear: float = None,
) -> pd.DataFrame:
    """Computes SMA(10), SMA(30), Wilder ATR(14), Wilder RSI(14), and crossover signals."""
    if df_tf is None or df_tf.empty:
        return pd.DataFrame()

    f_len = int(fast_len or config.F1_FAST_SMA)
    s_len = int(slow_len or config.F1_SLOW_SMA)
    a_len = int(atr_len or config.F1_ATR_LEN)
    r_len = int(rsi_len or config.F1_RSI_LEN)
    bull_th = config.F1_RSI_BULL if rsi_bull is None else float(rsi_bull)
    bear_th = config.F1_RSI_BEAR if rsi_bear is None else float(rsi_bear)

    df = df_tf.copy().sort_values("timestamp").reset_index(drop=True)
    c = df["close"].to_numpy(dtype=np.float64)
    h = df["high"].to_numpy(dtype=np.float64)
    l = df["low"].to_numpy(dtype=np.float64)

    s_c = pd.Series(c)
    sma_fast = s_c.rolling(f_len).mean().to_numpy()
    sma_slow = s_c.rolling(s_len).mean().to_numpy()

    prev_c = np.empty(len(c), dtype=np.float64)
    prev_c[0] = c[0]
    prev_c[1:] = c[:-1]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    atr = tv_rma(tr, a_len)

    diff = np.diff(c, prepend=c[0])
    up = np.where(diff > 0, diff, 0.0)
    dn = np.where(diff < 0, -diff, 0.0)
    if len(c) > 0:
        up[0] = np.nan
        dn[0] = np.nan
    rma_up = tv_rma(up, r_len)
    rma_dn = tv_rma(dn, r_len)
    rsi = np.full(len(c), 50.0, dtype=np.float64)
    valid_r = (~np.isnan(rma_up)) & (~np.isnan(rma_dn))
    rs = np.where(rma_dn[valid_r] == 0, 1e9, rma_up[valid_r] / np.maximum(1e-12, rma_dn[valid_r]))
    rsi[valid_r] = 100.0 - (100.0 / (1.0 + rs))

    valid = (~np.isnan(sma_fast)) & (~np.isnan(sma_slow)) & (~np.isnan(atr))
    cross_up = np.zeros(len(c), dtype=bool)
    cross_dn = np.zeros(len(c), dtype=bool)
    if len(c) > 1:
        cross_up[1:] = valid[1:] & valid[:-1] & (sma_fast[1:] > sma_slow[1:]) & (sma_fast[:-1] <= sma_slow[:-1])
        cross_dn[1:] = valid[1:] & valid[:-1] & (sma_fast[1:] < sma_slow[1:]) & (sma_fast[:-1] >= sma_slow[:-1])

    if bull_th > 0:
        cross_up = cross_up & (rsi > bull_th)
    if bear_th > 0:
        cross_dn = cross_dn & (rsi < (100.0 - bear_th))

    sig = np.zeros(len(c), dtype=int)
    sig[cross_up] = 1
    sig[cross_dn] = -1

    df["sma_fast"] = sma_fast
    df["sma_slow"] = sma_slow
    df["atr"] = atr
    df["rsi"] = rsi
    df["signal"] = sig
    return df


def _build_closed_trade_record(
    pos: Dict[str, Any],
    exit_raw: float,
    exit_dt: datetime.datetime,
    exit_reason: str,
    lot_size: int,
    lots: int,
    slip_pts: float,
) -> Dict[str, Any]:
    direction = str(pos.get("opt_type", "LONG")).upper()
    lot_size = int(pos.get("lot_size") or lot_size)
    lots = int(pos.get("lots") or lots)
    entry_p = float(pos["entry_p"])
    if direction == "LONG":
        exit_p = round(float(exit_raw) - slip_pts, 2)
        gross = (exit_p - entry_p) * lot_size * lots
        buy_val = entry_p * lot_size * lots
        sell_val = exit_p * lot_size * lots
    else:
        exit_p = round(float(exit_raw) + slip_pts, 2)
        gross = (entry_p - exit_p) * lot_size * lots
        buy_val = exit_p * lot_size * lots
        sell_val = entry_p * lot_size * lots

    exit_date = exit_dt.date() if isinstance(exit_dt, datetime.datetime) else pd.to_datetime(exit_dt).date()
    e_dt = pos["entry_time"]
    if isinstance(e_dt, str):
        e_dt = datetime.datetime.fromisoformat(e_dt.replace("Z", ""))

    charges = futures_charges(buy_val, sell_val, exit_date if direction == "LONG" else e_dt.date(), lots=lots)
    net = round(gross - charges, 2)

    return {
        "date": str(exit_date),
        "entry_date": str(e_dt.date()),
        "exit_date": str(exit_date),
        "strategy": config.F1_STRATEGY_NAME,
        "leg": direction,
        "strike": pos.get("symbol", "NIFTYFUT"),
        "entry_time": e_dt.strftime("%H:%M:%S"),
        "exit_time": exit_dt.strftime("%H:%M:%S") if isinstance(exit_dt, datetime.datetime) else str(exit_dt),
        "entry_p": round(entry_p, 2),
        "exit_p": exit_p,
        "sl_p": round(float(pos.get("sl_p", 0.0)), 2),
        "cost": float(pos.get("cost", config.FUTURES_MARGIN_PER_LOT * lots)),
        "capital_used": float(pos.get("cost", config.FUTURES_MARGIN_PER_LOT * lots)),
        "gross_pnl": round(gross, 2),
        "charges": charges,
        "net_pnl": net,
        "exit_reason": exit_reason,
        "data_feed": pos.get("data_feed", "Angel One NIFTY FUT"),
        "symbol": pos.get("symbol", "NIFTYFUT"),
        "contract": pos.get("contract"),
        "lots": lots,
        "lot_size": lot_size,
        "instrument_type": "FUTURES",
        "direction": direction,
        "signal_time": pos.get("signal_time", e_dt.isoformat()),
        "entry_alert_accepted": pos.get("entry_alert_accepted"),
        "entry_depth": pos.get("entry_depth"),
    }


def _sl_exit_reason(pos_obj: Dict[str, Any], is_gap: bool, be_off: float) -> str:
    """Formats exit reason consistently for normal ATR stops vs armed Breakeven Lock stops."""
    if pos_obj.get("be_armed"):
        prefix = "Gap BE SL Hit" if is_gap else "BE SL Hit"
        return f"{prefix} (+{be_off:g} pts)"
    prefix = "Gap SL Hit" if is_gap else "SL Hit"
    return f"{prefix} ({config.F1_ATR_SL_MULT:.1f}x ATR)"


def _maybe_arm_breakeven(pos_obj: Dict[str, Any], bar_high: float, bar_low: float, be_r: float, be_off: float) -> None:
    """
    Arms Breakeven Stop Lock after intra-bar SL has already been checked (zero lookahead).
    Once armed, ratchets sl_p to Entry +/- be_off pts for subsequent 1m bars and live ticks.
    """
    if be_r <= 0 or pos_obj.get("be_armed"):
        return
    entry_p = float(pos_obj["entry_p"])
    pos_dir = 1 if str(pos_obj.get("opt_type", "LONG")).upper() == "LONG" else -1
    init_risk = float(
        pos_obj.get("init_risk")
        or (float(pos_obj.get("atr_entry", 0.0)) * config.F1_ATR_SL_MULT)
        or abs(entry_p - float(pos_obj["sl_p"]))
    )
    if init_risk <= 0:
        return
    be_trig = float(
        pos_obj.get("be_trigger_p")
        or ((entry_p + be_r * init_risk) if pos_dir == 1 else (entry_p - be_r * init_risk))
    )
    if pos_dir == 1 and bar_high >= be_trig:
        pos_obj["be_armed"] = True
        pos_obj["sl_p"] = max(float(pos_obj["sl_p"]), round(entry_p + be_off, 2))
    elif pos_dir == -1 and bar_low <= be_trig:
        pos_obj["be_armed"] = True
        pos_obj["sl_p"] = min(float(pos_obj["sl_p"]), round(entry_p - be_off, 2))


def step_futures_bars(
    df_fut_1m: pd.DataFrame,
    active_pos: Optional[Dict[str, Any]],
    last_1m_ts: Optional[datetime.datetime],
    last_15m_ts: Optional[datetime.datetime],
    now_dt: datetime.datetime,
    contract: Optional[Dict[str, Any]] = None,
    lot_size: int = None,
    lots: int = None,
    slip_pts: float = None,
    live_ltp: Optional[float] = None,
    be_trigger_r: float = None,
    be_offset_pts: float = None,
    close_only: bool = False,
) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]], Optional[datetime.datetime], Optional[datetime.datetime]]:
    """
    Deterministically advances Futures F1 state chronologically over all newly completed
    1-minute and 15-minute bars (and optional live LTP tick at the end).

    Returns:
        (new_active_pos, opened_events, closed_events, new_last_1m_ts, new_last_15m_ts)
    """
    lot_sz = int(lot_size or (contract or {}).get("lotsize") or config.LOT_SIZE)
    n_lots = int(lots or config.FUTURES_LOTS)
    slip = float(config.FUTURES_SLIPPAGE_PTS if slip_pts is None else slip_pts)
    be_r = float(getattr(config, "F1_BE_TRIGGER_R", 1.5) if be_trigger_r is None else be_trigger_r)
    be_off = float(getattr(config, "F1_BE_OFFSET_PTS", 15.0) if be_offset_pts is None else be_offset_pts)
    sym_str = (contract or {}).get("symbol") or (active_pos or {}).get("symbol") or "NIFTYFUT"
    feed_lbl = f"Angel One Real Futures ({sym_str})"

    opened_events: List[Dict[str, Any]] = []
    closed_events: List[Dict[str, Any]] = []
    pos = dict(active_pos) if active_pos else None
    if pos and isinstance(pos.get("entry_time"), str):
        pos["entry_time"] = datetime.datetime.fromisoformat(pos["entry_time"].replace("Z", ""))

    df1 = pd.DataFrame()
    if df_fut_1m is not None and not df_fut_1m.empty:
        df1 = df_fut_1m.copy()
        df1["timestamp"] = pd.to_datetime(df1["timestamp"]).dt.tz_localize(None)
        df1 = df1.dropna(subset=["timestamp"]).drop_duplicates("timestamp", keep="last").sort_values("timestamp")
        floor_now = pd.Timestamp(now_dt).tz_localize(None).floor("min")
        minutes = df1["timestamp"].dt.hour * 60 + df1["timestamp"].dt.minute
        df1 = df1[(df1["timestamp"] < floor_now) & minutes.between(555, 929)].reset_index(drop=True)
    else:
        floor_now = pd.Timestamp(now_dt).tz_localize(None).floor("min")

    new_last_1m = last_1m_ts
    new_last_15m = last_15m_ts

    if not df1.empty:
        df_tf = resample_completed_15m_bars(df1, now_dt=now_dt)
        df_ind = compute_futures_15m_indicators(df_tf)

        # First-run cursor bootstrap: never fire retroactively on historical bars before startup
        if last_15m_ts is None and pos is None:
            new_1m = pd.to_datetime(df1["timestamp"].iloc[-1]).to_pydatetime()
            new_15m = pd.to_datetime(df_ind["timestamp"].iloc[-1]).to_pydatetime() if not df_ind.empty else None
            return None, [], [], new_1m, new_15m

        # Map completed 15m signals by close_ts so they execute right after all 1m bars inside that 15m bin
        sig_by_close_ts: Dict[pd.Timestamp, pd.Series] = {}
        if not df_ind.empty:
            cur_15m_cmp = pd.Timestamp(last_15m_ts) if last_15m_ts is not None else pd.Timestamp.min
            for _, r15 in df_ind.iterrows():
                ts15 = pd.Timestamp(r15["timestamp"])
                if ts15 > cur_15m_cmp:
                    sig_by_close_ts[pd.Timestamp(r15["close_ts"])] = r15

        # Determine starting point for 1m chronological walk
        cur_1m_cmp = pd.Timestamp(last_1m_ts) if last_1m_ts is not None else pd.Timestamp.min
        if pos is not None and pos.get("entry_time"):
            e_ts = pd.Timestamp(pos["entry_time"]).floor("min")
            if cur_1m_cmp < e_ts:
                cur_1m_cmp = e_ts

        prev_bar_date: Optional[datetime.date] = last_1m_ts.date() if last_1m_ts is not None else None
        if prev_bar_date is None:
            prev_df = df1[df1["timestamp"] <= cur_1m_cmp]
            if not prev_df.empty:
                prev_bar_date = pd.Timestamp(prev_df["timestamp"].iloc[-1]).date()

        from collections import deque
        pending_closes = deque(sorted(sig_by_close_ts))

        new_bars_1m = df1[df1["timestamp"] > cur_1m_cmp]

        def _try_open(sig_dir: int, fill_raw: float, exec_dt: datetime.datetime, r15_row: pd.Series):
            nonlocal pos
            if close_only or pos is not None:
                return
            ref_c = float(r15_row["close"])
            atr_val = float(r15_row["atr"])
            if np.isnan(atr_val) or atr_val <= 0:
                return
            risk = atr_val * config.F1_ATR_SL_MULT
            sl_cand = round((ref_c - risk) if sig_dir == 1 else (ref_c + risk), 2)
            if sig_dir == 1 and fill_raw <= sl_cand:
                return  # Overnight gap already breached stop
            if sig_dir == -1 and fill_raw >= sl_cand:
                return

            direction = "LONG" if sig_dir == 1 else "SHORT"
            entry_fill = round((fill_raw + slip) if sig_dir == 1 else (fill_raw - slip), 2)
            be_trig_p = round((entry_fill + be_r * risk) if sig_dir == 1 else (entry_fill - be_r * risk), 2) if be_r > 0 else 0.0
            margin_cost = round(config.FUTURES_MARGIN_PER_LOT * n_lots, 2)
            sig_ts = pd.Timestamp(r15_row["close_ts"]).to_pydatetime()

            pos_obj = {
                "signal_time": sig_ts.isoformat(),
                "signal_15m_bar": pd.Timestamp(r15_row["timestamp"]).isoformat(),
                "entry_time": exec_dt,
                "entry_date": str(exec_dt.date()),
                "spot_entry": round(ref_c, 2),
                "contract": contract,
                "opt_type": direction,
                "direction": direction,
                "instrument_type": "FUTURES",
                "strike": sym_str,
                "symbol": sym_str,
                "entry_p": entry_fill,
                "cost": margin_cost,
                "target_p": 0.0,
                "sl_p": sl_cand,
                "init_risk": round(risk, 4),
                "be_armed": False,
                "be_trigger_p": be_trig_p,
                "atr_entry": round(atr_val, 2),
                "rsi_entry": round(float(r15_row["rsi"]), 2),
                "sma_fast": round(float(r15_row["sma_fast"]), 2),
                "sma_slow": round(float(r15_row["sma_slow"]), 2),
                "high_p": entry_fill,
                "low_p": entry_fill,
                "lots": n_lots,
                "lot_size": lot_sz,
                "overnight": True,
                "data_feed": feed_lbl,
            }
            pos = pos_obj
            opened_events.append(dict(pos_obj))

        def _trigger_signals_up_to(limit_ts: pd.Timestamp, fill_raw_override: Optional[float] = None, exec_dt_override: Optional[datetime.datetime] = None):
            nonlocal pos, new_last_15m
            while pending_closes and pending_closes[0] <= limit_ts:
                close_k = pending_closes.popleft()
                r15 = sig_by_close_ts.pop(close_k)
                new_last_15m = pd.Timestamp(r15["timestamp"]).to_pydatetime()
                sig = int(r15["signal"])
                if sig == 0:
                    continue
                exec_dt = exec_dt_override if exec_dt_override is not None else close_k.to_pydatetime()
                fill_raw = float(fill_raw_override) if fill_raw_override is not None else float(r15["close"])

                if pos is not None:
                    cur_dir = 1 if str(pos.get("opt_type", "LONG")).upper() == "LONG" else -1
                    if cur_dir != sig:
                        closed = _build_closed_trade_record(
                            pos, fill_raw, exec_dt, "Reversal Signal", lot_sz, n_lots, slip
                        )
                        closed_events.append(closed)
                        pos = None
                        _try_open(sig, fill_raw, exec_dt, r15)
                else:
                    _try_open(sig, fill_raw, exec_dt, r15)

        for _, b_row in new_bars_1m.iterrows():
            b_ts = pd.Timestamp(b_row["timestamp"])
            b_dt = b_ts.to_pydatetime()
            b_open = float(b_row["open"])
            b_high = float(b_row["high"])
            b_low = float(b_row["low"])
            is_new_day = prev_bar_date is not None and b_dt.date() != prev_bar_date

            # Evaluate any completed 15m close strictly BEFORE/AT this 1m bar's open (uses b_open as next-bar open fill)
            _trigger_signals_up_to(b_ts, fill_raw_override=b_open, exec_dt_override=b_dt)

            # Now evaluate 1m risk-first Stop Loss on active position
            if pos is not None:
                pos_dir = 1 if str(pos.get("opt_type", "LONG")).upper() == "LONG" else -1
                pos["high_p"] = max(float(pos.get("high_p", pos["entry_p"])), b_high)
                pos["low_p"] = min(float(pos.get("low_p", pos["entry_p"])), b_low)
                sl_p = float(pos["sl_p"])

                if is_new_day and ((pos_dir == 1 and b_open <= sl_p) or (pos_dir == -1 and b_open >= sl_p)):
                    closed = _build_closed_trade_record(
                        pos, b_open, b_dt, _sl_exit_reason(pos, is_gap=True, be_off=be_off), lot_sz, n_lots, slip
                    )
                    closed_events.append(closed)
                    pos = None
                elif (pos_dir == 1 and b_low <= sl_p) or (pos_dir == -1 and b_high >= sl_p):
                    closed = _build_closed_trade_record(
                        pos, min(b_open, sl_p) if pos_dir == 1 else max(b_open, sl_p), b_dt, _sl_exit_reason(pos, is_gap=False, be_off=be_off), lot_sz, n_lots, slip
                    )
                    closed_events.append(closed)
                    pos = None
                else:
                    _maybe_arm_breakeven(pos, b_high, b_low, be_r, be_off)

            prev_bar_date = b_dt.date()
            new_last_1m = b_dt

        # Evaluate any 15m bar whose close_ts is <= floor_now (e.g., exact 10:15:00 when 10:14 just finished!)
        if pending_closes and live_ltp is not None and live_ltp > 0 and datetime.time(9, 15) <= floor_now.time() < datetime.time(15, 30):
            last_close_val = live_ltp
            _trigger_signals_up_to(floor_now, fill_raw_override=last_close_val, exec_dt_override=now_dt)

    # Check live LTP between 1m bars for instant real-time SL trigger (then arm BE for next check)
    if pos is not None and live_ltp is not None and live_ltp > 0:
        pos_dir = 1 if str(pos.get("opt_type", "LONG")).upper() == "LONG" else -1
        pos["high_p"] = max(float(pos.get("high_p", pos["entry_p"])), float(live_ltp))
        pos["low_p"] = min(float(pos.get("low_p", pos["entry_p"])), float(live_ltp))
        sl_p = float(pos["sl_p"])
        if (pos_dir == 1 and live_ltp <= sl_p) or (pos_dir == -1 and live_ltp >= sl_p):
            closed = _build_closed_trade_record(
                pos, live_ltp, now_dt, _sl_exit_reason(pos, is_gap=False, be_off=be_off), lot_sz, n_lots, slip
            )
            closed_events.append(closed)
            pos = None
        else:
            _maybe_arm_breakeven(pos, float(live_ltp), float(live_ltp), be_r, be_off)

    return pos, opened_events, closed_events, new_last_1m, new_last_15m
