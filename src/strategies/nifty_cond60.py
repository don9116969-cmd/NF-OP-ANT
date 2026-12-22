"""S2 paper-only NIFTY swing. All times are exchange-local minute starts."""
from datetime import datetime, time
from itertools import groupby
from pathlib import Path

import numpy as np
import pandas as pd

from config import config, option_charges
from src.data.real_option_feed import ensure_scrip_master, fetch_real_option_candles
from src.strategies.nifty_futures_trend import tv_rma

NAME = "Strategy 2: NIFTY 30m SMA 10/30 Cond60"
VERSION = "cond60-v1"
MIN = pd.Timedelta(minutes=1)
LOCKS = ((.25, .05), (.32, .15), (.40, .22))
TRAIL = ((.45, .60), (1., .75), (2.5, .85))


def signals(frame, now):
    """Map completed clock-bar last minute to (direction, spot close)."""
    if frame.empty:
        return {}
    df = frame[["timestamp", "close"]].copy()
    df.index = pd.to_datetime(df.pop("timestamp")).dt.tz_localize(None)
    df = df[~df.index.duplicated(keep="last")].sort_index().between_time("09:15", "15:29")
    df = df[df.index < now.floor("min")]
    blocks = df.close.groupby(df.index.floor("30min")).agg(["last", "count"])
    end = blocks.index + pd.Timedelta(minutes=30)
    blocks = blocks[(end <= now) & (blocks["count"] == np.where(blocks.index.hour * 60 + blocks.index.minute == 540, 15, 30))]
    if len(blocks) < 31:
        return {}
    c = blocks["last"]
    change = c.diff().to_numpy()
    up = tv_rma(np.maximum(change, 0), 14)
    down = tv_rma(np.maximum(-change, 0), 14)
    rsi = 100 * up / np.maximum(up + down, 1e-12)
    spread = c.rolling(10).mean() - c.rolling(30).mean()
    bull = (spread.shift() <= 0) & (spread > 0) & (rsi > 50) & (c > c.ewm(span=50, adjust=False).mean())
    bear = (spread.shift() >= 0) & (spread < 0) & (rsi < 40)
    return {ts + 29 * MIN: ("CE" if bull[ts] else "PE", float(c[ts]))
            for ts in c.index[bull | bear]}
