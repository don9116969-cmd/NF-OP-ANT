"""Read complete prior cash-index sessions only. Never supply live or NFO prices."""
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path
import math
import csv
from collections import deque

FILES = {"99926000": "nifty_1min_real.csv", "99926009": "banknifty_1min_real.csv"}


@lru_cache(maxsize=4)
def _session(path, version, day):
    with path.open(encoding="utf-8-sig", newline="") as f:
        header = next(csv.reader(f))
        if header[:6] != ["timestamp", "open", "high", "low", "close", "volume"]:
            raise ValueError("Wrong archive format")
        tail = deque(f, maxlen=1500)
    rows = []
    for raw in csv.reader(tail):
        if not raw or raw[0][:10] != str(day):
            continue
        ts = datetime.fromisoformat(raw[0])
        expected = datetime(day.year, day.month, day.day, 9, 15) + timedelta(minutes=len(rows))
        o,h,l,c,v = map(float, raw[1:6])
        if (ts != expected or not 0 < l <= min(o,c) <= max(o,c) <= h
                or not all(map(math.isfinite, (o,h,l,c,v))) or v < 0):
            raise ValueError("Invalid archived index session")
        rows.append((ts.isoformat()+"+05:30", o,h,l,c,v))
    if len(rows) != 375:
        raise ValueError("Missing archived index minutes")
    return tuple(rows)


def prior_index(token, day, today):
    from src.utils.market_calendar import get_next_trading_day, is_trading_day
    if str(token) not in FILES or day >= today or not is_trading_day(day) or get_next_trading_day(day) != today:
        return []
    path = Path("data") / FILES[str(token)]
    try:
        return [list(r) for r in _session(path, path.stat().st_mtime_ns, day)]
    except (OSError, ValueError, csv.Error, StopIteration):
        return []
