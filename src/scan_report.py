"""Explain observed decisions. Never create trades or infer missing evaluations."""
from collections import defaultdict
from datetime import datetime, timedelta
from config import config

DETAIL_DAY = "2026-12-15"


def expected(day):
    opening = datetime.fromisoformat(day+" 09:15")
    for slot, interval in (("p4", 10), ("p1", 15)):
        start = getattr(config,slot.upper()+"_START_MIN")
        end = getattr(config,slot.upper()+"_END_MIN")
        for m in range(start,end+1):
            if m % interval == 0:
                yield slot, (opening+timedelta(minutes=m)).strftime("%H:%M")
    for slot in ("p3","p2"):
        m = getattr(config,slot.upper()+"_SIGNAL_MIN")+1
        yield slot, (opening+timedelta(minutes=m)).strftime("%H:%M")


def report(day, scans, start="00:00", end="23:59"):
    records = defaultdict(list)
    for event in scans:
        if event["time"][:10] == day:
            records[event["slot"],event["time"][11:16]].append(event)
    lines, seen, total, warnings = [], 0, 0, 0
    for slot,minute in expected(day):
        if not start <= minute <= end:
            continue
        total += 1
        rows = records[slot,minute]
        if not rows:
            detail = "MISSING · no scan record"
        else:
            seen += 1
            warnings += int(any(e.get('warning') for e in rows))
            detail = " / ".join(dict.fromkeys(e["reason"] for e in rows))
            if len(rows) > 1:
                detail += f" ({len(rows)} records)"
        lines.append(f"{minute} {slot.upper()} · {detail}")
    return [f"Decision records {seen}/{total} · warnings {warnings} · missing {total-seen} · IST",*lines]


def pullback_reason(row):
    if row.ema_20 == row.ema_50:
        return "EMA20 equals EMA50"
    up = row.ema_20 > row.ema_50
    sign = 1 if up else -1
    failures = []
    if sign*(row.close-row.spot_vwap) <= 0:
        failures.append("wrong VWAP side")
    if sign*(row.prev_close-row.prev_ema9) > 0:
        failures.append("no prior EMA9 pullback")
    if sign*(row.close-row.ema_9) <= 0:
        failures.append("no EMA9 reclaim" if up else "no EMA9 breakdown")
    if sign*(row.close-row.open) <= 0:
        failures.append("candle direction")
    lo,hi = ((config.P4_RSI_LONG_LO,config.P4_RSI_LONG_HI) if up else
             (config.P4_RSI_SHORT_LO,config.P4_RSI_SHORT_HI))
    if not lo <= row.rsi_14 <= hi:
        failures.append(f"RSI {row.rsi_14:.2f} outside {lo:g}–{hi:g}")
    return ("CE" if up else "PE") + " failed: " + (", ".join(failures) or "indicator unavailable")


def chunks(text, limit=3600):
    while len(text) > limit:
        cut = text.rfind("\n",0,limit+1)
        if cut <= 0:
            cut = limit
        yield text[:cut]
        text = text[cut:].lstrip("\n")
    if text:
        yield text
