"""Post-deadline signal diagnostics only. No execution callbacks. Bounded read-only repair."""
import json
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pandas as pd

from src.data import real_option_feed as contracts
from src.data.live_feed import COLUMNS
from src.data.session_feed import CandleFeed
from src.data.stream_minutes import MIN, SPOT
from src.growth.feed import Feed
from src.growth.model import SIGNALS
from src.missed_scans import EVALUATE
from src.scan_report import expected
from src.strategies.f1_hybrid import _bars, compute_futures_15m_indicators
from src.utils.market_calendar import get_next_trading_day

LOG = Path("data/paper_recovery.jsonl")
BAD = {"data error", "missed", "paused or timed out", "awaiting quote"}


def schedule(day):
    start = datetime.fromisoformat(f"{day} 09:15")
    for slot, stamp in expected(str(day)):
        yield datetime.fromisoformat(f"{day} {stamp}"), slot
    for m in range(14, 285, 30):
        yield start + (m+1)*MIN, "NIFTY"
    for m, slot in SIGNALS.items():
        yield start + (m+1)*MIN, slot
    for m in range(0, 375, 5):
        yield start + m*MIN, "F1"


def read_rows(path):
    if path.exists():
        for line in path.read_text(encoding="utf8").splitlines():
            try:
                row = json.loads(line)
                if isinstance(row, dict):
                    yield row
            except ValueError:
                continue  # writer may be appending


def pending(now, since, scans, state):
    clean = {(r.get("slot"), str(r.get("time"))[:16].replace(" ", "T"))
             for r in scans if r.get("book") == "E" and not r.get("warning")}
    for at, slot in sorted(schedule(now.date())):
        if at < since or now < at + MIN:
            continue
        if slot in EVALUATE:
            if (slot, at.isoformat()[:16]) in clean:
                continue
        elif slot == "F1":
            seen = state.get("f1_observed", {}).get(at.isoformat())
            if seen and at <= datetime.fromisoformat(seen) < at + MIN:
                continue
        elif state["audit"].get((at-MIN).strftime("%Y-%m-%d %H:%M"), "missed") not in BAD:
            continue
        yield at, slot


def spot_frame(feed, at):
    prior = feed.prior
    if feed.history_error or prior is None or prior.empty:
        raise ValueError("unverified seed")
    prior = prior[prior.timestamp < pd.Timestamp(at.date())].tail(45000)
    if prior.empty or get_next_trading_day(prior.timestamp.iloc[-1].date()) != at.date() or (
            prior.timestamp.iloc[-1].strftime("%H:%M") != "15:29"):
        raise ValueError("missing prior close")
    stream = feed.stream()
    start = at.replace(hour=9, minute=15)
    with stream.lock:
        bars = stream.closed.get(SPOT, {}).copy()
    rows = [(t, *bars[t][:5]) for t in (start+i*MIN for i in range((at-start)//MIN))]
    frame = pd.concat([prior, pd.DataFrame(rows, columns=COLUMNS)], ignore_index=True) if rows else prior.copy()
    frame.attrs["confirmed"] = {r[0] for r in rows}
    return frame


class Grid(CandleFeed):
    def __init__(self, stream, at, slot):
        self.vwap = slot in ("p1", "p4")
        self.source, self.at = stream, at
        self.book, self.scan, self.depth = "E", None, None

    def chain(self, date, strikes, side, rank, start, end, **kwargs):
        if end != self.at-MIN or date != self.at.date():
            raise ValueError("wrong signal time")
        expiries = [k for k, d in contracts._EXP_MAP_CACHE.get("NIFTY", [])
                    if 0 <= (d-date).days <= 35]
        expiry = expiries[rank-1]
        lookup = contracts._LOOKUP_CACHE["NIFTY"]
        out = {}
        for k in strikes:
            c = lookup[expiry, side, int(k)]
            token = str(c["token"])
            with self.source.lock:
                bars = self.source.closed.get(token, {})
                last = bars[end]
                total = self.source.totals.get(token, {}).get(end)
                snapshot = bars.copy() if self.vwap else {end:last}
            rows = [(t, *bar) for t, bar in snapshot.items() if start <= t <= end]
            if pd.isna(last[5]) or any(r[5] <= 0 or r[5] % int(c["lotsize"]) for r in rows):
                raise ValueError("unverified volume or OI")
            if self.vwap and sum(r[5] for r in rows) != total:
                raise ValueError("unverified VWAP")
            df = pd.DataFrame(sorted(rows), columns=COLUMNS+["oi"]).set_index("timestamp")
            out[k] = df, c["symbol"], "cached replay", dict(c)
        self.scan = dict(received=len(out), liquid=0, reason="no eligible strike")
        return out


class HistoryRepair:
    """One low-priority read per attempt, retaining only verified results for this shift."""
    def __init__(self, owner, clock):
        self.owner, self.clock = owner, clock
        self.rows = {}
        self.next_read = datetime.min
        self.reads = 0

    def fetch(self, token, start, end):
        key = token,start,end
        if key in self.rows:
            return self.rows[key]
        now = self.clock()
        owner = self.owner
        if (not owner.primary or owner.stop.is_set() or owner.transferring()
                or now < max(self.next_read,end+2*MIN) or now.date()!=end.date()
                or now.minute%5==0 or not 3<=now.second<50
                or owner.futures.lagging or owner.futures.job is not None
                or owner.engine.jobs or owner.engine.offers):
            raise ValueError("history repair deferred")
        self.next_read = now+timedelta(seconds=10)
        self.reads += 1
        try:
            data = owner.primary.expired_option_history(token,start,end)
        except Exception as exc:
            # Never include network payloads in the archived diagnostics.
            raise ValueError("history retry failed: "+type(exc).__name__) from None
        if end not in data or any(not start<=t<=end for t in data):
            raise ValueError("incomplete historical response")
        self.rows[key] = data
        return data


class Growth(Feed):
    def __init__(self, source, at, nifty):
        super().__init__(SimpleNamespace(getCandleData=None),
                         SimpleNamespace(minutes=None, subscribe=lambda _: None))
        self.source, self.at = source, at
        if nifty not in source.chains:
            raise ValueError("no cached universe")
        self.chains = {nifty: dict(source.chains[nifty])}
        self.fallback = self.repair = None

    def expired(self, end):
        return False

    def candles(self, token, start, end, exchange="NFO"):
        if end != self.at-MIN:
            raise ValueError("wrong signal time")
        tape = self.source.tape
        if exchange == "NSE":
            data = self.source.prefix.get((token, start), {}).copy()
            data = {t: row for t, row in data.items() if start <= t <= end}
            left = max(data)+MIN if data else self.at.replace(hour=9, minute=15)
            if tape and left <= end:
                for t, *row in tape.stream.lookup(token, left, end) or ():
                    data[t] = tuple(row)
            if token == SPOT and self.fallback and (end not in data or len(data)<3000 or
                    sum(t.date()==end.date() for t in data)!=(end.hour*60+end.minute-554)):
                frame = spot_frame(self.fallback, self.at)
                return {t:tuple(values) for t,*values in frame[COLUMNS].itertuples(index=False,name=None)
                        if start<=t<=end}
            return data
        # Reuse the same exact completed window that the scanner already read.
        # Replaying the strike ranking must not spend every retry on earlier strikes.
        cached = getattr(self.source, "cache", {}).get((exchange,token,start,end))
        if cached and end in cached and cached[end][4]>0:
            return {t:bar for t,bar in cached.items() if start<=t<=end}
        lot = tape.lots.get(token) if tape else None
        rows = tape.stream.lookup(token, start, end) if lot else None
        if rows:
            return {t: (o,h,l,c,float(v)/lot) for t,o,h,l,c,v in rows}
        if self.repair:
            return self.repair.fetch(token,start,end)
        raise ValueError("missing option interval")


def recover(owner, at, slot):
    if slot in EVALUATE or slot == "F1":
        feed = owner.trader.feed
        frame = spot_frame(feed, at)
        if slot == "F1":
            # Entry/reversal signal only. The existing F1 cursor owns stops and exits.
            spot = frame.tail(30000).set_index("timestamp")
            prev = spot.index[-1]-4*MIN
            if prev not in _bars(spot, 5).index:
                raise ValueError("incomplete 5m")
            if prev.minute % 15 != 10:
                return ""
            sig = compute_futures_15m_indicators(_bars(spot, 15).reset_index())
            direction = sig.set_index("timestamp").at[prev-10*MIN, "signal"]
            return {1:"LONG", -1:"SHORT", 0:""}[int(direction)]
        grid = Grid(feed.stream(), at, slot)
        signal = EVALUATE[slot](grid, frame, at.date(), at, signal_only=True, max_entry_lag_mins=1)
        if "unavailable" in getattr(grid, "spot_reason", "").lower():
            raise ValueError(grid.spot_reason)
        if grid.scan and grid.scan.get("oi_missing"):
            raise ValueError("missing OI")
    else:
        history = Growth(owner.engine.feed, at, slot=="NIFTY")
        history.fallback = owner.trader.feed
        history.repair = getattr(owner, "signal_history", None)
        signal = history._scan(at-MIN, slot)
    return signal["symbol"] if signal else ""


class Recovery:
    def __init__(self, since, path=LOG):
        self.path, self.since = path, since
        self.latest = {(r["at"],r["slot"]): r for r in read_rows(path) if "at" in r and "slot" in r}

    def tick(self, owner, now):
        scans = read_rows(self.path.with_name("paper_scans.jsonl"))
        for at, slot in pending(now, self.since, scans, owner.state):
            key = at.isoformat(), slot
            old = self.latest.get(key)
            if old and (old["status"] != "unverified" or old["attempt"] >= 5 or
                        now < datetime.fromisoformat(old["checked"])+timedelta(seconds=10*2**(old["attempt"]-1))):
                continue
            row = dict(at=key[0], slot=slot, checked=now.isoformat(), execution="expired",
                       attempt=1 if not old else old["attempt"]+1)
            repair = getattr(owner, "signal_history", None)
            before = repair.reads if repair else 0
            try:
                signal = recover(owner, at, slot)
                row.update(status="signal" if signal else "no signal", signal=signal)
            except Exception as exc:
                row.update(status="unverified", error=type(exc).__name__+" "+str(exc)[:80])
            row["history_reads"] = (repair.reads-before) if repair else 0
            with self.path.open("a", encoding="utf8") as f:
                f.write(json.dumps(row)+"\n")
            self.latest[key] = row
            return  # bound work per wakeup


def watch(owner, clock):
    now = clock()
    since = now.replace(hour=9,minute=15,second=0,microsecond=0)
    if owner.trader.receipt.get("previous") and owner.trader.receipt.get("since"):
        since = datetime.fromisoformat(owner.trader.receipt["since"]).replace(second=0,microsecond=0)
    owner.signal_history = HistoryRepair(owner, clock)
    worker = Recovery(since)
    warned = False
    while not owner.stop.wait(2):
        try:
            now = clock()
            if 3 <= now.second < 55 and not owner.transferring():
                worker.tick(owner, now)
        except Exception as exc:
            if not warned:
                print("[Signal recovery] diagnostic unavailable", type(exc).__name__)
                warned = True


def report(day, path=LOG):
    latest = {(r.get("at"),r.get("slot")):r for r in read_rows(path)
              if str(r.get("at"))[:10]==str(day)}
    if not latest:
        return ""
    counts = [sum(r.get("status")==s for r in latest.values())
              for s in ("signal","no signal","unverified")]
    lines = [f"🔍 Late checks · signals {counts[0]} · no signal {counts[1]} · unknown {counts[2]}",
             "Diagnostics only · no late orders"]
    for (at,slot),row in sorted(latest.items()):
        if row.get("status")=="signal":
            lines.append(f"{at[11:16]} {slot} · {row['signal']}")
    return "\n".join(lines[:12])
