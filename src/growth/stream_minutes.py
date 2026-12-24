"""Exchange-time candles from Snap Quote and index LTP packets. No price synthesis."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta, time
from threading import Lock
import struct

SPOT = "99926000"
BANK = "99926009"
INDICES = (SPOT, BANK)
MIN = timedelta(minutes=1)


class StreamMinutes:
    """Seal only on the next minute. Session history survives only within one connection."""
    def __init__(self, *, snap_units=False):
        # Only the unified owner uses the exact same SNAP packets as Final E.
        self.snap_units = snap_units
        self.lots = {}
        self.lock = Lock()
        self.stats = Counter()
        self.latest_minute = {}
        self.reset()

    def reset(self):
        with self.lock:
            self.current = {}
            self.latest_minute.clear()
            self.closed = defaultdict(dict)
            self.scale = {}
            self.rejected = set()
            self.generation = getattr(self, "generation", -1) + 1

    def packet(self, raw, now, tz):
        """Accept index LTP or option SNAP. Exchange timestamps are milliseconds."""
        if len(raw) < 51:
            return
        token = raw[2:27].split(b"\0",1)[0].decode("ascii")
        index = raw[:2] == bytes((1,1)) and token in INDICES
        if not index and (raw[:2] != bytes((3,2)) or len(raw) < 347 or token in INDICES):
            return
        def stamp(n):
            return datetime.fromtimestamp(n/1000 if n > 10**11 else n,tz).replace(tzinfo=None)
        ts = stamp(struct.unpack_from("<q",raw,35)[0])
        price = struct.unpack_from("<q",raw,43)[0]/100
        if not 0 <= (now-ts).total_seconds() <= 3 or not time(9,15) <= ts.time() < time(15,30):
            return
        if index:
            if price > 0:
                self.observe(token,ts,price,0,ts,None)
                return token
        else:
            last, oi = struct.unpack_from("<qq",raw,123)
            if last > 0:
                self.observe(token,ts,price,struct.unpack_from("<q",raw,67)[0],stamp(last),oi)

    def observe(self, token, ts, price, total, trade, oi):
        minute = ts.replace(second=0,microsecond=0)
        index = token in INDICES
        if price <= 0 or total < 0 or trade > ts:
            return
        with self.lock:
            prev = self.current.get(token)
            if prev and ts < prev["stamp"]:
                self.stats["out_of_order"] += 1
                prev["valid"] = False
                return
            new = not prev or prev["minute"] != minute
            gap = not prev or (ts-prev["stamp"]).total_seconds() > 5 or total < prev["total"]
            if new:
                # A late prior-minute print makes the previous close and volume ambiguous.
                late = prev and trade < minute and total != prev["total"]
                if prev and not gap and not late and prev["valid"] and prev["prices"] and prev["minute"]+MIN == minute:
                    volume = prev["total"]-prev["base"]
                    if index or volume > 0:
                        if index and token not in self.rejected:
                            self.scale[token] = 1  # indices have no volume conversion
                        lot = self.lots.get(token)
                        if (self.snap_units and not index and lot and token not in self.rejected
                                and token not in self.scale and not volume % lot and not prev["base"] % lot
                                and not prev["total"] % lot):
                            # Unified SNAP uses units. Reject fractional lots again on read.
                            self.scale[token] = 1
                            self.stats["snap_units"] += 1
                        self.closed[token][prev["minute"]] = (*prev["prices"],volume,prev["oi"])
                        kind = "spot" if index else "option"
                        self.stats[kind] += 1
                        self.latest_minute[kind] = prev["minute"]
                elif prev:
                    self.stats["discarded"] += 1
                row = dict(minute=minute,base=prev["total"] if prev else total,
                           prices=None,valid=not gap and not late)
                if (self.snap_units and not prev and minute.time()==time(9,15)
                        and (ts-minute).total_seconds() <= 5 and trade >= minute):
                    row.update(base=0,valid=True)
                self.current[token] = row
            else:
                row = prev
                if gap:
                    row["valid"] = False
                if not index and trade < minute and total != prev["total"]:
                    row["valid"] = False
            if trade >= minute:
                bars = row["prices"]
                row["prices"] = (bars[0],max(bars[1],price),min(bars[2],price),price) if bars else (price,)*4
            row.update(stamp=ts,total=total,oi=oi)

    def reconcile(self, token, samples, lot):
        """Use only overlapping completed broker candles. Infer units per token, never guess."""
        with self.lock:
            for ts,close,volume,*ohl in reversed(samples):
                bar = self.closed.get(token,{}).get(ts)
                if not bar:
                    continue
                factor = 1 if token in INDICES else next(
                    (x for x in (1,lot) if volume > 0 and bar[4]*x == volume),None)
                # Snapshots can miss extremes. A range disagreement is reported
                # separately and the historical prefix replaces the sampled bar.
                if ohl and any(abs(a-b)>.001 for a,b in zip(ohl[0],bar[:3])):
                    self.stats["ohl_drift"] += 1
                if abs(close-bar[3]) > .001 or not factor:
                    self.scale.pop(token,None)
                    self.rejected.add(token)
                    self.stats["mismatch"] += 1
                    return
                self.scale[token] = factor
                self.rejected.discard(token)
                self.stats["verified"] += 1
                return

    def current_bar(self, token, minute):
        """Partial candle for F1 opening price only. Never used for signals."""
        with self.lock:
            row = self.current.get(token)
            if (not row or not row["valid"] or row["minute"] != minute
                    or not row["prices"] or token not in self.scale):
                return None
            units = (row["total"]-row["base"])*self.scale[token]
            if token not in INDICES and (units <= 0 or units % self.lots.get(token,1)):
                return None
            return (*row["prices"], units)

    def center(self, token, now):
        with self.lock:
            row = self.current.get(token)
            if row and row["prices"] and 0 <= (now-row["stamp"]).total_seconds() <= 5:
                return row["prices"][3]

    def overlap(self, token, before):
        with self.lock:
            return next((t for t in reversed(self.closed.get(token,{})) if t<=before), None)

    def lookup(self, token, start, end):
        with self.lock:
            scale = self.scale.get(token)
            if not scale or start > end or start.date() != end.date():
                return None
            records = self.closed.get(token,{})
            rows = []
            while start <= end:
                bar = records.get(start)
                if not bar:
                    return None
                rows.append([start,*bar[:4],bar[4]*scale])
                start += MIN
            return rows

    def signal(self, token, minute):
        with self.lock:
            return self.closed.get(token,{}).get(minute) if token in self.scale else None

    def summary(self):
        with self.lock:
            return dict(self.stats,calibrated=len(self.scale),spot_ready=SPOT in self.scale,bank_ready=BANK in self.scale,
                        last={k:v.strftime("%H:%M") for k,v in self.latest_minute.items()},
                        reconnects=self.generation)
