"""Held-option recovery. No orders, fills, chain selection or spot signals."""
from datetime import timedelta
from time import monotonic

import pandas as pd

from src.data.real_option_feed import is_liquid_real_bar
from src.strategies.portfolio_core import step_option_position_on_bars

MIN = timedelta(minutes=1)
FIELDS = ("trail_armed", "peak_p", "last_checked_ts", "last_session_day",
          "hold_days_elapsed", "entry_bar_evaluated")


class HeldBars:
    """Reader adds sealed history. Only the position owner advances stops."""

    def __init__(self, stream):
        self.stream = stream
        self.recovered = {}
        self.checked = {}
        self.version = 0
        self.next_oi = {}
        self.opening = {}
        self.exchange_read = None
        self.retry = {}

    def bounds(self, pos, now):
        first = now.replace(hour=9, minute=15, second=0, microsecond=0)
        anchor = pos.get("exit_gap_anchor") if pos.get("exit_gap_day")==str(now.date()) else None
        cursor = (anchor or pos).get("last_checked_ts") or pos["entry_time"]
        start = max(first, pd.Timestamp(cursor).floor("min").to_pydatetime()+MIN,
                    pd.Timestamp(pos["entry_time"]).floor("min").to_pydatetime()+MIN)
        end = min(now.replace(second=0,microsecond=0)-MIN,first+374*MIN)
        # A runner ending at 15:30 may never see the final sealed candle.
        # Keep that session separate from today's range across holidays.
        prior = pd.Timestamp(cursor).floor("min").to_pydatetime()+MIN
        if prior.date()<first.date() and prior.hour*60+prior.minute<930:
            from src.utils.market_calendar import get_next_trading_day
            if get_next_trading_day(prior.date())==first.date():
                yield max(prior,prior.replace(hour=9,minute=15)),prior.replace(hour=15,minute=29)
        if start<=end:
            yield start,end

    def rows(self, token, start, end):
        with self.stream.lock:
            stored = self.stream.closed.get(token,{})
            return {t:stored.get(t,self.recovered.get((token,t))) for t in
                    (start+i*MIN for i in range((end-start)//MIN+1))}

    def inactive(self, token, start, end):
        """Classify only confirmed zero turnover. Never emit a candle or price."""
        with self.stream.lock:
            if not self.stream.live or token in self.stream.rejected:
                return set()
            quiet = {t for t in self.stream.inactive_minutes.get(token,()) if start<=t<=end}
            stored = self.stream.closed.get(token,{})
            totals = self.stream.totals.get(token,{})
            # Two sealed WS bars bracket the hole. Subtract the later
            # minute's own traded quantity from its end-of-minute total.
            stamps = sorted(t for t in stored if t.date()==start.date() and t in totals)
            for left,right in zip(stamps,stamps[1:]):
                if left>=end or right<=start or right-left<=MIN:
                    continue
                qty=stored[right][4]
                if qty>0 and totals[left]>0 and totals[right]-qty==totals[left]:
                    span=range(1,(right-left)//MIN)
                    times=[left+i*MIN for i in span]
                    if not any(t in stored or (token,t) in self.recovered for t in times):
                        quiet.update(times)
            return quiet

    def wide_oi(self, token, times, fetch):
        from src.data.history_gate import history
        if not times or fetch is None or monotonic()<self.next_oi.get(token,0):
            return {}
        self.next_oi[token]=monotonic()+60
        params=dict(exchange="NFO",symboltoken=token,interval="ONE_MINUTE",
                    fromdate=times[0].strftime("%Y-%m-%d %H:%M"),
                    todate=times[-1].strftime("%Y-%m-%d %H:%M"))
        try:
            res=history.read(fetch,params,attempts=1,deadline=monotonic()+2.5)
            if res and res.get("status"):
                values={}
                for item in res["data"]:
                    ts=pd.Timestamp(item["time"])
                    if ts.tzinfo:ts=ts.tz_convert("Asia/Kolkata").tz_localize(None)
                    if ts in times:
                        if ts in values:return {}
                        values[ts]=float(item["oi"])
                if len(values)==len(times):self.next_oi.pop(token,None)
                return values
        except Exception as exc:
            print("[Held] OI unavailable",token,type(exc).__name__)
        return {}

    def repair(self, pos, now, download, fetch_oi=None):
        """One bounded fetch for all holes. Historical NFO volume is in lots."""
        token = str(pos["contract"]["token"])
        lot = int(pos["lot_size"])
        missing = 0
        first=now.replace(hour=9,minute=15,second=0,microsecond=0)
        if (now>=first+MIN and pd.Timestamp(pos["entry_time"]).date()<now.date()
                and (token,first) not in self.opening):
            # A sampled WS minute can miss the first print even when marked valid.
            try:
                raw=download(token,first,first,"NFO",monotonic()+2.5)
            except (ConnectionError, TimeoutError, OSError, ValueError) as exc:
                print("[Held] Opening read deferred",token,type(exc).__name__)
                raw={}
            if first in raw and raw[first][4]>0:
                o,h,l,c,_=raw[first]
                if 0<l<=min(o,c)<=max(o,c)<=h:
                    self.opening[token,first]=(first,o,l,h)
                    print("[Held] Verified opening range", token, first, o,l,h)
                else:
                    missing+=1
            else:
                missing+=1
        # A failed prior session request must not starve live gap repair.
        for start,end in reversed(list(self.bounds(pos,now))):
            missing += self.repair_span(token,lot,start,end,download,fetch_oi)
        return missing

    def repair_span(self,token,lot,start,end,download,fetch_oi):
        holes = [t for t,r in self.rows(token,start,end).items() if r is None]
        if not holes:
            return 0
        # Save independent, liquid exchange minutes before a slower request.
        # Leave wide bars for history + OI verification. Never infer zero ticks.
        if self.exchange_read:
            exchange = self.exchange_read(token,holes[0],holes[-1])
            updates = {}
            for t in holes:
                if t not in exchange:
                    continue
                o,h,l,c,v = exchange[t]
                row = dict(open=o,high=h,low=l,close=c,volume=v*lot,oi=0)
                if float(v).is_integer() and is_liquid_real_bar(row,min_volume=lot):
                    updates[token,t] = tuple(row.values())
            if updates:
                with self.stream.lock:
                    self.recovered.update(updates)
                    self.version += 1
                holes = [t for t in holes if (token,t) not in updates]
                if not holes:
                    return 0
        quiet = self.inactive(token,start,end)
        holes = [t for t in holes if t not in quiet]
        if not holes:
            return 0
        # A persistent historical gap must not monopolize the shared
        # backup or delay retrieval of a newly sealed minute. Local WS
        # evidence is still considered on every pass, even during backoff.
        tick = monotonic()
        due = [t for t in holes if self.retry.get((token,t),(0,0))[0]<=tick]
        if not due:
            return len(holes)
        for t in due:
            _, delay = self.retry.get((token,t),(0,0))
            delay = min(300,max(15,delay*2))
            self.retry[token,t] = tick+delay,delay
        raw = download(token,due[0],due[-1],"NFO",monotonic()+2.5)
        wide=[t for t in holes if t in raw and raw[t][1]-raw[t][2]>.25*max(1.,raw[t][3])]
        for t in wide:
            self.retry.pop((token,t),None)  # OI has its own cooldown.
        oi=self.wide_oi(token,wide,fetch_oi)
        backup=getattr(self,"backup",None)
        if backup and wide:
            limit=monotonic()+2.
            for t in wide:
                if t not in oi and monotonic()<limit:
                    value=backup.oi(token,t,limit)
                    if value is not None:oi[t]=value
        updates = {}
        for t in holes:
            if t not in raw:
                continue
            o,h,l,c,v = raw[t]
            if not float(v).is_integer() or not 0<l<=min(o,c)<=max(o,c)<=h:
                continue
            row = dict(open=o,high=h,low=l,close=c,volume=v*lot,oi=oi.get(t,0))
            # Standard no-OI liquidity and range guard. Never invent OI.
            if is_liquid_real_bar(row,min_volume=lot,allow_zero_oi=True):
                updates[token,t] = tuple(row.values())
        with self.stream.lock:
            if updates:
                self.recovered.update(updates)
                for key in updates:
                    self.retry.pop(key,None)
                self.version += 1
        if updates:
            print("[Held] Recovered",token,len(updates),"completed minutes",holes[0],holes[-1])
        remaining = [t for t in holes if (token,t) not in updates]
        if remaining:
            t = remaining[0]
            reason = "absent" if t not in raw else "volume" if raw[t][4]<=0 else "OHLC/OI/liquidity"
            print("[Held] Unresolved",token,t,reason,len(remaining))
        return len(remaining)

    def advance(self, pos, now):
        """Replay from before the earliest hole, even if newer WS bars arrived first."""
        token = str(pos["contract"]["token"])
        spans = list(self.bounds(pos,now))
        if not spans:
            return False
        key = (token,pos["entry_time"],pos.get("slot_key"))
        with self.stream.lock:
            sealed = self.stream.closed.get(token,{})
            version = (spans[-1][1],self.version,len(sealed))
        if self.checked.get(key)==version:
            return False
        rows = {t:r for start,end in spans for t,r in self.rows(token,start,end).items()}
        quiet = set()
        if None in rows.values():
            for start,end in spans:
                quiet.update(self.inactive(token,start,end))
        gap = any(row is None and ts not in quiet for ts,row in rows.items())
        anchor = pos.get("exit_gap_anchor") if pos.get("exit_gap_day")==str(now.date()) else None
        work = dict(pos)
        if anchor:
            for field in FIELDS:
                work.pop(field,None)
            work.update(anchor)
        elif gap:
            anchor = {k:pos[k] for k in FIELDS if k in pos}
        bars = [(ts,*row) for ts,row in rows.items() if row is not None]
        if not bars:
            self.checked[key]=version
            return False
        frame = pd.DataFrame(bars,columns=["timestamp","open","high","low","close","volume","oi"])
        closed = step_option_position_on_bars(work,frame,now.date())
        before = dict(pos)
        for field in FIELDS:
            if field in work:
                pos[field] = work[field]
        if gap:
            pos["exit_gap_anchor"] = anchor
            pos["exit_gap_day"] = str(now.date())
        else:
            pos.pop("exit_gap_anchor",None)
            pos.pop("exit_gap_day",None)
        if closed:
            # A historical crossing establishes intent only. The owner must
            # obtain a new executable book; never use a historical fill.
            pos["pending_exit"] = dict(reason=closed["exit_reason"],reference=None,
                                       triggered_at=now.isoformat(),
                                       candle=closed["date"]+" "+closed["exit_time"])
            print("[Held] Exit intent",token,closed["exit_time"],"observed",now)
        self.checked[key]=version
        return before!=pos
