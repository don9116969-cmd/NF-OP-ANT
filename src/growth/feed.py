"""Read-only SmartAPI histories. Never reconstruct missing prices."""
from datetime import datetime, timedelta
from itertools import groupby
from pathlib import Path
import time
from math import isfinite

import pandas as pd

from src.data.real_option_feed import ensure_scrip_master, SCRIP_MASTER_PATH
from src.strategies.nifty_cond60 import signals
from src.utils.market_calendar import get_next_trading_day
from . import model as gm
from src.data.history_gate import history, purpose
from src.data.paper_depth import ist_now
from .tape import Tape
from .stream_minutes import StreamMinutes

MIN = timedelta(minutes=1)


def minute(t):
    return t.hour * 60 + t.minute - 555


def universe(day, nifty):
    name = "NIFTY" if nifty else "BANKNIFTY"
    rows = ensure_scrip_master(max_age_hours=16, name=name)
    if time.time() - Path(SCRIP_MASTER_PATH).stat().st_mtime > 16*3600:
        raise ValueError("old master")
    chain = {}
    for r in rows:
        expiry = datetime.strptime(r["expiry"], "%d%b%Y").date()
        if expiry >= day and r["exch_seg"] == "NFO":
            key = int(float(r["strike"])/100), r["symbol"][-2:]
            chain.setdefault(expiry, {})[key] = (str(r["token"]),int(r["lotsize"]),r["symbol"])
    expiry = sorted(chain)[int(nifty)]
    dte = (expiry-day).days
    if not (5<=dte<=21 if nifty else 1<=dte<=10 and get_next_trading_day(day)<=expiry):
        return {}
    return {key:(*v,expiry.isoformat()) for key,v in chain[expiry].items()}


class Feed:
    def __init__(self,api,depth):
        self.fetch = api.getCandleData
        self.backup = None
        from threading import Lock
        self._sealed_lock = Lock()
        self._sealed = {}
        self._sealed_day = None
        self.depth = depth
        self.deadline = None
        self.cache = {}
        self.nifty_cache = {}
        self.chains = {}
        self.prefix = {}
        self.anchors = {}
        self.warm_attempt = {}
        self.next_bank_probe = 0.
        self.scan_request = None
        self.tape = Tape(depth,self.download) if isinstance(depth.minutes,StreamMinutes) else None

    def candles(self, token, start, end, exchange="NFO"):
        key = (exchange,token,start,end)
        if key in self.cache:
            return self.cache[key]
        if self.tape:
            if exchange=="NSE":
                # Session prefixes are immutable. A late first scan or shift
                # change needs a single backfill, then only the new tail.
                prefix = self.prefix.setdefault((token,start),{})
                left = max(prefix)+MIN if prefix else start
                if left<=end:
                    rows = self.tape.read(token,left,end,exchange,self.deadline)
                    today = max(left,end.replace(hour=9,minute=15))
                    if any(today+i*MIN not in rows for i in range(minute(end)-minute(today)+1)):
                        raise ValueError("incomplete spot interval")
                    if not prefix and (len(rows)<(3000 if token=="99926000" else 375)
                                       or get_next_trading_day(max(t.date() for t in rows
                                           if t.date()<end.date()))!=end.date()):
                        raise ValueError("incomplete prior history")
                    if not prefix:
                        prior = max(t.date() for t in rows if t.date()<end.date())
                        if sum(t.date()==prior for t in rows)!=375:
                            raise ValueError("incomplete prior session")
                    prefix.update(rows)
                return {t:r for t,r in prefix.items() if t<=end}
            ordered = self.tape.read(token,start,end,exchange,self.deadline)
        else:
            ordered = self.download(token,start,end,exchange,self.deadline)
        if end in ordered and ordered[end][4]>0 and exchange=="NFO":
            self.cache = {k:v for k,v in self.cache.items() if k[-1]>=end-MIN}
            self.cache[key] = ordered
        return ordered

    def download(self, token, start, end, exchange, deadline):
        # Only cache independently observed, completed Angel history. Never
        # reuse a forming minute, an order book, or an incomplete range.
        token = str(token)
        boundary = ist_now().replace(second=0,microsecond=0)
        if (not self.tape or not self.tape.stream.snap_units or start.date()!=boundary.date()
                or start>end or end.date()!=boundary.date()):
            return self._download(token,start,end,exchange,deadline)
        key = exchange,token
        with self._sealed_lock:
            if self._sealed_day!=boundary.date():
                self._sealed.clear()
                self._sealed_day=boundary.date()
            known=self._sealed.get(key,{})
            cached={t:r for t,r in known.items() if start<=t<=end}
        if deadline is not None and time.monotonic()>=deadline:
            raise TimeoutError("history deadline")
        owner=getattr(getattr(self.tape,"depth",None),"depth",None)
        reader=getattr(owner,"upstox",None)
        if exchange=="NFO" and reader and end<boundary:
            exchange_rows=reader.sealed(token,start,end)
            if (isinstance(exchange_rows,dict) and len(exchange_rows)==(end-start)//MIN+1
                    and all(start+i*MIN in exchange_rows for i in range(len(exchange_rows)))
                    and all(exchange_rows[t]==r for t,r in cached.items())):
                self.tape.stats["exchange_hits"]+=1
                return dict(sorted(exchange_rows.items()))
        if len(cached)==(end-start)//MIN+1:
            self.tape.stats["history_hits"]+=1
            return dict(sorted(cached.items()))
        left,right=start,end
        while left in cached:
            left+=MIN
        while right in cached:
            right-=MIN
        # One contiguous request even if multiple gaps are present.
        fresh=self._download(token,left,right,exchange,deadline)
        for t,r in fresh.items():
            if t in cached and cached[t]!=r:
                with self._sealed_lock:
                    self._sealed.pop(key,None)
                raise ValueError("conflicting history")
        # An optional secondary source must revalidate against the live feed.
        if self.backup is None:
            with self._sealed_lock:
                if self._sealed_day==boundary.date():
                    self._sealed.setdefault(key,{}).update({t:r for t,r in fresh.items() if t<boundary and (exchange!="NFO" or r[4]>0)})
        return dict(sorted({**cached,**fresh}.items()))

    def _download(self,token,start,end,exchange,deadline):
        if self.backup is None:
            return self._angel(token,start,end,exchange,deadline)
        limit = deadline if deadline is not None else time.monotonic()+2.5
        try:
            primary = self._angel(token,start,end,exchange,limit)
        except ValueError:
            raise  # Malformed primary responses require investigation.
        except Exception:
            repaired = self.backup.repair(token,start,end,exchange,limit,{})
            if repaired:
                return repaired
            raise
        return self.backup.repair(token,start,end,exchange,limit,primary)

    def _angel(self, token, start, end, exchange, deadline):
        payload = dict(exchange=exchange,symboltoken=str(token),interval="ONE_MINUTE",
                       fromdate=start.strftime("%Y-%m-%d %H:%M"),todate=end.strftime("%Y-%m-%d %H:%M"))
        # A cooldown must not park the serial option worker while healthy
        # contracts already have usable WebSocket bars.
        if deadline is None:
            deadline = time.monotonic()+2.5
        try:
            result = history.read(self.fetch,payload,deadline=deadline,attempts=1)
        except Exception as exc:
            # Never print broker exception bodies, headers or credentials.
            print("[Candle failure]",exchange,token,start,end,type(exc).__name__)
            raise
        if not result or not result.get("status"):
            raise ConnectionError("candle feed")
        bars = {}
        for row in result.get("data") or []:
            t = datetime.fromisoformat(row[0]).replace(tzinfo=None)
            if start<=t<=end and 0<=minute(t)<375:
                o,h,l,c,v = map(float,row[1:6])
                if not all(map(isfinite,(o,h,l,c,v))) or t in bars or not 0<l<=min(o,c)<=max(o,c)<=h or not v>=0:
                    raise ValueError("invalid candle")
                bars[t] = (o,h,l,c,v)
        return dict(sorted(bars.items()))

    @purpose("warmup",2)
    def prepare(self, now, held):
        # Seed before the first signal of each shift. Never use a forming bar.
        if 331<=minute(now)<=358:
            self.next_bank_probe = time.monotonic()+30
        end = now.replace(second=0,microsecond=0)-2*MIN
        for token,days in (("99926000",25),("99926009",8)):
            if days==25 and minute(now)>285:
                continue  # No further Cond60 decisions this session.
            if minute(end)<0 or (days==8 and (now.hour<13 or not self.chains.get(False))):
                continue
            start = end.replace(hour=9,minute=15)-timedelta(days=days)
            if not self.prefix.get((token,start)):
                self.tape.next_probe = time.monotonic()+60
                self.deadline = time.monotonic()+1
                try:
                    self.candles(token,start,end,"NSE")
                except Exception as exc:
                    print("Prefix deferred",token,type(exc).__name__)
                finally:
                    self.deadline = None
                return
        if 331<=minute(now)<=358 and self.chains.get(False):
            self.prepare_bank(now,end)
            return
        # Unified SNAP already carries traded units. Avoid speculative REST
        # calibration across unheld strikes. Bank anchor warmup above is required.
        if not self.tape.stream.snap_units:
            self.tape.probe(now,held)
        else:
            self.tape.next_probe = time.monotonic()+60

    def prepare_bank(self,now,end):
        """One bounded background read, well away from the next decision."""
        chain = self.chains.get(False)
        if not chain or not 331<=minute(now)<=358:
            return False
        bank = "99926009"
        opening = now.replace(hour=9,minute=15,second=0,microsecond=0)
        start = opening-timedelta(days=8)
        prefix = self.prefix.get((bank,start))
        if not prefix:
            return False
        self.next_bank_probe = time.monotonic()+30
        self.deadline = time.monotonic()+1
        try:
            # Avoid backfilling the whole afternoon at the signal boundary.
            if max(prefix)<end-3*MIN:
                self.candles(bank,start,end,"NSE")
                return True
            center = self.tape.stream.center(bank,now) or prefix[max(prefix)][3]
            atm = round(center/100)*100
            target = opening+359*MIN
            left,right = target-60*MIN,target-30*MIN
            # Buffer's 14:14 and 14:44 quotes are immutable by now. Calibrate
            # nearby wings for E4 as well, without predicting the final side.
            for offset in sorted(range(-800,801,100),key=abs):
                for side in ("PE","CE"):
                    row = chain.get((atm+offset,side))
                    if not row:
                        continue
                    token,lot = row[:2]
                    if time.monotonic()<self.warm_attempt.get(token,0):
                        continue
                    if self.tape.stream.signal(token,end) and (abs(offset)>100 or (token,target) in self.anchors or
                            (self.tape.stream.signal(token,left) and self.tape.stream.signal(token,right))):
                        continue
                    # Far strikes have no historical confirmation requirement.
                    # Don't spend API calls on them without a usable WS overlap.
                    if abs(offset)>100 and not self.tape.stream.overlap(token,end):
                        continue
                    # A timed-out read must not suppress calibration for the rest
                    # of the afternoon. Rotate to a different strike on the next try.
                    self.warm_attempt[token] = time.monotonic()+90
                    self.tape.watch(token,lot)
                    bars = self.tape.repair(token,left,end,"NFO",self.deadline)
                    if all(t in bars and bars[t][4]>0 and bars[t][4].is_integer() for t in (left,right)):
                        self.anchors[token,target] = {t:bars[t] for t in (left,right)}
                        if self.tape.stream.signal(token,end):
                            self.warm_attempt[token] = time.monotonic()+1200
                    return True
        except Exception as exc:
            print("[Bank warmup deferred]",type(exc).__name__)
            return True
        finally:
            self.deadline = None
        return True

    def nifty(self,end):
        if end in self.nifty_cache:
            return self.nifty_cache[end]
        data = self.candles("99926000",end.replace(hour=9,minute=15)-timedelta(days=25),end,"NSE")
        if (end not in data or len(data)<3000 or
                sum(t.date()==end.date() for t in data)!=minute(end)+1):
            raise ValueError("missing NIFTY history")
        frame = pd.DataFrame([(t,r[3]) for t,r in data.items()],columns=["timestamp","close"])
        computed = signals(frame,pd.Timestamp(end+MIN))
        self.nifty_cache = {end:computed}
        return computed

    @purpose("growth_scan")
    def scan(self,end,slot):
        # Only this serial history worker owns the deadline. Never hold the
        # live exit monitor while waiting for a retry.
        self.deadline = time.monotonic() + (end+2*MIN-ist_now()).total_seconds()
        self.scan_request = "spot"
        try:
            candidate = self._scan(end,slot)
            print("[Scan]",slot,end,candidate["symbol"] if candidate else "no setup",
                  "remaining",round(self.deadline-time.monotonic(),2))
            return candidate
        except Exception as exc:
            print("[Scan failure]",slot,end,self.scan_request,type(exc).__name__,
                  "remaining",round(self.deadline-time.monotonic(),2))
            raise
        finally:
            self.deadline = None

    def expired(self,end):
        return ist_now()>=end+2*MIN

    def _scan(self,end,slot):
        nifty = slot=="NIFTY"
        m = minute(end)
        if nifty:
            side,spot = self.nifty(end).get(end,(None,None))
            if not side:
                return
        if nifty not in self.chains:
            self.chains[nifty] = universe(end.date(),nifty)
        chain = self.chains[nifty]
        if not chain:
            return
        cache = {}
        def history(key,confirm=False):
            if key not in cache:
                if self.expired(end):
                    raise TimeoutError("signal expired")
                token = chain[key][0]
                self.scan_request = (token,*key)
                if self.tape:
                    self.tape.watch(token,chain[key][1])
                else:
                    self.depth.subscribe([token])
                rows = self.tape.buffer(token,end) if self.tape and confirm else None
                anchors = self.anchors.get((token,end)) if confirm else None
                if not rows and anchors:
                    rows = {**anchors,**self.candles(token,end-4*MIN,end)}
                if not rows:
                    rows = self.candles(token,end-(60 if confirm else 4)*MIN,end)
                if end not in rows:
                    self.scan_request = (token,*key,"missing minute")
                    raise ValueError("unconfirmed signal minute")
                # Angel historical NFO volume is lots. Depth quantities already use units.
                lot = chain[key][1]
                if any(not r[4].is_integer() for r in rows.values()):
                    raise ValueError("fractional contracts")
                cache[key] = {minute(t):(*r[:4],r[4]*lot) for t,r in rows.items()}
            return cache[key]
        if not nifty:
            rows = self.candles("99926009",end.replace(hour=9,minute=15)-timedelta(days=8),end,"NSE")
            bars = {minute(t):r for t,r in rows.items() if t.date()==end.date()}
            prior = max(t.date() for t in rows if t.date()<end.date())
            prev = [r for t,r in rows.items() if t.date()==prior]
            if len(bars)!=m+1 or len(prev)!=375 or get_next_trading_day(prior)!=end.date():
                raise ValueError("missing BankNIFTY minutes")
            spot = bars[m][3]
            def quote(k,s,i):
                r = history((k,s),confirm=True).get(i)
                if not r or r[4]<=0:
                    # Never turn incomplete confirmation data into a negative signal.
                    self.cache.pop(("NFO",chain[k,s][0],end-60*MIN,end),None)
                    self.scan_request = (chain[k,s][0],k,s,i)
                    raise ValueError("missing Buffer confirmation")
                return r[3]
            side = gm.bank_signal(slot,bars,(max(r[1] for r in prev),min(r[2] for r in prev)),quote)
            if not side:
                return
        ranked = [(gm.rank(slot,side,spot,k),k) for k,s in chain if s==side]
        ordered = sorted((rank,k) for rank,k in ranked if rank is not None)
        for _,group in groupby(ordered,key=lambda x:x[0]):
            eligible = []
            for _,k in group:
                token,lot,symbol,expiry = chain[k,side]
                # Reject a sealed, ineligible signal before repairing older
                # liquidity bars. Confirmation and ranking still use full data.
                if self.tape and self.tape.stream.snap_units:
                    sealed = self.tape.stream.lookup(str(token),end,end)
                    if sealed:
                        _,_,_,_,close,units = sealed[0]
                        if lot>0 and units%lot==0 and not gm.eligible(slot,close,units,lot):
                            continue
                data = history((k,side))
                price,v = data[m][3:]
                if gm.eligible(slot,price,v,lot):
                    liq = min(data[i][4] if i in data else 0 for i in range(m-4,m+1))
                    eligible.append(dict(token=token,lot=lot,symbol=symbol,expiry=expiry,side=side,
                                         strike=k,price=price,v=v,liq=liq,slot=slot))
            if eligible:
                return min(eligible,key=lambda x:(-x["v"],x["strike"]))

    @purpose("growth_exit",0)
    def completed(self,token,start,end,nifty):
        # A sparse strike snapshot may suffice for ranking but must never
        # pin a hole in the held-position replay on a same-minute retry.
        key = ("NFO",token,start,end)
        self.cache.pop(key,None)
        bars = self.candles(token,start,end)
        self.cache.pop(key,None)
        if end not in bars and ist_now()<end+MIN+timedelta(seconds=12):
            raise ValueError("candle not published")
        # Opposite signals only become actionable at a completed clock boundary.
        crosses = self.nifty(end) if nifty and any(t.minute in (29,59) for t in bars) else {}
        return bars,crosses
