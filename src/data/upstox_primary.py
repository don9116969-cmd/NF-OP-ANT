"""Read-only Upstox V3 data for the unified paper account."""
from collections import OrderedDict
from datetime import datetime, time as clock, timedelta
import json
import math
import os
import threading
import time
from urllib.parse import quote

from src.paper_execution import paper_only
from .paper_depth import Depth, ist_now
from .upstox_backup import Backup, INDEX, IST, MIN, parse, saved_contracts
from .upstox_wire import Response


def history_reader():
    if os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX":
        reader = UpstoxReader(lambda _:None)
        reader.directory()
        if os.getenv("NFOP_ANGEL_BACKUP")=="1":
            from .angel_reserve import AngelReserve
            reader.reserve=AngelReserve(reader)
            try:
                reader.reserve.login()
            except Exception as exc:
                print("[Reserve] History standby unavailable",type(exc).__name__)
        return reader
    import pyotp
    from .smartapi_client import SmartConnect
    api = SmartConnect(api_key=os.environ["ANGEL_API_KEY"],timeout=6)
    if not api.generateSession(os.environ["ANGEL_CLIENT_CODE"],os.environ["ANGEL_PASSWORD"],
                               pyotp.TOTP(os.environ["ANGEL_TOTP_SECRET"]).now()).get("status"):
        raise RuntimeError("Authentication failed")
    return api


def held_contracts():
    """Bootstrap open growth options independently of directory availability."""
    from pathlib import Path
    held={str(r["token"]):r for r in saved_contracts()}
    path=Path("data/growth.json")
    if path.exists():
        state=json.loads(path.read_text(encoding="utf-8-sig"))
        for pos in state["growth"]["positions"].values():
            if not pos:
                continue
            token=str(pos["token"])
            symbol=pos["symbol"]
            name="BANKNIFTY" if symbol.startswith("BANKNIFTY") else "NIFTY"
            expiry=datetime.fromisoformat(pos["expiry"]).strftime("%d%b%Y").upper()
            strike=int(pos["strike"])
            if (pos["side"] not in ("CE","PE") or strike!=float(pos["strike"]) or
                    symbol!=name+expiry[:-4]+expiry[-2:]+str(strike)+pos["side"]):
                raise ValueError("Invalid growth contract")
            row=dict(token=token,symbol=symbol,name=name,expiry=expiry,lotsize=int(pos["lot"]),
                     strike=strike*100,exch_seg="NFO",instrumenttype="OPTIDX")
            if token in held and (held[token]["symbol"]!=symbol or int(held[token]["lotsize"])!=row["lotsize"]):
                raise ValueError("Conflicting held contract")
            held[token]=row
    return list(held.values())


class UpstoxReader:
    """No order methods. Translate the existing reader interface at the data boundary."""

    def __init__(self, notify, now=ist_now):
        paper_only()
        token = os.getenv("UPSTOX_ANALYTICS_TOKEN","").strip()
        if not token and os.getenv("NFOP_ANGEL_BACKUP")!="1":
            raise RuntimeError("Missing Upstox Analytics token")
        self.now = now
        self.feed = Backup(token,None,notify,now)
        self.feed.invalid = not token
        self.feed.mapping = {t:(key,1) for t,key in INDEX.items()}
        self.cache = OrderedDict()
        self.lock = threading.Lock()
        self.prices = {}
        self.stamps = {}
        self.opens = {}
        self.exchange_minutes = {}
        self.open_retry = {}
        self.volume_sample = {}
        self.opening_bar = {}
        self.angel_opening = {}
        self.reserve = None
        self.symbols = {}
        self.depth = None
        self.subscribed = set()
        self.books = 0
        self.reconnects = 0
        self.preopen = ""
        self.register(held_contracts())

    def register(self, rows):
        symbols, mapping = {}, {}
        for row in rows:
            token = str(row["token"])
            lot = int(row["lotsize"])
            if (not token.isdigit() or token in INDEX or lot<=0 or row["exch_seg"]!="NFO"
                    or datetime.strptime(row["expiry"],"%d%b%Y").date()<self.now().date()
                    or self.symbols.get(token,row["symbol"]) != row["symbol"]
                    or token in mapping):
                raise ValueError("Inconsistent NSE identity")
            symbols[token] = row["symbol"]
            mapping[token] = ("NSE_FO|"+token,lot)
        self.symbols.update(symbols)
        self.feed.mapping.update(mapping)

    def directory(self):
        from .real_option_feed import ensure_scrip_master, ensure_futures_scrip_master
        rows = ensure_scrip_master(name="NIFTY")+ensure_scrip_master(name="BANKNIFTY")+ensure_futures_scrip_master()
        current = [r for r in rows if datetime.strptime(r["expiry"],"%d%b%Y").date()>=self.now().date()]
        self.register(current)
        # Warm both legs before expiry. A flat account can still enter F1 today.
        if self.depth is not None:
            for r in [r for r in current if r["instrumenttype"]=="FUTIDX"][:2]:
                self.depth.watch_priority(r["token"])
                if self.depth.growth_minutes:
                    with self.depth.growth_minutes.lock:
                        self.depth.growth_minutes.lots[str(r["token"])]=int(r["lotsize"])

    def _rows(self, params):
        token = str(params["symboltoken"])
        index = token in INDEX
        if params["interval"]!="ONE_MINUTE" or params["exchange"]!=("NSE" if index else "NFO"):
            raise ValueError("Unsupported paper data request")
        if token not in self.feed.mapping:
            self.directory()
        key,lot = self.feed.mapping[token]
        key = quote(key,safe="")
        start,end = (datetime.fromisoformat(params[k]) for k in ("fromdate","todate"))
        now = self.now()
        boundary = now.replace(second=0,microsecond=0)
        if end<start or end-start>timedelta(days=30):
            raise ValueError("Invalid history range")
        today = now.date()
        requests = []
        if start.date()<today:
            last = min(end.date(),today-timedelta(days=1))
            requests.append(f"historical-candle/{key}/minutes/1/{last}/{start.date()}")
        if start.date()<=today<=end.date():
            requests.append(f"historical-candle/intraday/{key}/minutes/1")
        result = {}
        for path in requests:
            cache_key = (path,boundary)
            with self.lock:
                rows = self.cache.get(cache_key)
            # An earlier repair may have cached a partial intraday response
            # before the last closed candle was published. Do not freeze it
            # for a whole minute for an open contract or F1.
            if (rows is not None and end.date()==today and end<boundary
                    and self._critical(token)
                    and (end not in rows or (start.date()==today and any(
                        start+i*MIN not in rows for i in range((end-start)//MIN+1))))):
                rows = None
            if rows is None:
                groups = {}
                for row in self.feed.get(path,5)["candles"]:
                    stamp = datetime.fromisoformat(row[0])
                    if stamp.tzinfo is None:
                        raise ValueError("Missing exchange timezone")
                    stamp = stamp.astimezone(IST).replace(tzinfo=None)
                    if clock(9,15)<=stamp.time()<clock(15,30) and stamp<boundary:
                        groups.setdefault(stamp.date(),[]).append(row)
                rows = {}
                for day,group in groups.items():
                    rows.update(parse(group,day,lot,index,boundary))
                # Allow immediate retry when the last completed minute hasn't arrived.
                if rows and (end.date()<today or (min(end,boundary-MIN) in rows and
                        (not index or len(rows)>=min(375,max(0,(min(end,boundary-MIN)-now.replace(hour=9,minute=15,second=0,microsecond=0))//MIN+1))))):
                    with self.lock:
                        self.cache[cache_key] = rows
                        if len(self.cache)>128:
                            self.cache.popitem(last=False)
            result.update({t:r for t,r in rows.items() if start<=t<=end})
        # After midnight the previous session can still be on the intraday
        # endpoint. Repair only that exact trading date before today's open.
        # Never substitute another day's price or overwrite a conflicting bar.
        if now.time()<clock(9,15) and end.date()<today:
            from src.utils.market_calendar import get_next_trading_day, is_trading_day
            day=end.date()
            if (is_trading_day(day) and get_next_trading_day(day)==today
                    and (not any(t.date()==day for t in result) or (index and end not in result))):
                for alt in (f"historical-candle/intraday/{key}/minutes/1",
                            f"historical-candle/{key}/minutes/1/{day}/{day-timedelta(days=1)}",
                            f"historical-candle/{key}/minutes/1/{today}/{day}"):
                    cache_key=(alt,boundary,day)
                    with self.lock:
                        recovery=self.cache.get(cache_key)
                    if recovery is None:
                        group=[]
                        for row in self.feed.get(alt,5)["candles"]:
                            stamp=datetime.fromisoformat(row[0])
                            if stamp.tzinfo is None:
                                raise ValueError("Missing exchange timezone")
                            stamp=stamp.astimezone(IST)
                            if stamp.date()==day and clock(9,15)<=stamp.time()<clock(15,30):
                                group.append(row)
                        recovery=parse(group,day,lot,index,boundary)
                        if recovery:
                            with self.lock:
                                self.cache[cache_key]=recovery
                                if len(self.cache)>128:
                                    self.cache.popitem(last=False)
                    if recovery and (not index or end in recovery):
                        if any(t in result and result[t]!=bar for t,bar in recovery.items()):
                            raise ValueError("Conflicting prior-session history")
                        result.update((t,r) for t,r in recovery.items() if start<=t<=end)
                        print("[Upstox] Prior session recovered",token,day,len(recovery))
                        break
        return [(t.replace(tzinfo=IST).isoformat(),r) for t,r in sorted(result.items())]

    def _reserve_only(self):
        return self.reserve and (self.reserve.active is True or
                                 getattr(getattr(self,"feed",None),"invalid",False) is True)

    def _prior(self, params):
        from .session_archive import prior_index
        try:
            bars=self.reserve.candles(params)["data"]
        except Exception:
            bars=[]
        if not bars:
            bars=prior_index(params["symboltoken"],datetime.fromisoformat(params["fromdate"]).date(),
                             self.now().date())
            if bars:
                print("[Archive] Verified prior session",params["symboltoken"],params["fromdate"])
        return bars

    def _critical(self, token):
        depth = getattr(self,"depth",None)
        return token in INDEX or bool(depth and (token in depth.priority or token in depth.transfer))

    @staticmethod
    def _verified_extension(rows, alternate, start, end):
        # Never exchange one missing minute for another, or overwrite
        # conflicting primary prices. Historical quantities are in lots.
        other = {r[0][:16]:tuple(r[1:6]) for r in alternate}
        return (len(other)==len(alternate)==(end-start)//MIN+1
                and all((start+i*MIN).isoformat()[:16] in other for i in range(len(other)))
                and all(other.get(t[:16])==tuple(r[:5]) for t,r in rows))

    def getCandleData(self, params):
        if self._reserve_only():
            return self.reserve.candles(params)
        try:
            rows=self._rows(params)
        except Exception:
            if not self.reserve or not self.reserve.ready.is_set():
                raise
            return self.reserve.candles(params)
        if self.reserve and self.reserve.ready.is_set():
            end=datetime.fromisoformat(params["todate"])
            start=datetime.fromisoformat(params["fromdate"])
            # A valid current tail can mask a missing previous session in
            # multi-day indicator requests. Repair that day only, once.
            if params["exchange"]=="NSE" and start.date()<end.date():
                from src.utils.market_calendar import is_trading_day
                prior=end.date()-timedelta(days=1) if end.date()==self.now().date() else end.date()
                while prior>=start.date() and not is_trading_day(prior):
                    prior-=timedelta(days=1)
                if start<=datetime.combine(prior,clock(9,15)) and datetime.combine(prior,clock(15,29))<=end:
                    saved={r[0][:16]:r for r in rows if r[0][:10]==str(prior)}
                    if len(saved)<375:
                        repair=self._prior(dict(params,fromdate=f"{prior} 09:15",todate=f"{prior} 15:29"))
                        if (len(repair)!=375 or any(r[0][:16] in saved and
                                list(saved[r[0][:16]][1:5])!=list(r[1:5]) for r in repair)):
                            raise ValueError("Incomplete or conflicting prior index")
                        print("[Reserve] Verified prior index session",params["symboltoken"],prior)
                        combined=[r for r in rows if r[0][:10]!=str(prior)]
                        rows=sorted(combined+[(r[0],r[1:]) for r in repair],key=lambda r:r[0])
            if (end<self.now().replace(second=0,microsecond=0) and clock(9,15)<=end.time()<clock(15,30)
                    and (not rows or rows[-1][0][:16]!=end.isoformat()[:16] or
                         (self._critical(str(params["symboltoken"])) and params["fromdate"][:10]==params["todate"][:10]
                          and len(rows)<(end-datetime.fromisoformat(params["fromdate"]))//MIN+1))):
                try:
                    alt=self.reserve.candles(params)
                except Exception:
                    alt={"data":[]}
                if (alt["data"] and len(alt["data"])>=len(rows)
                        and (params["exchange"]=="NSE" or not rows or
                             self._verified_extension(rows,alt["data"],start,end))
                        and (alt["data"][-1][0][:16]==end.isoformat()[:16] or
                             (not rows and params["exchange"]=="NFO"))):
                    return alt
        if (not rows and self.reserve and params["exchange"]=="NSE" and
                params["interval"]=="ONE_MINUTE" and params["fromdate"][:10]==params["todate"][:10]):
            from .session_archive import prior_index
            day=datetime.fromisoformat(params["fromdate"]).date()
            archived=prior_index(params["symboltoken"],day,self.now().date())
            if archived:
                print("[Archive] Verified prior session",params["symboltoken"],day)
                return dict(status=True,data=[r for r in archived if
                    datetime.fromisoformat(params["fromdate"])<=datetime.fromisoformat(r[0]).replace(tzinfo=None)
                    <=datetime.fromisoformat(params["todate"])])
        return dict(status=True,data=[[t,*r[:5]] for t,r in rows])

    def getOIData(self, params):
        if self._reserve_only():
            return self.reserve.candles(params,oi=True)
        try:
            rows=self._rows(params)
        except Exception:
            if self.reserve and self.reserve.ready.is_set():
                return self.reserve.candles(params,oi=True)
            raise
        if not rows and self.reserve and self.reserve.ready.is_set():
            return self.reserve.candles(params,oi=True)
        return dict(status=True,data=[dict(time=t,oi=r[5]) for t,r in rows])

    def expired_option_history(self, token, start, end):
        """Single uncached diagnostic read. Never populate live caches or request orders."""
        now = self.now()
        token = str(token)
        if (start.date()!=now.date() or start>end or end-start>60*MIN
                or end+2*MIN>now or token in INDEX or token not in self.feed.mapping
                or self._reserve_only() or self.feed.invalid or self.feed.next_read>time.monotonic()):
            raise ValueError("expired option history unavailable")
        key,lot = self.feed.mapping[token]
        path = f"historical-candle/intraday/{quote(key,safe='')}/minutes/1"
        raw = self.feed.get(path,2)["candles"]
        bars = parse(raw, end.date(), lot, False, end+MIN)
        if end not in bars:
            raise ValueError("missing original option minute")
        return {t:tuple(row[:5]) for t,row in bars.items() if start<=t<=end}

    def recover_f1_open(self, token, minute):
        """Only the actual current I1 open. Never publish a partial bar to history."""
        now = self.now()
        if (minute != now.replace(second=0,microsecond=0) or minute.minute%5
                or not clock(9,15)<=now.time()<clock(15,30) or now.second<6
                or (token not in self.depth.priority and token!="99926000") or token=="99926009"
                or not self.depth.connected.is_set() or self._reserve_only()
                or self.feed.invalid or time.monotonic()<self.feed.next_read
                or self.open_retry.get(token,0)>time.monotonic()):
            return None
        self.open_retry[token]=time.monotonic()+10
        key,lot=self.feed.mapping[token]
        path=f"historical-candle/intraday/{quote(key,safe='')}/minutes/1"
        try:
            rows=self.feed.get(path,2)["candles"]
            exact=[row for row in rows if datetime.fromisoformat(row[0])==minute.replace(tzinfo=IST)]
            if len(exact)!=1 or self.now().replace(second=0,microsecond=0)!=minute:
                return None
            value=float(exact[0][1])
            volume=float(exact[0][5])
            if (math.isfinite(value) and value>0 and math.isfinite(volume) and volume>=0
                    and (token in INDEX or (volume>0 and volume%lot==0))):
                print("[F1] Recovered exchange minute open",token,minute)
                return value
        except (KeyError,TypeError,IndexError,ValueError,OSError,ConnectionError) as exc:
            print("[F1] Opening data unavailable", type(exc).__name__)
        return None

    def ltpData(self, exchange, symbol, token):
        token = str(token)
        if self.reserve and self.reserve.active and exchange=="NFO" and self.symbols.get(token)==symbol:
            with self.depth.condition:
                sample=self.depth.trades.get(token)
            if sample and self.depth.connected.is_set() and 0<=(self.now()-sample[2]).total_seconds()<=3:
                return dict(status=True,data=dict(ltp=sample[1]))
            return dict(status=False)
        if exchange=="NFO" and self.symbols.get(token)!=symbol:
            return dict(status=False)
        item = self.prices.get(token)
        if item and self.depth.connected.is_set() and 0 <= (self.now()-item[0]).total_seconds()<=2:
            return dict(status=True,data=dict(ltp=item[1]))
        return dict(status=False)

    def packet(self, raw, keys):
        msg = Response.FromString(raw)
        if msg.type!=1:
            return
        stamp = datetime.fromtimestamp(msg.ts/1000,IST).replace(tzinfo=None)
        now = self.now()
        if not (0 <= (now-stamp).total_seconds() <= 3 and clock(9,15)<=stamp.time()<clock(15,30)):
            return
        for entry in msg.feeds:
            token = keys.get(entry.key)
            if not token:
                continue
            try:
                if self._tick(token,entry.value.full,stamp,now):
                    self.feed.last_packet = now
                    with self.feed.audit_lock:
                        self.feed.tick_minutes.add(stamp.strftime("%H:%M"))
            except (ValueError,OverflowError,OSError):
                continue

    def _remember_closed(self, token, minute, bars):
        t = minute - MIN
        if not clock(9,15) <= t.time() < clock(15,30) or token not in self.feed.mapping:
            return
        expected = int(t.replace(tzinfo=IST).timestamp()*1000)
        matches = [b for b in bars if b.interval=="I1" and b.ts==expected]
        if len(matches)!=1:
            return
        b = matches[0]
        lot = self.feed.mapping[token][1]
        if (not all(map(math.isfinite, (b.open,b.high,b.low,b.close)))
                or not 0<b.low<=min(b.open,b.close)<=max(b.open,b.close)<=b.high
                or b.vol<0 or (token not in INDEX and (lot<=0 or b.vol<lot or b.vol%lot))):
            return
        row = (b.open,b.high,b.low,b.close,b.vol/lot)
        with self.lock:
            cache = self.exchange_minutes.setdefault(token,{})
            # Conflicting publications require an independent history read.
            cache[t] = row if cache.get(t,row)==row else None

    def verify_opening(self, token, first):
        """Independent Angel check, even when Upstox returned a complete bar."""
        if (not self.reserve or not self.reserve.ready.is_set() or self.now()<first+MIN
                or first.date()!=self.now().date() or first.time()!=clock(9,15)):
            return False
        stamp=first.strftime("%Y-%m-%d %H:%M")
        rows=self.reserve.candles(dict(exchange="NFO",symboltoken=token,
            interval="ONE_MINUTE",fromdate=stamp,todate=stamp))["data"]
        if len(rows)!=1:
            return False
        ts,o,h,l,c,v=rows[0]
        if ts[:16]!=first.isoformat()[:16] or not (v>0 and 0<l<=min(o,c)<=max(o,c)<=h):
            return False
        self.angel_opening[token]=(first,o,l,h)
        print("[Held] Angel verified",token,first,o,l,h,"Upstox",self.opening_bar.get(token))
        return True

    def sealed(self, token, start, end):
        if self._reserve_only() or not self.depth or not self.depth.connected.is_set():
            return {}
        with self.lock:
            return {t:r for t,r in self.exchange_minutes.get(token,{}).items()
                    if r and start<=t<=end and t.date()==self.now().date()}

    def _tick(self, token, full, stamp, now):
        depth = self.depth
        index = token in INDEX
        source = full.index if index else full.market
        price = source.ltpc.ltp
        if not math.isfinite(price) or price<=0:
            return False
        if index:
            trade, volume, oi = stamp, 0, None
        else:
            trade = datetime.fromtimestamp(source.ltpc.ltt/1000,IST).replace(tzinfo=None)
            volume,oi = source.vtt,source.oi
            if (trade.date()!=stamp.date() or trade>stamp or volume<=0 or oi<0 or not math.isfinite(oi)):
                return False
        if token in self.stamps and stamp<=self.stamps[token]:
            return False
        if token in self.prices and trade < self.prices[token][0]:
            return False
        # A thin future may first trade well after the first five seconds.
        # A one-lot increase since a recent pre-boundary cumulative volume
        # sample proves this is the only trade. Never infer a multi-lot open.
        if not index and token in depth.priority and self.symbols.get(token,"").endswith("FUT"):
            minute=stamp.replace(second=0,microsecond=0)
            previous=self.volume_sample.get(token)
            lot=self.feed.mapping[token][1]
            single = (previous and previous[0].date()==minute.date()
                      and previous[2]<minute and previous[0]>=minute-timedelta(seconds=5)
                      and previous[1]%lot==0 and volume-previous[1]==lot)
            first = minute.time()==clock(9,15) and volume==lot
            if (trade>=minute and (first or single)
                    and self.opens.get(token,(None,))[0]!=minute):
                self.opens[token]=(minute,price)
                print("[F1] Single-lot opening print",token,minute)
            # If the feed has already crossed the boundary without a trade,
            # its unchanged volume is also a valid baseline.
            self.volume_sample[token]=(stamp,volume,trade)
        # Keep only an actual first print, independent of the volume calibration
        # used for completed bars. Never turn a late reconnect into an open.
        minute = stamp.replace(second=0,microsecond=0)
        if (trade>=minute and (stamp-minute).total_seconds()<=5 and
                token in (INDEX.keys() | depth.priority) and
                not self.symbols.get(token,"").endswith("FUT") and
                self.opens.get(token,(None,))[0]!=minute):
            self.opens[token]=(minute,price)
        # Only accept a *previous* I1 delivered after its close. Store lots,
        # like the history reader. Do not substitute a sampled or forming bar.
        if self._critical(token) or token in getattr(depth,"scan_tokens",()):
            self._remember_closed(token, minute, source.bars.ohlc)
        # An exchange I1 open outranks the first packet received locally.
        # They can differ even on a healthy subscription.
        if token in (INDEX.keys() | depth.priority) and trade>=minute:
            for bar in source.bars.ohlc:
                if (bar.interval=="I1" and bar.ts==int(minute.replace(tzinfo=IST).timestamp()*1000)
                        and (index or bar.vol>0) and 0<bar.low<=bar.open<=bar.high
                        and math.isfinite(bar.high)):
                    self.opens[token]=(minute,bar.open)
                    break
        if not index and token in depth.transfer and minute.time()==clock(9,15):
            for bar in source.bars.ohlc:
                if (bar.interval in ("1d","I1") and bar.vol>0 and
                        datetime.fromtimestamp(bar.ts/1000,IST).date()==stamp.date()
                        and 0<bar.low<=bar.open<=bar.high and math.isfinite(bar.high)):
                    self.opening_bar[token]=(minute,bar.open,bar.low,bar.high)
        self.stamps[token] = stamp
        self.prices[token] = (trade,price)
        if token!="99926009":
            depth.minutes.observe(token,stamp,price,volume,trade,oi)
        if depth.growth_minutes:
            stream = depth.growth_minutes
            stream.observe(token,stamp,price,volume,trade,oi)
            # F1 reads the opening print before a second minute exists.
            if stamp.hour==9 and stamp.minute==15 and stamp.second<=5:
                with stream.lock:
                    if token not in stream.rejected and (index or
                            (token in stream.lots and volume>0 and volume%stream.lots[token]==0)):
                        stream.scale[token]=1
        if index:
            return True
        levels = source.levels.quotes
        bids = tuple(sorted(((q.bidP,q.bidQ) for q in levels if q.bidQ),reverse=True))
        asks = tuple(sorted((q.askP,q.askQ) for q in levels if q.askQ))
        book = Depth(token,stamp,bids,asks,"WS")
        book.validate(now)
        with depth.condition:
            prev = depth.latest.get(token)
            if prev and stamp<=prev.timestamp:
                return False
            sample = (stamp,price,trade,volume,oi)
            old = depth.trades.get(token)
            if old and old[0].replace(second=0,microsecond=0)<stamp.replace(second=0,microsecond=0):
                depth.boundaries[token]=(old,sample)
            depth.trades[token]=sample
            depth.latest[token]=book
            if getattr(depth,"archive",None) and (token in depth.transfer or token in depth.priority):
                depth.archive.record("Upstox",book,sample)
            if token in depth.transfer and minute.time()==clock(9,15) and (not prev or prev.timestamp<minute):
                print("[Held] First book",token,stamp,"bid",bids[0],"ask",asks[0])
            if token in depth.transfer:
                depth.transfer[token].append((stamp,bids[0][0]))
            self.books+=1
            depth.condition.notify_all()
        return True

    def check_previous_session(self):
        """Read-only check on the running session's actual credentials.
        Keep provider counts separate, including when one returns zero rows.
        """
        from src.utils.market_calendar import is_trading_day
        day=self.now().date()-timedelta(days=1)
        while not is_trading_day(day):
            day-=timedelta(days=1)
        results=[]
        for name in ("Upstox","Angel One"):
            counts=[]
            for token in ("99926000","99926009"):
                if self.depth.stop.is_set() or self.now().time()>=clock(9,12):
                    return
                params=dict(exchange="NSE",symboltoken=token,interval="ONE_MINUTE",
                            fromdate=f"{day} 09:15",todate=f"{day} 15:29")
                try:
                    if name=="Upstox":
                        rows=self._rows(params)
                    elif self.reserve and self.reserve.ready.wait(5):
                        rows=self.reserve.candles(params)["data"]
                    else:
                        counts.append("offline")
                        continue
                    counts.append(str(len(rows)))
                except Exception as exc:
                    counts.append(type(exc).__name__)
            results.append(name+" "+"/".join(counts))
        self.preopen=f"Prior {day} · NIFTY/BANK · "+" · ".join(results)
        print("[Preflight]",self.preopen)

    def start(self, depth):
        self.depth = self.feed.depth = depth
        if os.getenv("NFOP_ANGEL_BACKUP")=="1":
            from .angel_reserve import AngelReserve
            self.reserve=AngelReserve(self)
            self.reserve.start()
        depth.upstox = self
        if depth.growth_minutes:
            with depth.growth_minutes.lock:
                for token,(_,lot) in self.feed.mapping.items():
                    if token not in INDEX:
                        depth.growth_minutes.lots[token] = lot
        threading.Thread(target=self._run,daemon=True,name="upstox-paper").start()
        if os.getenv("NFOP_SESSION")=="morning" and self.now().time()<clock(9,10):
            threading.Thread(target=self.check_previous_session,daemon=True,name="prior-data-audit").start()

    @staticmethod
    def stalled(tick, last, index_seen, last_book, count):
        return (tick-last>15 or tick-min(index_seen.values())>45 or
                (count>len(INDEX)+10 and tick-last_book>25))

    def _run(self):
        import websocket
        delay = 1
        depth = self.depth
        failures=0
        while not depth.stop.is_set():
            if self.reserve and (self.feed.invalid or failures>=2):
                if self.reserve.ready.wait(5 if self.feed.invalid else .1):
                    if not depth.stop.is_set():
                        self.reserve.take_over()
                    return
            if self.feed.invalid:
                if not self.reserve:
                    return
                continue
            ws = None
            try:
                ws = self.feed.socket()
                ws.settimeout(.5)
                keys = {}
                last = last_book = time.monotonic()
                connected_at = last
                index_seen = dict.fromkeys(INDEX,last)
                while not depth.stop.is_set():
                    with depth.condition:
                        order = list(INDEX)+sorted(depth.transfer)+sorted(depth.priority)+sorted(depth.tokens)
                    batch = {self.feed.mapping[t][0]:t for t in order if t in self.feed.mapping
                             and self.feed.mapping[t][0] not in keys}
                    if len(batch)+len(keys)>1500:
                        raise RuntimeError("Subscription capacity exceeded")
                    if batch:
                        batch = dict(list(batch.items())[:100])
                        ws.send_binary(json.dumps(dict(guid=str(time.time_ns()),method="sub",
                            data=dict(mode="full",instrumentKeys=list(batch)))).encode())
                        keys.update(batch)
                        self.subscribed.update(batch.values())
                        with depth.condition:
                            depth.readers[0]=depth.socket=ws
                            depth.connected.set()
                        if len(batch)==100:
                            continue
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        raw = None
                    if raw==b"" or raw=="":
                        break
                    if isinstance(raw,bytes):
                        before = self.feed.last_packet
                        count = self.books
                        previous = {t:self.stamps.get(t) for t in INDEX}
                        self.packet(raw,keys)
                        for t in INDEX:
                            if previous[t]!=self.stamps.get(t):
                                index_seen[t]=time.monotonic()
                        if self.books!=count:
                            last_book=time.monotonic()
                        if before!=self.feed.last_packet:
                            last = time.monotonic()
                            # One live instrument cannot clear repeated partial-feed failures.
                            if (last-connected_at>=60 and min(index_seen.values())>connected_at
                                    and (len(keys)<=len(INDEX)+10 or last_book>connected_at)):
                                failures=0
                            delay = 1
                    if not clock(9,15)<=self.now().time()<clock(15,30):
                        last = last_book = time.monotonic()
                        index_seen = dict.fromkeys(INDEX,last)
                    tick=time.monotonic()
                    if self.stalled(tick,last,index_seen,last_book,len(keys)):
                        # A confirmed in-session stall has already consumed up to
                        # 45 seconds. Do not wait for a second stall to switch.
                        if self.reserve and self.reserve.ready.is_set():
                            failures=max(failures,1)
                        raise TimeoutError("Upstox live stream stalled")
            except Exception as exc:
                print("[Upstox] connection retry",type(exc).__name__)
            finally:
                if ws:
                    try:
                        ws.close(timeout=1)
                    except Exception:
                        pass
                depth.disconnect(0)
                self.stamps.clear()
                self.opens.clear()
                self.volume_sample.clear()
                with self.lock:
                    self.exchange_minutes.clear()
                self.prices.clear()
                self.subscribed.clear()
            failures+=1
            self.reconnects+=1
            if depth.stop.wait(delay):
                break
            delay=min(10,delay*2)
