"""Optional Upstox Analytics, market data only. No order or quote execution interface."""
import gzip
import json
import math
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlsplit

import requests

from src.data.paper_depth import ist_now

IST = timezone(timedelta(hours=5, minutes=30))
MIN = timedelta(minutes=1)
INDEX = {"99926000":"NSE_INDEX|Nifty 50", "99926009":"NSE_INDEX|Nifty Bank"}
MASTER = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
BASE = "https://api.upstox.com/v3/"


def exchange_directory(source, day):
    """Real NSE exchange tokens, normalized to the paper feed's field names."""
    rows = []
    seen = set()
    for item in source:
        name = item.get("underlying_symbol")
        if item.get("segment") != "NSE_FO" or name not in ("NIFTY","BANKNIFTY"):
            continue
        kind = item["instrument_type"]
        if kind not in ("FUT","CE","PE"):
            continue
        expiry = datetime.fromtimestamp(int(item["expiry"])/1000, IST).date()
        if expiry < day:
            continue
        token = str(item["exchange_token"])
        lot = int(item["lot_size"])
        strike = float(item["strike_price"])
        if (not token.isdigit() or token in INDEX or token in seen or lot<=0
                or item["instrument_key"] != "NSE_FO|"+token or item["exchange"]!="NSE"
                or item["underlying_type"]!="INDEX" or not strike.is_integer()
                or (strike != 0 if kind=="FUT" else strike<=0)):
            raise ValueError("Invalid NSE instrument")
        seen.add(token)
        suffix = "FUT" if kind=="FUT" else str(int(strike))+kind
        rows.append(dict(token=token, name=name, symbol=name+expiry.strftime("%d%b%y").upper()+suffix,
                         expiry=expiry.strftime("%d%b%Y").upper(), lotsize=str(lot), exch_seg="NFO",
                         strike=str(int(strike)*100), instrumenttype="FUTIDX" if kind=="FUT" else "OPTIDX",
                         source="Upstox NSE"))
    return rows


def download_directory():
    from email.utils import parsedate_to_datetime
    response = requests.get(MASTER,timeout=12)
    response.raise_for_status()
    modified = parsedate_to_datetime(response.headers["Last-Modified"])
    now = datetime.now(IST)
    if not timedelta(0) <= now-modified <= timedelta(days=4):
        raise ValueError("Stale NSE directory")
    rows = exchange_directory(json.loads(gzip.decompress(response.content)), now.date())
    by_token = {r["token"]:r for r in rows}
    for held in saved_contracts():
        item = by_token.get(str(held["token"]))
        if (not item or item["symbol"] != held["symbol"] or item["expiry"] != held["expiry"]
                or int(item["lotsize"]) != int(held["lotsize"])):
            raise ValueError("Held token mismatch in NSE directory")
    return rows


def saved_contracts():
    """Use only saved Angel identities for held Final E and F1 positions."""
    from pathlib import Path
    held = {}
    for filename, slots in (("active_positions.json", ("p1","p2","p3","p4")),
                            ("hybrid_position.json", ("f1",))):
        path = Path("data") / filename
        if not path.exists():
            continue
        positions = json.loads(path.read_text(encoding="utf-8-sig"))
        for slot in slots:
            pos = positions.get(slot)
            if not pos or pos.get("closed_record"):
                continue
            row = pos["contract"]
            if row["symbol"] != pos["symbol"] or not row["symbol"].startswith("NIFTY"):
                raise ValueError("Saved contract mismatch")
            fields = dict(instrumenttype="FUTIDX") if slot=="f1" else dict(
                instrumenttype="OPTIDX", strike=float(pos["strike"])*100)
            held[str(row["token"])] = dict(row, name="NIFTY", **fields)
    return list(held.values())


def contracts(angel, upstox, day):
    """Map only exact, non-ambiguous NSE contracts. Never infer a key from a ticker."""
    result = {t:(key,1) for t,key in INDEX.items()}
    names = {"NIFTY","BANKNIFTY"}
    nfo = {}
    for u in upstox:
        if u.get("segment")=="NSE_FO" and u.get("underlying_symbol") in names:
            nfo.setdefault(str(u.get("exchange_token")),[]).append(u)
    seen = set()
    for a in angel:
        if a.get("exch_seg")!="NFO" or a.get("name") not in names:
            continue
        t = str(a["token"])
        if len(nfo.get(t,[]))!=1 or not t.isdigit() or t in INDEX:
            continue
        if t in seen:
            result.pop(t,None)
            continue
        seen.add(t)
        u = nfo[t][0]
        try:
            expiry = datetime.fromtimestamp(int(u["expiry"])/1000,IST).date()
            lot = int(a["lotsize"])
            kind = u["instrument_type"]
            if (expiry<day or expiry.strftime("%d%b%Y").upper()!=a["expiry"].upper()
                    or u["underlying_symbol"]!=a["name"] or lot!=int(u["lot_size"])
                    or lot<=0 or u["instrument_key"]!="NSE_FO|"+t):
                continue
            if kind in ("CE","PE"):
                if (a["instrumenttype"]!="OPTIDX" or not a["symbol"].endswith(kind)
                        or float(a["strike"])/100!=float(u["strike_price"])):
                    continue
            elif kind!="FUT" or a["instrumenttype"]!="FUTIDX":
                continue
            result[t] = (u["instrument_key"],lot)
        except (KeyError,ValueError,TypeError,OverflowError):
            continue
    return result


def parse(rows, day, lot, index, boundary):
    """Upstox volume is units. Convert once to the historical reader's lots."""
    out = {}
    seen = set()
    for row in rows:
        stamp = datetime.fromisoformat(row[0])
        if stamp.tzinfo is None:
            raise ValueError("naive timestamp")
        t = stamp.astimezone(IST).replace(tzinfo=None)
        if t.date()!=day or t.second or t.microsecond or not 555<=t.hour*60+t.minute<930:
            raise ValueError("wrong session")
        if t>=boundary:
            continue
        o,h,l,c,v,oi = map(float,row[1:7])
        if (t in seen or not all(map(math.isfinite,(o,h,l,c,v,oi)))
                or not 0<l<=min(o,c)<=max(o,c)<=h or v<0 or v%lot or oi<0):
            raise ValueError("bad candle")
        seen.add(t)
        # Zero-volume placeholders never count as trades or overlap evidence.
        # One such minute must not invalidate every other traded bar.
        if not index and not v:
            continue
        out[t]=(o,h,l,c,v/lot,oi)
    return dict(sorted(out.items()))


class Backup:
    def __init__(self, token, depth, notify, now=ist_now):
        self._token = token
        self.depth, self.notify, self.now = depth, notify, now
        self.mapping = {}
        self.day = now().date()
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.cache = {}
        self.next_read = 0.
        self.last_packet = None
        self.used = set()
        self.audit_lock = threading.Lock()
        self.gaps = set()
        self.sources = {}
        self.tick_minutes = set()
        self.packet_minute = None
        self.compared = {}
        self.sealed = {}
        self.ws_lock = threading.Lock()
        self.matches = self.drift = self.repairs = self.rejected = 0
        self.invalid = False
        self.thread = threading.Thread(target=self.run, daemon=True, name="upstox-observer")

    def get(self, path, timeout):
        if self.invalid or self.stop.is_set():
            raise ConnectionError("inactive")
        r = requests.get(BASE+path,headers={"Authorization":"Bearer "+self._token,
                         "Accept":"application/json"},timeout=timeout,allow_redirects=False)
        if r.status_code in (401,403):
            self.invalid = True
            self.notify("⚠️ Upstox access denied · check Analytics Token · Angel only")
        if r.status_code==429:
            self.next_read = time.monotonic()+15
        if r.status_code!=200:
            raise ConnectionError("Upstox HTTP")
        return r.json()["data"]

    def prepare(self):
        from src.data.real_option_feed import ensure_scrip_master, SCRIP_MASTER_PATH, DiscoveryPending
        try:
            ensure_scrip_master()
            with open(SCRIP_MASTER_PATH, encoding="utf8") as f:
                rows = json.load(f)
            partial = False
        except DiscoveryPending:
            rows, partial = saved_contracts(), True
        response = requests.get(MASTER,timeout=12)
        response.raise_for_status()
        mapping = contracts(rows,json.loads(gzip.decompress(response.content)),self.day)
        if not partial and len(mapping)<=len(INDEX):
            raise ValueError("empty derivative map")
        self.partial = partial
        self.mapping = mapping
        print("[Upstox] mapped",len(mapping),"instruments")

    def socket(self):
        import websocket
        url = self.get("feed/market-data-feed/authorize",6)["authorized_redirect_uri"]
        parts = urlsplit(url)
        if parts.scheme!="wss" or not (parts.hostname or "").endswith(".upstox.com"):
            raise ValueError("unexpected feed origin")
        return websocket.create_connection(url,timeout=6,redirect_limit=0)

    def wanted(self):
        with self.depth.condition:
            tokens = list(INDEX)+sorted(self.depth.priority)+sorted(self.depth.tokens)
        return {self.mapping[t][0]:t for t in tokens if t in self.mapping}

    def observe(self, packet, keys):
        from src.data.upstox_wire import Response
        msg = Response.FromString(packet)
        now = self.now()
        stamp = datetime.fromtimestamp(msg.ts/1000,IST).replace(tzinfo=None)
        if msg.type!=1 or not 0<=(now-stamp).total_seconds()<=5:
            return
        for entry in msg.feeds:
            token = keys.get(entry.key)
            if not token:
                continue
            if self.packet_minute!=(stamp.hour,stamp.minute):
                self.packet_minute=(stamp.hour,stamp.minute)
                if stamp.date()==self.day and 555<=stamp.hour*60+stamp.minute<930:
                    with self.audit_lock:
                        self.tick_minutes.add(stamp.strftime("%H:%M"))
            self.last_packet = now
            full = entry.value.full
            source = full.index if token in INDEX else full.market
            for bar in source.bars.ohlc:
                if bar.interval!="I1":
                    continue
                t = datetime.fromtimestamp(bar.ts/1000,IST).replace(tzinfo=None)
                if not t+MIN<=stamp<t+2*MIN:
                    continue
                if (t.second or t.microsecond or t.date()!=self.day or not 555<=t.hour*60+t.minute<930
                        or not 0<bar.low<=min(bar.open,bar.close)<=max(bar.open,bar.close)<=bar.high
                        or not math.isfinite(bar.high)):
                    continue
                lot = self.mapping[token][1]
                if bar.vol<0 or bar.vol%lot or (token not in INDEX and bar.vol==0):
                    continue
                # Packet OI is current, not the sealed minute's OI. Never attach it.
                row = (bar.open,bar.high,bar.low,bar.close,bar.vol/lot,None)
                with self.ws_lock:
                    stored = self.sealed.setdefault(token,{})
                    if t in stored and stored[t]!=row:
                        stored[t] = None
                        self.drift += 1
                        continue
                    stored[t] = row
                if self.compared.get(token)!=t and self.compare(token,t,bar.close,bar.vol) is not None:
                    self.compared[token] = t

    def compare(self, token, t, close, units):
        if (token,t) in self.used:
            return None  # Never let a repaired minute validate itself.
        bar = self.depth.minutes.signal(token,t)
        if bar is None:
            stream = self.depth.growth_minutes
            if stream:
                with stream.lock:
                    bar = stream.closed.get(token,{}).get(t)
                    factor = stream.scale.get(token)
                    if not factor or not bar:
                        return None
                    bar = (*bar[:4],bar[4]*factor)
        if bar is None:
            return None
        same = abs(bar[3]-close)<.001 and (token in INDEX or bar[4]==units)
        if same:
            self.matches += 1
        else:
            self.drift += 1
        return same

    def run(self):
        backoff = 2
        while not self.stop.is_set() and not self.invalid and self.now().date()==self.day:
            ws = None
            try:
                if not self.mapping:
                    self.prepare()
                ws = self.socket()
                ws.settimeout(1)
                keys = {}
                refresh = 0
                last = time.monotonic()
                while not self.stop.is_set() and not self.invalid:
                    clock = time.monotonic()
                    if clock>=refresh:
                        if getattr(self, "partial", False):
                            from src.data.real_option_feed import _READY
                            if _READY.is_set():
                                self.mapping = {}
                                break
                        additions = [(k,t) for k,t in self.wanted().items() if k not in keys]
                        batch = dict(additions[:min(100,max(0,1500-len(keys)))])
                        if batch:
                            ws.send_binary(json.dumps(dict(guid=str(time.time_ns()),method="sub",
                                data=dict(mode="full",instrumentKeys=list(batch)))).encode())
                            keys.update(batch)
                        refresh = clock+1
                    import websocket
                    try:
                        packet = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        if clock-last>30 and 555<=self.now().hour*60+self.now().minute<930:
                            break
                        continue
                    if not packet:
                        break
                    if isinstance(packet,bytes):
                        self.observe(packet,keys)
                        last = time.monotonic()
                        backoff = 2
            except Exception as exc:
                print("[Upstox] observer unavailable",type(exc).__name__)
            finally:
                if ws:
                    try:
                        ws.close(timeout=1)
                    except Exception:
                        pass
            if self.invalid or self.stop.wait(backoff):
                return
            backoff = min(60,backoff*2)

    def confirmed(self, token, end, deadline, start=None):
        """Calibrate against independent sealed Angel minutes before any use."""
        now = self.now()
        boundary = now.replace(second=0,microsecond=0)
        if (self.invalid or self.stop.is_set() or token not in self.mapping or now.date()!=self.day
                or end.date()!=self.day or end>=boundary or time.monotonic()>=deadline):
            return {}
        key,lot = self.mapping[token]
        if start is not None:
            with self.ws_lock:
                streamed = dict(self.sealed.get(token,{}))
            if all(streamed.get(start+i*MIN) for i in range((end-start)//MIN+1)):
                if self.agrees(token,end,streamed,lot):
                    return streamed
        if not self.lock.acquire(timeout=max(0,min(.2,deadline-time.monotonic()))):
            return {}
        try:
            cached, data = self.cache.get(token,(None,{}))
            if cached!=boundary or end not in data:
                left = min(2.,deadline-time.monotonic())
                if time.monotonic()<self.next_read or left<.25:
                    return {}
                self.next_read = time.monotonic()+.6
                path = "historical-candle/intraday/"+quote(key,safe="")+"/minutes/1"
                raw = self.get(path,left)["candles"]
                data = parse(raw,self.day,lot,token in INDEX,boundary)
                self.cache[token] = boundary,data
        finally:
            self.lock.release()
        if end not in data or time.monotonic()>=deadline:
            return {}
        return data if self.agrees(token,end,data,lot) else {}

    def agrees(self, token, end, data, lot):
        checks = []
        for i in range(11):
            t = end-i*MIN
            if data.get(t):
                test = self.compare(token,t,data[t][3],data[t][4]*lot)
                if test is False:
                    self.rejected += 1
                    return False
                if test:
                    checks.append(t)
                    if len(checks)==2:
                        return True
        self.rejected += 1
        return False

    def repair(self, token, start, end, exchange, deadline, primary):
        """Fill holes only, never replace observed bars or extend a signal deadline."""
        token = str(token)
        if (exchange!=("NSE" if token in INDEX else "NFO") or start.date()!=self.day
                or end.date()!=self.day or start>end):
            return primary
        last = min(end,self.now().replace(second=0,microsecond=0)-MIN)
        if last<start:
            return primary
        missing = {(token,t) for i in range((last-start)//MIN+1)
                   if (t:=start+i*MIN) not in primary and 555<=t.hour*60+t.minute<930}
        if not missing:
            return primary
        with self.audit_lock:
            self.gaps.update(missing)
        try:
            data = self.confirmed(token,last,deadline,start)
            if not data:
                return primary
            for t,bar in primary.items():
                if t<=last and data.get(t) and (abs(data[t][3]-bar[3])>.001 or
                                               (token not in INDEX and data[t][4]!=bar[4])):
                    self.rejected += 1
                    return primary
            additions = {t:r[:5] for t,r in data.items() if r and start<=t<=last and t not in primary}
            if additions and time.monotonic()<deadline:
                with self.audit_lock:
                    self.used.update((token,t) for t in additions)
                    self.repairs = len(self.used)
                    for t in additions:
                        self.sources.setdefault((token,t),exchange)
                print("[Upstox] sealed recovery",token,len(additions),start,last)
                return dict(sorted({**additions,**primary}.items()))
        except Exception as exc:
            print("[Upstox] recovery unavailable",type(exc).__name__)
        return primary

    def oi(self, token, end, deadline):
        try:
            data = self.confirmed(str(token),end,deadline)
            if end in data and data[end][5]>0 and time.monotonic()<deadline:
                return data[end][5]
        except Exception as exc:
            print("[Upstox] OI unavailable",type(exc).__name__)
        return None

    def evidence(self):
        # Same instrument-minute can be requested repeatedly or on both shifts.
        # Only record sealed candles actually returned to a caller, never OI,
        # overlap samples or mere WebSocket observations.
        def key(item):
            return item[0]+"@"+item[1].strftime("%H:%M")
        with self.audit_lock:
            return dict(day=str(self.day),denied=self.invalid,mapped=len(self.mapping),
                        minutes=sorted(self.tick_minutes),matches=self.matches,
                        drift=self.drift,blocked=self.rejected,
                        gaps=sorted(map(key,self.gaps)),
                        supplied={key(pair):exchange for pair,exchange in self.sources.items()})

    def status(self):
        fresh = self.last_packet and 0<=(self.now()-self.last_packet).total_seconds()<=15
        state = "access denied" if self.invalid else ("live" if fresh else "waiting for ticks")
        return (f"🛰 Upstox {state} · matches {self.matches} · drift {self.drift} · "
                f"recovered {self.repairs} · blocked {self.rejected}")

    def close(self):
        self.stop.set()
        if self.thread.is_alive():
            self.thread.join(timeout=2)


def configured(depth, notify):
    token = os.environ.get("UPSTOX_ANALYTICS_TOKEN","").strip()
    if token:
        return Backup(token,depth,notify)


def verify():
    """After-hours credential check. No orders, no printing credentials or redirect URLs."""
    backup = configured(None,lambda _:None)
    if not backup:
        print("Upstox optional · token absent · Angel only")
        return
    try:
        backup.get("historical-candle/intraday/NSE_INDEX%7CNifty%2050/minutes/1",6)
        socket = backup.socket()
        socket.close(timeout=1)
        print("Upstox Analytics WebSocket handshake passed")
        backup.prepare()
        for held in saved_contracts():
            if str(held["token"]) not in backup.mapping:
                raise ValueError("Held instrument absent from backup")
        print("Upstox held contract mapping verified")
    except Exception as exc:
        raise RuntimeError("Upstox verification error: "+type(exc).__name__) from None
