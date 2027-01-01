"""Optional SmartAPI standby. No order endpoints exposed to strategies."""
from datetime import datetime, time
import os
import threading
import random
from .history_gate import limited
import math
import time as timer
from .paper_depth import IST
from src.paper_execution import paper_only


class AngelReserve:
    def __init__(self, owner):
        self.owner = owner
        self.ready = threading.Event()
        self.lock = threading.Lock()
        self.last = 0.
        self.cooldown = 0.
        self.slow_until = 0.
        self.reads = 0
        self.throttles = self.history_errors = 0
        self.active = False

    def login(self):
        paper_only()
        import pyotp
        from .smartapi_client import SmartConnect
        key, account, pin, secret = [os.environ["ANGEL_"+k] for k in
                                    ("API_KEY","CLIENT_CODE","PASSWORD","TOTP_SECRET")]
        api = SmartConnect(api_key=key, timeout=5)
        reply = api.generateSession(account,pin,pyotp.TOTP(secret).now())
        if not reply or not reply.get("status"):
            raise ConnectionError("Angel market data unavailable")
        data = reply["data"]
        self.headers = {"Authorization":data["jwtToken"],"x-feed-token":data["feedToken"],
                        "x-api-key":key,"x-client-code":account}
        self._read = api.getCandleData
        self._oi = api.getOIData
        self.last=timer.monotonic()
        self.ready.set()
        print("[Reserve] Angel authentication passed")

    def start(self):
        def run():
            for delay in (0,60,300):
                if self.owner.depth.stop.wait(delay):
                    return
                try:
                    self.login()
                    return
                except Exception as exc:
                    print("[Reserve] Angel unavailable",type(exc).__name__)
        threading.Thread(target=run,daemon=True,name="angel-reserve").start()

    def candles(self, params, oi=False):
        if not self.ready.is_set() or params["interval"]!="ONE_MINUTE":
            raise ConnectionError("Reserve unavailable")
        from SmartApi.smartExceptions import DataException
        from requests.exceptions import ConnectionError as NetworkError, Timeout
        def live():
            return time(9,12)<=self.owner.now().time()<time(15,35)

        # A throttled reserve must not queue a backlog behind the scanner.
        # Preflight can wait, but stop waiting before opening preparations.
        # Longer backoff is reserved for the isolated after-close failover probe.
        probe = os.getenv("NFOP_RESERVE_PROBE")=="1" and self.owner.now().time()>=time(15,35)
        attempts = 4 if probe else 3
        for attempt in range(attempts):
            if attempt:
                pause=max((12,35,75)[attempt-1],self.cooldown-timer.monotonic())
                if live() or (self.owner.now().time()<time(9,12) and
                              (self.owner.now().replace(hour=9,minute=12,second=0)-self.owner.now()).total_seconds()<=pause):
                    raise ConnectionError("Angel history cooldown")
                timer.sleep(pause)
            with self.lock:
                if self.cooldown>timer.monotonic():
                    raise ConnectionError("Angel history cooldown")
                # Space post-close verification reads independently of live
                # pacing. Avoid a burst when probing both candle and OI routes.
                spacing = 8 if self.owner.now().time()>=time(15,35) else 4
                if probe:
                    spacing = (25 if timer.monotonic()<self.slow_until else 14)+random.uniform(0,3)
                timer.sleep(max(0,self.last+(1.05 if live() else spacing)-timer.monotonic()))
                self.last=timer.monotonic()
                reason="unavailable"
                try:
                    result=(self._oi if oi else self._read)(dict(params))
                    if result and result.get("status"):
                        break
                    code=str((result or {}).get("errorcode",""))
                    if limited(code) or limited((result or {}).get("message","")):
                        reason="AB1021"
                    elif code.startswith(("AB","AG")) and code[2:].isdigit() and len(code)<=8:
                        reason=code
                except (DataException, NetworkError, Timeout, ConnectionError) as exc:
                    # The SDK may embed private responses. Retain only the category.
                    reason=type(exc).__name__
                    if limited(exc) or getattr(getattr(exc,"response",None),"status_code",None)==429:
                        reason="AB1021"
                self.history_errors += 1
                if reason=="AB1021":
                    self.throttles += 1
                    delay=15 if live() else 60
                    if probe:
                        delay=(70,120,180,180)[attempt]+random.uniform(0,8)
                        self.slow_until=timer.monotonic()+delay+300
                    self.cooldown=timer.monotonic()+delay
            print("[Reserve] History unavailable",params["symboltoken"],reason,attempt+1,"OI" if oi else "OHLC",flush=True)
            if live() or attempt==attempts-1 or (attempt>=2 and reason!="AB1021"):
                raise ConnectionError("Angel history transport failed")
        start,end=[datetime.fromisoformat(params[k]) for k in ("fromdate","todate")]
        boundary=self.owner.now().replace(second=0,microsecond=0)
        rows={}
        for r in result.get("data") or []:
            stamp = datetime.fromisoformat(r["time"] if oi else r[0])
            if stamp.tzinfo:
                stamp=stamp.astimezone(IST).replace(tzinfo=None)
            if not (start<=stamp<=end and stamp<boundary and time(9,15)<=stamp.time()<time(15,30)):
                continue
            if stamp in rows or stamp.second or stamp.microsecond:
                raise ValueError("Invalid backup minute")
            ts=stamp.replace(tzinfo=IST).isoformat()
            if oi:
                value=float(r["oi"])
                if not math.isfinite(value) or value<0:
                    raise ValueError("Invalid backup OI")
                rows[stamp]=dict(time=ts,oi=value)
            else:
                o,h,l,c,v=map(float,r[1:6])
                if not (0<l<=min(o,c)<=max(o,c)<=h and math.isfinite(h) and v>=0 and v.is_integer()):
                    raise ValueError("Invalid backup OHLCV")
                if params["exchange"]=="NFO" and not v:
                    continue
                rows[stamp]=[ts,o,h,l,c,v]
        self.reads+=1
        return dict(status=True,data=[rows[t] for t in sorted(rows)])

    def take_over(self):
        paper_only()
        self.active=True
        print("[Reserve] Switching to Angel paper feed")
        threading.Thread(target=self.owner.feed.notify,args=(
            "⚠️ Upstox unavailable · switching to Angel One · PAPER",),daemon=True).start()
        # Run on the former primary reader thread. No simultaneous writers.
        self.owner.depth._stream(self.headers,0)
