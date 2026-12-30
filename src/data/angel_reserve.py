"""Optional SmartAPI standby. No order endpoints exposed to strategies."""
from datetime import datetime, time
import os
import threading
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
        self.reads = 0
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
        # Retry transient SDK transport/decoding failures only outside the
        # session. Live workers have their own deadlines and retry budgets.
        for delay in (0, 3, 10):
            if delay:
                timer.sleep(delay)
            try:
                with self.lock:
                    timer.sleep(max(0,self.last+1.05-timer.monotonic()))
                    self.last=timer.monotonic()
                    result=(self._oi if oi else self._read)(dict(params))
                if not result or not result.get("status"):
                    code=str((result or {}).get("errorcode",""))
                    public=code if code.startswith(("AB","AG")) and code[2:].isdigit() and len(code)<=8 else "unknown"
                    print("[Reserve] History rejected",params["symboltoken"],public)
                    raise ConnectionError("Reserve history unavailable")
                break
            except (DataException, NetworkError, Timeout, ConnectionError) as exc:
                # SDK messages can include raw responses. Never log them.
                if delay==10 or time(9,12)<=self.owner.now().time()<time(15,35):
                    raise ConnectionError("Angel history transport failed") from None
                print("[Reserve] Retrying history",params["symboltoken"],type(exc).__name__)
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
