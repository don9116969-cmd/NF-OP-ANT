"""Paced historical requests for the live paper portfolio, using completed IST minutes."""
from datetime import timedelta
from pathlib import Path
import json
import time

import pandas as pd

from config import config
from src.data.paper_depth import ist_now


class Deadline(Exception):
    pass


class CandleFeed:
    """One session, one rate budget. No broker or order operations."""
    def __init__(self, api, now=ist_now, sleep=time.sleep, clock=time.monotonic):
        self.read = api.getCandleData
        self.now, self.sleep, self.clock = now, sleep, clock
        self.ready = 0.
        self.throttles = 0
        self.cache = {}
        self.requests = 0
        self.hits = 0
        self.scan = None
        self.spot_seeded = False

    def request(self, params, deadline):
        wait = max(0., self.ready - self.clock())
        if self.now() + timedelta(seconds=wait) >= deadline:
            raise Deadline
        if wait:
            self.sleep(wait)
        if self.now() >= deadline:
            raise Deadline
        self.requests += 1
        self.ready = self.clock() + .55
        start = self.clock()
        status = "ok"
        try:
            result = self.read(params)
            if not result or not result.get("status"):
                raise ValueError(str((result or {}).get("message", "unavailable")))
            return result
        except Exception as exc:
            if any(x in str(exc).lower() for x in ("exceeding access", "too many", "rate limit", "429")):
                self.throttles += 1
                self.ready = self.clock() + 2.6
                status = "throttled"
            else:
                status = type(exc).__name__
            return None
        finally:
            print(f"[CANDLES] {params['exchange']} {status} {self.clock()-start:.2f}s")

    def getCandleData(self, params):
        # Exit bars share the same pacing as spot, warming and strike selection.
        return self.request(params,self.now()+timedelta(seconds=5))

    def spot(self, params):
        deadline = self.now() + timedelta(seconds=14)
        for _ in range(3):
            try:
                result = self.request(params, deadline)
            except Deadline:
                break
            if result and result.get("data"):
                # A successful API response can still lag by a minute.
                last = pd.Timestamp(result["data"][-1][0]).tz_localize(None)
                if last >= pd.Timestamp(params["todate"]):
                    return result
                self.ready = self.clock()+1.0
        return None

    def bars(self, contract, start, end, deadline):
        token = str(contract["token"])
        if end >= self.now().replace(second=0, microsecond=0):
            raise ValueError("Incomplete minute")
        old = self.cache.get(token)
        first = start
        key = (start.date(), start.time())
        if old and old[0] == key:
            if old[1] >= end:
                self.hits += 1
                return old[2].loc[start:end]
            first = max(start, old[1]-timedelta(minutes=1))
        result = self.request(dict(exchange="NFO", symboltoken=token, interval="ONE_MINUTE",
                                   fromdate=first.strftime("%Y-%m-%d %H:%M"),
                                   todate=end.strftime("%Y-%m-%d %H:%M")), deadline)
        if result is None:
            return None
        frame = pd.DataFrame(result.get("data") or [], columns=["timestamp","open","high","low","close","volume"])
        frame.index = pd.to_datetime(frame.pop("timestamp")).dt.tz_localize(None)
        frame = frame[(frame.index >= first) & (frame.index <= end)]
        if old and old[0] == key:
            frame = pd.concat([old[2],frame])
        frame = frame[~frame.index.duplicated(keep="last")].sort_index()
        if end in frame.index:
            self.cache[token] = (key,end,frame)
        return frame

    def warm(self, today, spot, now, depth):
        from src.data.real_option_feed import get_option_contract_by_rank
        m = now.hour*60+now.minute-555
        due = m+1
        if config.P4_START_MIN <= due <= config.P4_END_MIN and due%10 == 0:
            rank, target = 2, config.P4_TARGET_PREMIUM
        elif config.P1_START_MIN <= due <= config.P1_END_MIN and due%15 == 0:
            rank, target = 1, config.P1_MAX_BUDGET/config.LOT_SIZE
        elif due == config.P3_SIGNAL_MIN+1:
            rank, target = 2, config.P3_TARGET_PREMIUM
        else:
            return
        step = config.STRIKE_STEP
        atm = round(spot/step)*step
        contracts = []
        for side, sign in (("CE",1),("PE",-1)):
            for i in (range(-6,16) if rank == 1 else range(-2,11)):
                c = get_option_contract_by_rank(today,atm+sign*i*step,side,expiry_rank=rank)
                if c and str(c["token"]).isdigit():
                    contracts.append(c)
        depth.subscribe([c["token"] for c in contracts])
        with depth.condition:
            latest = depth.latest.copy()
        def distance(c):
            q = latest.get(str(c["token"]))
            return abs(q.asks[0][0]-target) if q and q.asks else float("inf")
        # Quotes prioritize warm-up only. Selection still uses the complete original grid.
        end = now.replace(second=0,microsecond=0)-timedelta(minutes=1)
        deadline = now.replace(second=35,microsecond=0)
        for c in sorted(contracts,key=distance)[:6]:
            if self.now() >= deadline:
                break
            try:
                if self.bars(c, now.replace(hour=9,minute=15,second=0,microsecond=0), end, deadline) is None:
                    break
            except Deadline:
                break

    def chain(self, date, strikes, side, rank, start, end):
        from src.data.real_option_feed import get_option_contract_by_rank
        deadline = end + timedelta(minutes=1,seconds=config.PAPER_MAX_ENTRY_SECONDS-config.PAPER_TIMEOUT_SECONDS-1)
        results = {}
        self.scan = dict(direction=side, expected=len(strikes), received=0, liquid=0,
                         reason="No eligible option", signal=end.isoformat())
        pending = list(strikes)
        try:
            for attempt in range(2):
                for k in pending.copy():
                    contract = get_option_contract_by_rank(date,k,side,expiry_rank=rank)
                    if not contract or not str(contract.get("token","")).isdigit():
                        continue
                    df = self.bars(contract,start,end,deadline)
                    if df is None or (end not in df.index and attempt == 0):
                        continue
                    pending.remove(k)
                    if end in df.index:
                        self.scan["received"] += 1
                    results[k] = (df,contract["symbol"],"Real Option Tick",contract)
                if not pending:
                    break
        except Deadline:
            self.scan["reason"] = "Strike scan reached safety deadline"
        if pending or self.now() >= deadline:
            self.scan["missing"] = len(pending)
            if self.scan["reason"] == "No eligible option":
                self.scan["reason"] = "Strike scan incomplete or late"
            return {}
        return results


def entry_due(slot, now):
    m = now.hour*60+now.minute-555
    if slot == "p1":
        return config.P1_START_MIN <= m <= config.P1_END_MIN and m%15 == 0
    if slot == "p4":
        return config.P4_START_MIN <= m <= config.P4_END_MIN and m%10 == 0
    return m == getattr(config,slot.upper()+"_SIGNAL_MIN")+1


def audit_scan(event):
    path = Path("data/paper_scans.jsonl")
    path.parent.mkdir(exist_ok=True)
    with path.open("a",encoding="utf8") as out:
        out.write(json.dumps(event,allow_nan=False)+"\n")
    print("[SCAN]",event["slot"],event["time"],event["reason"])
