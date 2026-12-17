"""Paced historical requests for the live paper portfolio, using completed IST minutes."""
from datetime import timedelta
from pathlib import Path
import json
import time
import threading
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

from config import config
from src.data.paper_depth import ist_now


class Deadline(Exception):
    pass


def nfo_quantity(raw_lots, contract):
    """Angel NFO minute candles count contracts. Depth and risk limits use units.

    Convert only the broker candle response. Do not convert index volume, OI,
    depth, external parquet data or previously normalized cache rows.
    """
    lot = int(contract.get("lotsize") or 0)
    if lot <= 0 or contract.get("exch_seg","NFO") != "NFO":
        raise ValueError("Missing NFO lot or wrong exchange")
    lots = pd.to_numeric(raw_lots, errors="raise")
    if lots.isna().any() or (lots < 0).any() or (lots % 1 != 0).any():
        raise ValueError("Invalid NFO candle volume")
    return lots * lot


class CandleFeed:
    """One session, one rate budget. No broker or order operations."""
    def __init__(self, api, now=ist_now, sleep=time.sleep, clock=time.monotonic):
        self.read = api.getCandleData
        self.pacing = threading.Lock()
        self.shared_batch = None
        self.parallel_books = False
        self.now, self.sleep, self.clock = now, sleep, clock
        self.ready = 0.
        self.throttles = 0
        self.cache = {}
        self.requests = 0
        self.hits = 0
        self.scan = None
        self.spot_seeded = False
        self.depth = None
        self.spot_status = "no current candle"

    def request(self, params, deadline):
        # Serialize request starts, including retries. Only network waits overlap.
        while True:
            with self.pacing:
                wait = max(0., self.ready - self.clock())
                if self.now() + timedelta(seconds=wait) >= deadline:
                    raise Deadline
                if not wait:
                    self.requests += 1
                    swing = (self.parallel_books and params["exchange"] == "NFO"
                             and params["todate"].endswith(" 14:59"))
                    self.ready = self.clock() + (1.15 if swing else .55)
                    break
            # A throttled response may extend the cooldown while we sleep.
            self.sleep(wait)
        start = self.clock()
        status = "ok"
        try:
            result = self.read(params)
            if not result or not result.get("status"):
                raise ValueError(str((result or {}).get("message", "unavailable")))
            return result
        except Exception as exc:
            if any(x in str(exc).lower() for x in ("exceeding access", "too many", "rate limit", "429")):
                with self.pacing:
                    self.throttles += 1
                    # Count network transit toward the swing retry interval.
                    retry = max(start + 2.6, self.clock() + 1.15) if swing else self.clock() + 2.6
                    self.ready = max(self.ready, retry)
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
        boundary = pd.Timestamp(params["todate"]).to_pydatetime()+timedelta(minutes=1)
        decision = any(entry_due(k,boundary) for k in ("p1","p2","p3","p4"))
        deadline = min(self.now()+timedelta(seconds=30),boundary+timedelta(seconds=35)) if decision else self.now()+timedelta(seconds=14)
        before = self.throttles
        for attempt in range(9 if decision else 3):
            try:
                result = self.request(params, deadline)
            except Deadline:
                break
            if result and result.get("data"):
                # A successful API response can still lag by a minute.
                last = pd.Timestamp(result["data"][-1][0]).tz_localize(None)
                if last >= pd.Timestamp(params["todate"]):
                    self.spot_status = f"confirmed on attempt {attempt+1}"
                    return result
                self.ready = self.clock()+1.0
        self.spot_status = f"spot unavailable after {self.throttles-before} throttles"
        return None

    def bars(self, contract, start, end, deadline):
        token = str(contract["token"])
        if end >= self.now().replace(second=0, microsecond=0):
            raise ValueError("Incomplete minute")
        old = self.cache.get(token)
        first = start
        key = (start.date(), start.time(), contract.get("symbol"), int(contract.get("lotsize") or 0))
        if old and old[0] == key:
            if old[1] >= end and end in old[2].index:
                self.hits += 1
                return old[2].loc[start:end]
            if old[1] < end:
                first = max(start, old[1]-timedelta(minutes=1))
        result = self.request(dict(exchange="NFO", symboltoken=token, interval="ONE_MINUTE",
                                   fromdate=first.strftime("%Y-%m-%d %H:%M"),
                                   todate=end.strftime("%Y-%m-%d %H:%M")), deadline)
        if result is None:
            return None
        frame = pd.DataFrame(result.get("data") or [], columns=["timestamp","open","high","low","close","volume"])
        frame.index = pd.to_datetime(frame.pop("timestamp")).dt.tz_localize(None)
        frame = frame[(frame.index >= first) & (frame.index <= end)]
        frame["volume"] = nfo_quantity(frame["volume"],contract)
        if old and old[0] == key:
            frame = pd.concat([old[2],frame])
        frame = frame[~frame.index.duplicated(keep="last")].sort_index()
        if end in frame.index:
            self.cache[token] = (key,frame.index[-1],frame)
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
        if self.depth is not None:
            # Pre-subscribe the full universe, preserving candle quota for actual signals.
            return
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

    def shortlist(self, contracts, start, end, deadline, target, floor, budget):
        """Use actual last trades to rank the grid. REST confirms every potential winner.

        Unobserved contracts cannot be eliminated. Any price disagreement invalidates
        the optimization and forces the full historical grid.
        """
        from src.data.real_option_feed import is_liquid_real_bar
        if self.depth is None or len(contracts) != self.scan["expected"]:
            return None
        def score(price):
            return -price if target is None else abs(price-target)
        observed = {}
        for k,c in contracts.items():
            price = self.depth.boundary_price(c["token"],end)
            if price is not None:
                observed[k] = price
        self.scan["stream_closes"] = len(observed)
        if not observed:
            return None
        checked = {}
        winner = None
        priority = sorted(contracts,key=lambda k: score(observed[k]) if k in observed else float("inf"))
        for k in priority:
            c = contracts[k]
            lot = int(c.get("lotsize") or 0)
            if lot <= 0:
                return None
            p = observed.get(k)
            if p is not None and (not floor <= p <= budget/lot or
                                  (getattr(self,"book","A") == "A" and winner is not None and score(p) > winner)):
                continue
            df = self.bars(c,start,end,deadline)
            if df is None or end not in df.index:
                return None
            row = df.loc[end]
            close = float(row["close"])
            if p is not None and abs(close-p) > .001:
                self.scan["stream_mismatch"] = True
                return None
            checked[k] = (df,c["symbol"],"Real Option Tick",c)
            from src.data.paper_depth import MarketDepth
            if isinstance(self.depth,MarketDepth):
                row = row.copy()
                row["oi"] = self.depth.signal_oi(c["token"],end)
            if (floor <= close <= budget/lot and
                    is_liquid_real_bar(row,min_volume=lot,allow_zero_oi=True)):
                winner = min(winner,score(close)) if winner is not None else score(close)
        if winner is None:
            return None
        self.scan["received"] = len(checked)
        self.scan["screened"] = len(contracts)-len(checked)
        return checked


    def completed_grid(self, date, strikes, side, rank, start, end, deadline):
        """Share completed minute data only. Each book ranks and fills independently."""
        from src.data.real_option_feed import get_option_contract_by_rank
        key = (date,tuple(strikes),side,rank,start,end)
        if self.shared_batch and self.shared_batch[0] == key:
            _,rows,stats = self.shared_batch
            self.scan.update(stats,shared_grid=True)
            self.hits += len(rows)
            if self.now() >= deadline:
                self.scan["reason"] = "Shared strike scan late"
                return {}
            return rows

        started = self.clock()
        requests_before = self.requests
        contracts = {k:get_option_contract_by_rank(date,k,side,expiry_rank=rank) for k in strikes}
        rows = {}
        durations = {}
        def read(k):
            c = contracts[k]
            before = self.clock()
            try:
                bars = self.bars(c,start,end,deadline)
                if bars is None or end not in bars.index:
                    return None
                return bars,c["symbol"],"Real Option Tick",c
            except Deadline:
                return None
            finally:
                durations[str(k)] = round((self.clock()-before)*1000)

        valid = [k for k,c in contracts.items() if c and str(c.get("token","")).isdigit()]
        if len({str(contracts[k]["token"]) for k in valid}) != len(valid):
            self.scan["reason"] = "Duplicate strike tokens"
            self.scan["missing"] = len(strikes)
            return {}
        with ThreadPoolExecutor(max_workers=3) as pool:
            # A single contract can be throttled repeatedly while time remains.
            # Pace every retry and keep the original hard cutoff for both books.
            for _ in range(7):
                pending = [k for k in valid if k not in rows]
                if not pending or self.now() >= deadline:
                    break
                for k,result in zip(pending,pool.map(read,pending)):
                    if result is not None:
                        rows[k] = result
        missing = [k for k in strikes if k not in rows]
        stats = dict(received=len(rows),missing_strikes=missing,
                     grid_requests=self.requests-requests_before,grid_ms=round((self.clock()-started)*1000),
                     strike_elapsed_ms=durations)
        if missing or self.now() >= deadline:
            stats["missing"] = len(missing)
            stats["reason"] = f"Strike scan incomplete or late ({len(rows)}/{len(strikes)} read)"
            rows = {}
        self.shared_batch = (key,rows,stats)
        self.scan.update(stats,shared_grid=False)
        return rows

    def chain(self, date, strikes, side, rank, start, end, *, target=None, floor=0., budget=None):
        from src.data.real_option_feed import get_option_contract_by_rank
        deadline = end + timedelta(minutes=1,seconds=config.PAPER_MAX_ENTRY_SECONDS-config.PAPER_TIMEOUT_SECONDS-1)
        results = {}
        self.scan = dict(direction=side, expected=len(strikes), received=0, liquid=0,
                         reason="No eligible option", signal=end.isoformat())
        if (self.parallel_books and rank == 2 and end.hour == 14 and end.minute == 59
                and target is not None and floor == config.DYNAMIC_MIN_PREMIUM):
            # Swing rankings only need the completed signal minute.
            return self.completed_grid(date,strikes,side,rank,end-timedelta(minutes=1),end,deadline)
        pending = list(strikes)
        try:
            if self.depth is not None and budget:
                instruments = {k:get_option_contract_by_rank(date,k,side,expiry_rank=rank) for k in strikes}
                valid = {k:c for k,c in instruments.items() if c and str(c.get("token","")).isdigit()}
                short = self.shortlist(valid,start,end,deadline,target,floor,budget)
                if short and self.now() < deadline:
                    return short
            if self.parallel_books:
                # VWAP and volume ranking require the full session. Never share a
                # book-specific shortlist, only the unranked full fallback grid.
                return self.completed_grid(date,strikes,side,rank,start,end,deadline)
            for _ in range(3):
                for k in pending.copy():
                    contract = get_option_contract_by_rank(date,k,side,expiry_rank=rank)
                    if not contract or not str(contract.get("token","")).isdigit():
                        continue
                    df = self.bars(contract,start,end,deadline)
                    if df is None or end not in df.index:
                        continue
                    pending.remove(k)
                    self.scan["received"] += 1
                    results[k] = (df,contract["symbol"],"Real Option Tick",contract)
                if not pending:
                    break
        except Deadline:
            self.scan["reason"] = "Strike scan reached safety deadline"
        if pending or self.now() >= deadline:
            self.scan["missing_strikes"] = pending
            self.scan["missing"] = len(pending)
            self.scan["reason"] = f"Strike scan incomplete or late ({len(results)}/{len(strikes)} read)"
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
    from src.paper_books import filename
    path = Path("data") / filename("paper_scans.jsonl", event.get("book","A"))
    path.parent.mkdir(exist_ok=True)
    with path.open("a",encoding="utf8") as out:
        out.write(json.dumps(event,allow_nan=False)+"\n")
    print("[SCAN]",event.get("book","A"),event["slot"],event["time"],event["reason"])
