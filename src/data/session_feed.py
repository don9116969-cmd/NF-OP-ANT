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
from src.data.stream_minutes import SPOT, MIN, StreamMinutes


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
        self.calibration = {}
        self.ws_hits = 0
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

    def stream(self):
        bars = getattr(self.depth,"minutes",None)
        return bars if self.parallel_books and isinstance(bars,StreamMinutes) else None

    def spot(self, params):
        boundary = pd.Timestamp(params["todate"]).to_pydatetime()+timedelta(minutes=1)
        decision = any(entry_due(k,boundary) for k in ("p1","p2","p3","p4"))
        deadline = min(self.now()+timedelta(seconds=30),boundary+timedelta(seconds=35)) if decision else self.now()+timedelta(seconds=14)
        stream = self.stream() if params.get("symboltoken")==SPOT else None
        ws_start = pd.Timestamp(params["fromdate"]).to_pydatetime() if stream and decision else None
        if stream:
            # Reconcile provisional index highs/lows (including prior WS signals)
            # against broker history at checkpoints and on any gap.
            opening = boundary.replace(hour=9,minute=15)
            if opening < boundary and pd.Timestamp(params["fromdate"]) > opening:
                params = dict(params,fromdate=opening.strftime("%Y-%m-%d %H:%M"))
        before = self.throttles
        for attempt in range(9 if decision else 3):
            # The boundary packet can arrive during a throttled historical read.
            if ws_start and self.spot_seeded and self.now() >= boundary:
                rows = stream.lookup(SPOT,ws_start,boundary-MIN)
                if rows:
                    self.spot_status = f"WS confirmed {len(rows)} completed minutes"
                    return {"status":True,"data":[[row[0].isoformat()+"+05:30",*row[1:]] for row in rows]}
            try:
                result = self.request(params, deadline)
            except Deadline:
                break
            if result and result.get("data"):
                # A successful API response can still lag by a minute.
                last = pd.Timestamp(result["data"][-1][0]).tz_localize(None)
                if last >= pd.Timestamp(params["todate"]):
                    if stream:
                        samples = [(pd.Timestamp(r[0]).tz_localize(None),float(r[4]),0,tuple(map(float,r[1:4])))
                                   for r in result["data"][-12:] if pd.Timestamp(r[0]).tz_localize(None)<boundary]
                        stream.reconcile(SPOT,samples,1)
                    self.spot_status = f"confirmed on attempt {attempt+1}"
                    return result
                self.ready = self.clock()+1.0
        self.spot_status = f"spot unavailable after {self.throttles-before} throttles"
        return None

    def bars(self, contract, start, end, deadline, *, refresh=False):
        token = str(contract["token"])
        if end >= self.now().replace(second=0, microsecond=0):
            raise ValueError("Incomplete minute")
        old = self.cache.get(token)
        first = start
        key = (start.date(), start.time(), contract.get("symbol"), int(contract.get("lotsize") or 0))
        stream = self.stream()
        prefix = old and old[0] == key
        if stream and not refresh and (not prefix or old[1] < end):
            # A REST prefix supplies VWAP history after late startup or handover.
            begin = old[1]+MIN if prefix else start
            if (start.hour,start.minute,end.hour,end.minute)==(14,58,14,59):
                begin = end
            local = stream.lookup(token,begin,end)
            if local:
                df = pd.DataFrame(local,columns=["timestamp","open","high","low","close","volume"]).set_index("timestamp")
                self.ws_hits += 1
                return pd.concat([old[2],df]) if prefix else df
        if prefix and not refresh:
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
        if stream and not frame.empty:
            samples = [(r.Index,r.close,r.volume,(r.open,r.high,r.low)) for r in frame.sort_index().tail(6).itertuples()]
            stream.reconcile(token,samples,int(contract["lotsize"]))
        if prefix and not refresh:
            frame = pd.concat([old[2],frame])
        frame = frame[~frame.index.duplicated(keep="last")].sort_index()
        if end in frame.index:
            self.cache[token] = (key,frame.index[-1],frame)
        return frame

    def calibrate(self, today, spot, now, depth, lookup):
        """Rotate one historical read outside scan windows. Prefer near-budget contracts."""
        stream = self.stream()
        if (not stream or now.second >= 28 or now.hour < 9 or now.strftime("%H:%M") < "09:18"
                or now.hour >= 15 or any(entry_due(k,now) for k in ("p1","p2","p3","p4"))):
            return
        end = now.replace(second=0,microsecond=0)-MIN
        opening = end.replace(hour=9,minute=15)
        # Keep P4 warm until its last window, overlapping P1 preparation.
        rank = 2 if now.hour < 11 or (now.strftime("%H:%M")<"12:15" and now.minute%2) or now.strftime("%H:%M") >= "14:30" else 1
        atm = round(spot/config.STRIKE_STEP)*config.STRIKE_STEP
        choices = []
        with stream.lock:
            calibrated = set(stream.scale)
        with depth.condition:
            latest = depth.latest.copy()
        for side,sign in (("CE",1),("PE",-1)):
            for i in (range(-2,11) if rank == 2 else range(-6,16)):
                c = lookup(today,atm+sign*i*config.STRIKE_STEP,side,expiry_rank=rank)
                if not c:
                    continue
                token = str(c["token"])
                q = latest.get(token)
                if not q or not q.asks or abs((now-q.timestamp).total_seconds()) > 8:
                    continue
                price = q.asks[0][0]
                if not 0 < price < float("inf"):
                    continue
                last = self.calibration.get((stream.generation,token))
                if last and end-last < 12*MIN:
                    continue
                # Visit the entire signal grid before refreshing a healthy token.
                # Repeated throttles on a favourite must not starve the remaining strikes.
                priority = (token in calibrated, last is not None, abs(price-(83 if rank==2 else 130)))
                choices.append((priority,token,c))
        if choices:
            _,token,c = min(choices,key=lambda item:item[0])
            generation = stream.generation
            frame = self.bars(c,opening,end,now.replace(second=35,microsecond=0),refresh=True)
            # A throttled or mismatched read gets another chance before the next window.
            success = frame is not None and end in frame.index and stream.signal(token,end)
            self.calibration[generation,token] = end if success else end-9*MIN

    def warm(self, today, spot, now, depth):
        from src.data.real_option_feed import get_option_contract_by_rank
        m = now.hour*60+now.minute-555
        if self.stream():
            # Subscribe before the entire signal minute and refresh at its start.
            # The 12:15 boundary needs both expiry ranks, including after spot drift.
            step = config.STRIKE_STEP
            atm = round(spot/step)*step
            upcoming = [now+MIN,now+2*MIN]
            ranks = set()
            for stamp in upcoming:
                if entry_due("p1",stamp):
                    ranks.add(1)
                if any(entry_due(k,stamp) for k in ("p2","p3","p4")):
                    ranks.add(2)
            if ranks:
                tokens = set()
                for rank in ranks:
                    for side,sign in (("CE",1),("PE",-1)):
                        for i in (range(-6,16) if rank==1 else range(-2,11)):
                            c = get_option_contract_by_rank(today,atm+sign*i*step,side,expiry_rank=rank)
                            if c and str(c["token"]).isdigit():
                                tokens.add(str(c["token"]))
                depth.subscribe(tokens)
                if any(entry_due(k,upcoming[0]) for k in ("p1","p2","p3","p4")):
                    return
            return self.calibrate(today,spot,now,depth,get_option_contract_by_rank)
        due = m+1
        if config.P4_START_MIN <= due <= config.P4_END_MIN and due%10 == 0:
            rank, target = 2, config.P4_TARGET_PREMIUM
        elif config.P1_START_MIN <= due <= config.P1_END_MIN and due%15 == 0:
            rank, target = 1, config.P1_MAX_BUDGET/config.LOT_SIZE
        elif due == config.P3_SIGNAL_MIN+1:
            rank, target = 2, config.P3_TARGET_PREMIUM
        else:
            return self.calibrate(today,spot,now,depth,get_option_contract_by_rank)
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


    def swing_losers(self,rows,pending,contracts,end,target,floor,budget):
        """Only P2/P3 use absolute premium distance. Never prune ties."""
        from src.data.real_option_feed import is_liquid_real_bar
        scores = []
        for frame,_,_,contract in rows.values():
            bar = frame.loc[end]
            lot = int(contract.get("lotsize") or 0)
            price = float(bar["close"])
            if (lot>0 and floor<=price<=budget/lot and bar.get("oi",0)>=10000
                    and is_liquid_real_bar(bar,min_volume=max(65,lot),allow_zero_oi=False)):
                scores.append(abs(price-target))
        if not scores:
            return []
        best = min(scores)
        skipped = []
        for k in pending:
            token = str(contracts[k]["token"])
            if token in self.stream().rejected:
                continue
            bar = self.stream().signal(token,end)
            price = bar[3] if bar else self.depth.confirmed_close(token,end)
            if price is not None and price>0 and abs(price-target)>best:
                skipped.append(k)
        return skipped

    def completed_grid(self, date, strikes, side, rank, start, end, deadline, floor=0., budget=None, swing_target=None):
        """Share completed minute data only. Each book ranks and fills independently."""
        from src.data.real_option_feed import get_option_contract_by_rank
        stream = self.stream()
        generation = stream.generation if stream else None
        key = (date,tuple(strikes),side,rank,start,end,floor,budget,generation,swing_target)
        live = getattr(self,"ws_only",False)
        if live and not self.depth.connected.is_set():
            self.scan.update(reason="WS disconnected before strike scan", missing=len(strikes))
            return {}
        # Configuration B: identical P2/P3 swing grids can reuse a verified
        # signal snapshot. Never share the cash check, order or executable bid/ask.
        swing = live and self.book=="E" and swing_target is not None
        reuse = (swing and getattr(self,"scan_slot",None)=="p2"
                 and getattr(self,"batch_slot",None)=="p3" and not self.history_error
                 and not stream.rejected and self.shared_batch and self.shared_batch[1])
        if self.shared_batch and self.shared_batch[0] == key and (not live or reuse):
            _,rows,stats = self.shared_batch
            self.scan.update(stats,shared_grid=True)
            if live:
                self.scan.update(grid_ms=0,grid_requests=0,ws_rows=0,strike_elapsed_ms={})
                self.batch_slot=None
            self.hits += len(rows)
            if self.now() >= deadline:
                self.scan["reason"] = "Shared strike scan late"
                return {}
            return rows

        started = self.clock()
        requests_before = self.requests
        contracts = {k:get_option_contract_by_rank(date,k,side,expiry_rank=rank) for k in strikes}
        ws_before = self.ws_hits
        if live:
            self.failures.clear()
        screened = []
        inactive = []
        rows = {}
        durations = {}
        def read(k):
            c = contracts[k]
            before = self.clock()
            try:
                bars = (self.bars(c,start,end,deadline,selection=True)
                        if getattr(self,"ws_only",False) else self.bars(c,start,end,deadline))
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
        if stream and budget:
            # Price bounds are common to A and B. Never use A's score to prune B.
            for k in valid:
                c = contracts[k]
                token = str(c["token"])
                bar = stream.signal(token,end)
                price = bar[3] if bar else None
                if price is None and token not in stream.rejected:
                    # An uncalibrated token can only be ruled out when the first
                    # post-boundary snapshot confirms the identical prior trade.
                    price = self.depth.confirmed_close(token,end)
                # A sealed Final E minute with known insufficient OI cannot
                # win, even when the session VWAP history is incomplete.
                low_oi = (live and self.book=="E" and bar and bar[5] is not None
                          and 0 < bar[5] < 10000)
                if low_oi:
                    self.scan["oi_screened"] = self.scan.get("oi_screened",0)+1
                    screened.append(k)
                    continue
                if price is not None and int(c.get("lotsize") or 0)>0 and (price < floor or price*int(c["lotsize"]) > budget):
                    screened.append(k)
            valid = [k for k in valid if k not in screened]
        with ThreadPoolExecutor(max_workers=3) as pool:
            # Live readers wait briefly for the minute boundary. Historical
            # readers use their own paced retries under the same deadline.
            # Wait for late SNAP only until 3s past the actual boundary.
            # Do not add a second fixed delay when spot sealing was slow.
            seal_limit = end+MIN+timedelta(seconds=3)
            for attempt in range(31 if live else 7):
                pending = [k for k in valid if k not in rows and k not in screened]
                if not pending:
                    break
                if attempt and live:
                    if self.book=="E" and swing_target is not None and budget and rows:
                        losers = self.swing_losers(rows,pending,contracts,end,swing_target,floor,budget)
                        if losers:
                            self.scan.setdefault("rank_screened",[]).extend(losers)
                            screened.extend(losers)
                            pending = [k for k in pending if k not in losers]
                            if not pending:
                                break
                    if self.now()>=seal_limit:
                        break
                    self.sleep(.1)
                if getattr(self,"ws_only",False):
                    for k in pending:
                        token = str(contracts[k]["token"])
                        if stream.inactive(token,end):
                            screened.append(k)
                            inactive.append(k)
                        elif attempt:
                            bar = stream.signal(token,end)
                            lot = int(contracts[k].get("lotsize") or 0)
                            price = bar[3] if bar else (self.depth.confirmed_close(token,end)
                                                       if token not in stream.rejected else None)
                            if price is not None and lot>0 and budget and (price<floor or price*lot>budget):
                                screened.append(k)
                    pending = [k for k in pending if k not in screened]
                if not pending or self.now() >= deadline:
                    break
                for k,result in zip(pending,pool.map(read,pending)):
                    if result is not None:
                        rows[k] = result
        missing = [k for k in strikes if k not in rows and k not in screened]
        repair = getattr(self,"grid_repair",None)
        if (live and missing and repair and all(k in valid for k in missing)
                and not self.history_error and self.depth.connected.is_set()
                and generation == stream.generation and self.now() < deadline):
            from src.data.history_gate import history
            calls, throttled = history.calls, history.throttles
            with stream.lock:
                self.scan["sealed_volume_units"] = {
                    str(k):stream.totals.get(str(contracts[k]["token"]),{}).get(end)
                    for k in missing
                }
            repaired, excluded = repair(contracts,missing,start,end,deadline,floor,budget)
            # The same paced lane serves F1, held positions and strike recovery.
            self.scan["shared_history_calls"] = history.calls-calls
            self.scan["shared_history_throttles"] = history.throttles-throttled
            self.scan["repaired_volume_units"] = {
                str(k):int(row[0].volume.sum()) for k,row in repaired.items()
            }
            rows.update(repaired)
            screened.extend(excluded)
            inactive.extend(k for k in missing if k not in repaired and k not in excluded
                            and stream.inactive(str(contracts[k]["token"]),end))
            screened.extend(k for k in inactive if k not in screened)
            self.scan["repaired_strikes"] = sorted(repaired)
            self.scan["history_screened"] = excluded
            missing = [k for k in missing if k not in rows and k not in screened]
        if (stream and generation != stream.generation) or (live and (self.history_error or not self.depth.connected.is_set())):
            missing = list(strikes)
        if stream:
            self.scan["ws_state"] = stream.summary()
        stats = dict(received=len(rows),missing_strikes=missing,screened=len(screened),
                     ws_rows=self.ws_hits-ws_before,screened_strikes=screened,
                     grid_requests=self.requests-requests_before,grid_ms=round((self.clock()-started)*1000),
                     strike_elapsed_ms=durations)
        if inactive:
            stats["zero_volume_strikes"] = inactive
        if len(screened) == len(strikes):
            stats["reason"] = ("All strikes outside OI, price or volume limits" if self.scan.get("oi_screened") else
                               "All strikes outside premium limits or confirmed zero volume"
                               if inactive else "All confirmed strike prices outside premium limits")
        if missing or self.now() >= deadline:
            stats["missing"] = len(missing)
            if live:
                stats["ws_failures"] = dict(self.failures)
            stats["reason"] = f"Strike scan incomplete or late ({len(rows)+len(screened)}/{len(strikes)} checked)"
            rows = {}
        self.batch_slot = getattr(self,"scan_slot",None) if swing and not stream.rejected else None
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
            return self.completed_grid(date,strikes,side,rank,end-MIN,end,deadline,floor,budget,swing_target=target)
        if self.stream():
            return self.completed_grid(date,strikes,side,rank,start,end,deadline,floor,budget)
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
