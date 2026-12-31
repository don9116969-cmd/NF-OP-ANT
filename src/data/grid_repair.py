"""Bounded read-only repair for missing completed Final E strike candles."""
from concurrent.futures import ThreadPoolExecutor
from datetime import time, timedelta
from math import isfinite
from time import monotonic, sleep

import pandas as pd

from src.data.history_gate import history, purpose
from src.data.session_feed import nfo_quantity

MIN = timedelta(minutes=1)


class GridRepair:
    def __init__(self, feed, download, fetch_oi, service):
        self.feed, self.download = feed, download
        self.fetch_oi, self.service = fetch_oi, service

    def signal_oi(self, token, end, limit):
        backup = getattr(self.feed,"backup",None)
        if not backup:
            return self.primary_oi(token,end,limit)
        try:
            value = self.primary_oi(token,end,limit)
        except (TimeoutError,ConnectionError):
            value = None
        return value if value is not None else backup.oi(token,end,limit)

    def primary_oi(self, token, end, limit):
        value = self.feed.depth.signal_oi(token, end)
        if value is not None or self.fetch_oi is None:
            return value
        params = dict(exchange="NFO", symboltoken=token, interval="ONE_MINUTE",
                      fromdate=(end-MIN).strftime("%Y-%m-%d %H:%M"),
                      todate=end.strftime("%Y-%m-%d %H:%M"))
        result = history.read(self.fetch_oi, params, attempts=1, deadline=limit)
        values = []
        if result and result.get("status"):
            for item in result["data"]:
                ts = pd.Timestamp(item["time"])
                if ts.tzinfo:
                    ts = ts.tz_convert("Asia/Kolkata").tz_localize(None)
                if ts == end:
                    values.append(float(item["oi"]))
        return values[0] if len(values) == 1 else None

    @purpose("strike_grid")
    def read(self, contracts, missing, start, end, limit, floor, budget):
        # Revisit unresolved strikes only. Preserve the same sealed signal minute
        # and avoid re-downloading a verified volume history on an OI retry.
        rows, screened, cache = {}, [], {}
        pending = list(missing)
        generation = self.feed.stream().generation
        for attempt in range(20):
            if (not pending or monotonic() >= limit or not self.feed.depth.connected.is_set()
                    or self.feed.history_error or generation != self.feed.stream().generation):
                break
            if attempt:
                print("[Grid repair] retry",attempt,"remaining",pending)
                delay = min(4., .8 * attempt)
                if monotonic()+delay >= limit:
                    break
                sleep(delay)
            pending = [k for k in pending if not self.feed.stream().inactive(str(contracts[k]["token"]),end)]
            if not pending:
                break
            found, excluded = self.batch(contracts,pending,start,end,limit,floor,budget,cache)
            rows.update(found)
            screened.extend(excluded)
            pending = [k for k in pending if k not in rows and k not in screened]
            if self.fetch_oi is None and pending and all(k in cache for k in pending):
                break
        return rows, screened

    def batch(self, contracts, missing, start, end, limit, floor, budget, cache):
        rows, screened = {}, []
        stream = self.feed.stream()
        for k in missing:
            if monotonic() >= limit:
                break
            contract = contracts[k]
            token = str(contract["token"])
            try:
                data = cache.get(k)
                reader = getattr(self.feed.depth,"upstox",None)
                if not data and reader and hasattr(reader,"sealed"):
                    exchange = reader.sealed(token,start,end)
                    # Only a dense, fully sealed interval may replace the history request.
                    # OI, cumulative volume, budget and ranking checks still follow.
                    if isinstance(exchange,dict) and len(exchange)==(end-start)//MIN+1 and all(
                            start+i*MIN in exchange for i in range(len(exchange))):
                        data = exchange
                if not data:
                    data = self.download(token, start, end, "NFO", limit)
                if end not in data:
                    continue
                frame = pd.DataFrame.from_dict(
                    {t:r for t,r in data.items() if start <= t <= end}, orient="index",
                    columns=["open","high","low","close","volume"]).sort_index()
                frame.index.name = "timestamp"
                frame["volume"] = nfo_quantity(frame["volume"], contract)
                price = frame.at[end,"close"]
                if (not frame.at[end,"volume"] or price < floor or
                        (budget and price * int(contract["lotsize"]) > budget)):
                    screened.append(k)
                    continue
                if start.time() == time(9,15):
                    with stream.lock:
                        total = stream.totals.get(token,{}).get(end)
                    # A dense broker session independently covers every minute.
                    # Sparse sessions require proof from the sealed cumulative counter.
                    full = pd.date_range(start,end,freq="min").equals(frame.index)
                    if total is None and not full:
                        total = self.feed.depth.confirmed_volume(token,end,price)
                    matched = total is not None and frame.volume.sum() == total
                    if not full and not matched:
                        print("[Grid repair] sparse session",token,"history units",int(frame.volume.sum()),
                              "sealed units",total)
                        continue
                    if full and total is not None and not matched:
                        print("[Grid repair] complete broker history replaced drifting WS volume",token)
                cache[k] = data
                if monotonic() >= limit:
                    break
                oi = self.signal_oi(token, end, limit)
                if oi is None or not isfinite(oi) or oi < 0:
                    continue
                frame.loc[end,"oi"] = oi
                rows[k] = (frame, contract["symbol"], "Completed NFO history", contract)
            except Exception as exc:
                print("[Grid repair]", token, type(exc).__name__)
        return rows, screened

    def __call__(self, contracts, missing, start, end, deadline, floor, budget):
        limit = monotonic() + (deadline-self.feed.now()).total_seconds()
        pool = ThreadPoolExecutor(max_workers=1)
        try:
            job = pool.submit(self.read, contracts, missing, start, end, limit, floor, budget)
            while not job.done() and monotonic() < limit:
                self.service(.1)
                if not job.done():
                    # Avoid spinning when the service callback returns early.
                    sleep(.01)
            if job.done() and monotonic() < limit:
                return job.result()
            return {}, []
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
