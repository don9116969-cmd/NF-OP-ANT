"""Shared live candles. Units internally, historical lots at the feed boundary."""
from collections import Counter
import time

from .stream_minutes import SPOT, BANK, INDICES, MIN
from src.data.paper_depth import ist_now


class Tape:
    def __init__(self, depth, download):
        self.depth = depth
        self.stream = depth.minutes
        self.download = download
        self.lots = {}
        self.stats = Counter()
        self.grid = {}
        self.next_probe = 0
        self.probed = {}
        self.boundary_cache = {}

    def watch(self, token, lot):
        token = str(token)
        self.lots[token] = int(lot)
        self.depth.subscribe([token])

    def warm_grid(self, chains, now):
        """Subscribe before scans. Bound the grid, preserve held instruments."""
        if now.second < 3 or now.second > 55:
            return
        for nifty, token, step in ((True,SPOT,50),(False,BANK,100)):
            chain = chains.get(nifty)
            if not chain:
                continue
            spot = self.stream.center(token,now)
            if not spot:
                continue
            atm = round(spot/step)*step
            if self.grid.get(token, (None,))[0] == atm:
                continue
            keys = sorted((abs(k-atm),k,s) for k,s in chain if abs(k-atm)<=12*step)
            tokens = []
            for _,k,s in keys:
                t,lot,*_ = chain[k,s]
                if t not in self.lots and len(self.lots)>=450:
                    continue
                self.lots[t] = lot
                tokens.append(t)
            self.grid[token] = atm,tokens
            self.depth.subscribe(tokens)

    def probe(self, now, held):
        """One opportunistic volume check away from decision boundaries."""
        if time.monotonic()<self.next_probe or not 15<=now.second<=35 or now.minute%5==0:
            return
        before = now.replace(second=0,microsecond=0)-2*MIN
        order = list(held)
        for index in ((BANK,SPOT) if now.hour>=13 else (SPOT,)):
            order.extend(self.grid.get(index,(None,[]))[1][:18])
        for token in order:
            if token not in self.lots or time.monotonic()<self.probed.get(token,0):
                continue
            t = self.stream.overlap(token,before)
            if not t or t<before-3*MIN or self.stream.signal(token,t):
                continue
            self.probed[token] = time.monotonic()+600
            self.next_probe = time.monotonic()+90
            try:
                self.repair(token,t,t,"NFO",time.monotonic()+1)
            except Exception as exc:
                print("WS calibration deferred",type(exc).__name__)
                self.next_probe = time.monotonic()+600
            return
        self.next_probe = time.monotonic()+15

    def repair(self, token, start, end, exchange, deadline):
        self.stats["repairs"] += 1
        rows = self.download(token,start,end,exchange,deadline)
        lot = self.lots.get(token,1)
        if rows and (token in INDICES or token in self.lots):
            boundary = ist_now().replace(second=0,microsecond=0)
            self.stream.reconcile(token,[(t,r[3],r[4]*lot,r[:3])
                                          for t,r in rows.items() if t<boundary],lot)
        return rows

    def read(self, token, start, end, exchange, deadline=None, partial=False):
        lot = self.lots.get(token,1)
        if token not in INDICES and token not in self.lots:
            return self.download(token,start,end,exchange,deadline)
        sealed = end-MIN if partial else end
        rows = self.stream.lookup(token,start,sealed) if start<=sealed else []
        live = self.stream.current_bar(token,end) if partial else None
        if rows is not None and (not partial or live):
            out = {t:(o,h,l,c,float(v)/lot) for t,o,h,l,c,v in rows}
            if live:
                out[end] = (*live[:4],float(live[4])/lot)
            if all(r[4].is_integer() for r in out.values()):
                self.stats["ws_"+token if token in INDICES else "ws_nfo"] += 1
                return out
        # Recalibrate against a sealed minute even for single-minute holding reads.
        overlap = self.stream.overlap(token,sealed)
        left = min(start,overlap) if overlap and overlap>=start-5*MIN else start
        result = self.repair(token,left,end,exchange,deadline)
        return {t:r for t,r in result.items() if t>=start}

    def buffer(self, token, end):
        # Only these snapshots and the final liquidity window enter the rules.
        parts = [self.stream.lookup(token,end-i*MIN,end-i*MIN) for i in (60,30)]
        parts.append(self.stream.lookup(token,end-4*MIN,end))
        if all(parts):
            bars = {t:(o,h,l,c,float(v)/self.lots[token]) for part in parts for t,o,h,l,c,v in part}
            if all(r[4].is_integer() for r in bars.values()):
                self.stats["ws_nfo"] += 1
                return bars

    def f1(self, params):
        """F1 receives the current open plus the prior decision interval."""
        from datetime import datetime
        start,end = [datetime.fromisoformat(params[k]) for k in ("fromdate","todate")]
        token = str(params["symboltoken"])
        generation = self.stream.generation
        key = (params["exchange"],token,start,end,generation)
        # A retry of the second leg must not consume another history request
        # for the same validated first leg. Never reuse an open in a later bar.
        if key in self.boundary_cache:
            return self.boundary_cache[key]
        rows = self.read(token,start,end,params["exchange"],deadline=time.monotonic()+6.,
                         partial=end>=ist_now().replace(second=0,microsecond=0))
        # History sometimes lags by one minute. A validated, calibrated
        # stream can supply the current open, never a made-up prior bar.
        token=str(params["symboltoken"])
        if end not in rows and end==ist_now().replace(second=0,microsecond=0):
            live=self.stream.current_bar(token,end)
            if live:
                rows[end]=(*live[:4],float(live[4])/self.lots.get(token,1))
        if end not in rows:
            raise ConnectionError("missing F1 boundary")
        # A next-day open alone must never hide a missing previous close.
        from src.utils.market_calendar import get_next_trading_day
        left = max(start,start.replace(hour=9,minute=15))
        while left<=end:
            if left.hour*60+left.minute>=930:
                left=datetime.combine(get_next_trading_day(left.date()),datetime.min.time()).replace(hour=9,minute=15)
                continue
            if left not in rows:
                raise ConnectionError("incomplete F1 interval")
            left += MIN
        if self.stream.generation != generation:
            raise ConnectionError("F1 stream changed")
        result = dict(status=True,data=[[t.isoformat(),*r] for t,r in sorted(rows.items())])
        self.boundary_cache = {k:v for k,v in self.boundary_cache.items() if k[3:]==key[3:]}
        self.boundary_cache[key] = result
        return result
