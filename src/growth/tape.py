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
        self.f1_token = None
        self.next_probe = 0
        self.probed = {}
        self.boundary_cache = {}
        self.prior_close = {}
        self.full_repair = {}

    def watch(self, token, lot):
        token = str(token)
        if int(lot) <= 0:
            raise ValueError("invalid contract lot")
        self.lots[token] = int(lot)
        with self.stream.lock:
            self.stream.lots[token] = int(lot)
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
                self.prepare_scan(nifty,now,self.grid[token][1])
                continue
            keys = sorted((abs(k-atm),k,s) for k,s in chain if abs(k-atm)<=12*step)
            tokens = []
            for _,k,s in keys:
                t,lot,*_ = chain[k,s]
                if t not in self.lots and len(self.lots)>=450:
                    continue
                self.lots[t] = lot
                with self.stream.lock:
                    self.stream.lots[t] = int(lot)
                tokens.append(t)
            self.grid[token] = atm,tokens
            self.depth.subscribe(tokens)
            self.prepare_scan(nifty,now,tokens)

    def prepare_scan(self,nifty,now,tokens):
        from .model import SIGNALS
        m = now.hour*60+now.minute-555
        upcoming = (range(14,285,30) if nifty else SIGNALS)
        owner = getattr(self.depth,"depth",None)
        if owner and any(0<=end-m<5 for end in upcoming):
            owner.prepare_scan(tokens[:16],"nifty" if nifty else "bank")

    def f1_ready(self,boundary):
        # Only accelerate a warm, uninterrupted interval. A cold open or
        # incomplete leg retains the paced history fallback.
        token = self.f1_token
        owner = getattr(self.depth,"depth",None)
        reader = getattr(owner,"upstox",None)
        opens = getattr(reader,"opens",None)
        if (token and isinstance(opens,dict) and owner.connected.is_set()
                and not getattr(getattr(reader,"reserve",None),"active",False)
                and all(opens.get(t,(None,))[0]==boundary for t in (SPOT,token))
                and callable(getattr(reader,"sealed",None))
                and all(len(reader.sealed(t,boundary-5*MIN,boundary-MIN))==5
                        for t in (SPOT,token))):
            return True
        return bool(token and all(self.stream.current_bar(t,boundary) and
                                  self.stream.lookup(t,boundary-5*MIN,boundary-MIN)
                                  for t in (SPOT,token)))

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
        self.stats["repair_"+("index" if token in INDICES else "derivative")] += 1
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
        # Repair only the missing span of a sealed interval. Do not splice
        # different stream generations or use an uncalibrated token.
        if (self.stream.snap_units and not partial and start.date()==end.date()
                and self.full_repair.get(token)!=self.stream.generation
                and start<=end<ist_now().replace(second=0,microsecond=0)):
            with self.stream.lock:
                generation=self.stream.generation
                scale=self.stream.scale.get(token)
                bars=self.stream.closed.get(token,{})
                ready={t:(*r[:4],float(r[4]*scale)/lot) for t,r in bars.items()
                       if scale and start<=t<=end and (r[4]*scale)%lot==0}
            if ready:
                missing=[start+i*MIN for i in range((end-start)//MIN+1) if start+i*MIN not in ready]
                if missing:
                    patch=self.repair(token,missing[0],missing[-1],exchange,deadline)
                    with self.stream.lock:
                        if (generation!=self.stream.generation or token in self.stream.rejected
                                or self.stream.scale.get(token)!=scale):
                            self.full_repair[token]=self.stream.generation
                            raise ConnectionError("stream changed during gap recovery")
                    if any(t not in patch for t in missing):
                        self.full_repair[token]=generation
                        raise ConnectionError("incomplete gap recovery")
                    if any(t in ready and ready[t]!=r for t,r in patch.items()):
                        # Retry once with the entire interval from one source.
                        self.full_repair[token]=generation
                        raise ConnectionError("WS and history disagree")
                    self.stats["gap_reads"]+=1
                    return dict(sorted({**ready,**patch}.items()))
        # Recalibrate against a sealed minute even for single-minute holding reads.
        overlap = self.stream.overlap(token,sealed)
        left = min(start,overlap) if overlap and overlap>=start-5*MIN else start
        result = self.repair(token,left,end,exchange,deadline)
        if start in result and end in result:
            self.full_repair.pop(token,None)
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
        current = ist_now().replace(second=0,microsecond=0)
        # A forming minute is only usable as the current opening snapshot.
        # On a late retry fetch its completed candle instead.
        key = (params["exchange"],token,start,end,generation,end==current)
        # A retry of the second leg must not consume another history request
        # for the same validated first leg. Never reuse an open in a later bar.
        if key in self.boundary_cache:
            return self.boundary_cache[key]
        live = self.stream.current_bar(token,end) if end==current else None
        owner = getattr(self.depth,"depth",None)
        reader = getattr(owner,"upstox",None)
        # Keep the first post-failover trade separate from primary snapshots.
        # A new stream can verify the opening print before volume calibration.
        reserve = getattr(getattr(reader,"reserve",None),"active",False) is True
        opens = getattr(owner,"reserve_opens",None) if reserve else getattr(reader,"opens",None)
        if isinstance(opens,dict) and end==current:
            # Volume rejection invalidates completed OHLCV, not an observed
            # first trade. Leave the forming fields empty until overlap repair.
            observed = opens.get(token)
            if not owner.connected.is_set():
                raise ConnectionError("F1 stream disconnected")
            if observed and observed[0]==end:
                live = (observed[1],None,None,None,None)
            elif reserve and live:
                # Keep an independently calibrated Angel minute when available.
                pass
            elif end.minute%5 and start<end:
                # When retrying a previous decision, use its now-sealed
                # opening minute. The unrelated forming minute is unnecessary.
                sealed=dict(params,todate=(end-MIN).strftime("%Y-%m-%d %H:%M"))
                return self.f1(sealed)
            else:
                recover=None if reserve else getattr(reader,"recover_f1_open",None)
                price=recover(token,end) if recover and (params["exchange"]=="NFO" or token==SPOT) else None
                if price is None or not owner.connected.is_set():
                    raise ConnectionError("F1 awaiting verified opening print")
                live=(price,None,None,None,None)
        # Keep a holiday/weekend out of the live opening request. A missing
        # opening print may need retries, but the sealed close does not.
        from src.utils.market_calendar import get_next_trading_day
        exchange = params["exchange"]
        deadline = time.monotonic()+6.
        prior = {}
        left = start
        if (self.stream.snap_units and start.hour==15 and 25<=start.minute<=29
                and start.date()<end.date() and end>=end.replace(hour=9,minute=15)
                and get_next_trading_day(start.date())==end.date()):
            close = start.replace(minute=29)
            identity = (start,exchange,generation)
            saved,prior = self.prior_close.get(token,(None,{}))
            if saved!=identity:
                prior = self.read(token,start,close,exchange,deadline=deadline)
                if set(prior)!={start+i*MIN for i in range((close-start)//MIN+1)}:
                    raise ConnectionError("incomplete F1 interval")
                self.prior_close[token] = (identity,prior)
            left = end.replace(hour=9,minute=15)
        # If the open is already observed, repair only sealed holes. Never ask
        # for a forming candle when a valid current snapshot is available.
        if live and left<=end and left.date()==end.date():
            sealed = getattr(reader,"sealed",None)
            rows = sealed(token,left,end-MIN) if callable(sealed) and not reserve and left<end else {}
            if not isinstance(rows,dict) or len(rows)!=(end-left)//MIN:
                rows = self.read(token,left,end-MIN,exchange,deadline=deadline) if left<end else {}
            elif rows:
                self.stats["f1_exchange_intervals"] += 1
            rows = {**rows,end:live if live[4] is None else (*live[:4],float(live[4])/self.lots.get(token,1))}
        else:
            rows = self.read(token,left,end,exchange,deadline=deadline,partial=end>=current)
        rows = {**prior,**rows}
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
