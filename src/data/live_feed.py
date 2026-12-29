"""Final E live market data. Authentication and post-close audit are separate."""
from datetime import datetime, time
import gzip
import hashlib
import json
from pathlib import Path

import pandas as pd

from config import config
from src.data.session_feed import CandleFeed, Deadline, entry_due
from src.data.stream_minutes import MIN, SPOT
from src.utils.market_calendar import get_next_trading_day

CHECKPOINT = Path("data/final_e_minutes.json.gz")
COLUMNS = ["timestamp","open","high","low","close","volume"]
CLOSE = time(15,30)


class LiveFeed(CandleFeed):
    ws_only = True

    def __init__(self, depth, history, now):
        super().__init__(self, now=now)
        self.depth = depth
        self.parallel_books = True
        self.book = "E"
        self.history = Path(history)
        self.prior = None
        self.center = None
        self.audit_tokens = {}
        self.failures = {}
        self.history_error = None
        self.pending_history = None
        self.repaired = 0
        self.coverage_issue = ""
        self.spot_status = "WS awaiting opening candle"

    def request(self, *args, **kwargs):
        raise RuntimeError("Market REST forbidden in Final E live feed")

    getCandleData = request
    spot = request
    calibrate = request

    def seed(self, day):
        if self.prior is None:
            prior = pd.read_csv(self.history, usecols=COLUMNS, parse_dates=["timestamp"])
            prior = prior[prior.timestamp < pd.Timestamp(day)].sort_values("timestamp")
            self.prior = prior.drop_duplicates("timestamp", keep="last")
        return self.prior

    def preflight(self, api, now):
        """Repair missing prior days before opening only, never in a decision window."""
        if now.time() >= time(9,14):
            return
        prior = self.seed(now.date())
        if prior.empty:
            raise ValueError("Missing historical seed")
        last = prior.timestamp.iloc[-1]
        day = last.date() if last.time() != time(15,29) else get_next_trading_day(last.date())
        for _ in range(5):
            if day >= now.date() or self.now().time() >= time(9,14):
                break
            self.audit(api, self.now(), historical=day)
            day = get_next_trading_day(day)
            self.sleep(2)

    def index_price(self):
        stream = self.stream()
        with stream.lock:
            current = stream.current.get(SPOT)
            if current and current["prices"]:
                return current["prices"][3]
        return 0.

    def warm(self, today, spot, now, depth):
        from src.data.real_option_feed import get_option_contract_by_rank
        if not spot:
            prior = self.seed(today)
            if prior.empty:
                raise ValueError("No previous spot close")
            spot = prior.close.iloc[-1]
        step = config.STRIKE_STEP
        center = round(spot/step)*step
        if not self.center or abs(center-self.center)>=4*step:
            self._subscribe_grid(today,center,step,depth,get_option_contract_by_rank)
        # Mirror near-decision strikes on the independent reader. These are
        # subscriptions only: never freeze ATM, direction or a forming price.
        for ahead in range(1,6):
            boundary = now.replace(second=0,microsecond=0)+ahead*MIN
            for slot,rank,span in (("p1",1,range(-6,16)),("p4",2,range(-2,11)),
                                   ("p3",2,range(-2,11))):
                if not entry_due(slot,boundary):
                    continue
                grid = []
                for i in span:
                    for side,sign in (("CE",1),("PE",-1)):
                        c = get_option_contract_by_rank(today,center+sign*i*step,side,expiry_rank=rank)
                        if c and str(c["token"]).isdigit():
                            grid.append(str(c["token"]))
                depth.prepare_scan(grid,"swing" if slot=="p3" else "intraday")

    def _subscribe_grid(self,today,center,step,depth,lookup):
        tokens = set()
        for rank in (1,2):
            for i in range(-30,31):
                for side in ("CE","PE"):
                    c = lookup(today,center+i*step,side,expiry_rank=rank)
                    if c and str(c["token"]).isdigit():
                        tokens.add(str(c["token"]))
        if not tokens or len(depth.tokens | tokens) > 980:
            raise ValueError("Missing NFO contracts or subscription capacity exceeded")
        depth.subscribe(tokens)
        self.center = center

    def await_boundary(self, boundary, service):
        """Await seal and any background repair while servicing exits."""
        end = boundary-MIN
        stream = self.stream()
        stop = boundary + MIN*0.25
        for _ in range(300):
            if self.now() >= stop or (self.history_error and not self.pending_history):
                break
            if not self.history_error and self.depth.connected.is_set() and stream.signal(SPOT,end):
                if not getattr(self,"repair_enabled",False):
                    break
                first=boundary.replace(hour=9,minute=15)
                with stream.lock:
                    if all(first+i*MIN in stream.closed[SPOT] for i in range((boundary-first)//MIN)):
                        break
            service(.05)

    def frame(self, now):
        prior = self.seed(now.date())
        end = now.replace(second=0,microsecond=0)-MIN
        stream = self.stream()
        with stream.lock:
            rows = [(ts,*bar[:5]) for ts,bar in stream.closed[SPOT].items()
                    if ts.date()==now.date() and ts <= end]
        today = pd.DataFrame(sorted(rows),columns=COLUMNS)
        result = pd.concat([prior,today],ignore_index=True) if rows else prior.copy()
        last = prior.timestamp.iloc[-1] if not prior.empty else None
        ready = (not getattr(self,"history_error",None) and last is not None and last.time()==time(15,29)
                 and get_next_trading_day(last.date())==now.date())
        confirmed = set(today.timestamp) if ready and self.depth.connected.is_set() else set()
        result.attrs["confirmed"] = confirmed
        opening = datetime.combine(now.date(),time(9,15))
        self.coverage_issue = ""
        if self.history_error or not ready:
            self.coverage_issue = "Handover history unavailable" if self.history_error else "Previous session unavailable"
        elif end > opening:
            present = set(today.timestamp)
            # Allow the latest bar to finish sealing before declaring a permanent hole.
            missing = next((opening+i*MIN for i in range((end-opening)//MIN)
                            if opening+i*MIN not in present),None)
            if missing:
                self.coverage_issue = f"Missing WS spot minute {missing:%H:%M} IST"
        self.spot_status = ("WS handover history unverified" if self.history_error else
                            "WS previous session incomplete" if not ready else
                            f"WS confirmed {len(rows)} minutes" if end in confirmed else
                            "WS disconnected or missing completed minute")
        return result

    def bars(self, contract, start, end, deadline, *, refresh=False, selection=False):
        if self.now() >= deadline:
            raise Deadline
        if end >= self.now().replace(second=0,microsecond=0):
            raise ValueError("Incomplete minute")
        token = str(contract["token"])
        stream = self.stream()
        if selection and (self.history_error or not self.depth.connected.is_set()):
            return None
        with stream.lock:
            bars = stream.closed.get(token,{})
            if selection and end not in bars:
                self.failures[token] = "signal minute unavailable"
                return None
            rows = [(ts,*bar) for ts,bar in bars.items() if start <= ts <= end
                    and (not selection or start.time()==time(9,15) or ts==end)]
            cumulative = stream.totals.get(token,{}).get(end)
        if not rows:
            return None
        if selection:
            lot = int(contract["lotsize"])
            self.audit_tokens[token] = lot
            # SNAP traded quantities are read in units. Never guess missing volume.
            if lot <= 0 or any(r[5] <= 0 or r[5] % lot for r in rows):
                self.failures[token] = "invalid lot or volume units"
                return None
            if start.time()==time(9,15) and sum(r[5] for r in rows)!=cumulative:
                self.failures[token] = "incomplete cumulative VWAP volume"
                return None
            self.failures.pop(token,None)
        self.ws_hits += 1
        return pd.DataFrame(sorted(rows),columns=COLUMNS+["oi"]).set_index("timestamp")

    def export(self, day, path=CHECKPOINT):
        stream = self.stream()
        with stream.lock:
            payload = {k:[[ts.isoformat(),*bar,stream.totals[k][ts]]
                          for ts,bar in rows.items() if ts.date()==day]
                       for k,rows in stream.closed.items() if rows}
        raw = gzip.compress(json.dumps([day.isoformat(),payload,self.audit_tokens],allow_nan=False).encode(),compresslevel=1)
        path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def restore(self, day, digest, path=CHECKPOINT, *, verified=None):
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest()!=digest:
            raise ValueError("Minute checkpoint checksum mismatch")
        date, payload, tokens = json.loads(gzip.decompress(raw))
        if date != day.isoformat():
            raise ValueError("Wrong market session")
        stream = self.stream()
        now = self.now().replace(second=0,microsecond=0)
        incoming = {}
        for token, rows in payload.items():
            incoming[token] = {}
            for stamp,*values in rows:
                ts = datetime.fromisoformat(stamp)
                if ts.date()!=day or ts>=now or len(values)!=7:
                    raise ValueError("Invalid checkpoint minute")
                incoming[token][ts] = values
        with stream.lock:
            overlap = set(stream.closed[SPOT]).intersection(incoming.get(SPOT,{}))
            opening = datetime.combine(day,time(9,15))
            if verified is not None:
                # Trust only a complete independent broker series through the
                # last closed minute. Re-check the digest above on every retry.
                if (len(verified)!=(now-opening)//MIN or
                        any(now-i*MIN not in verified for i in range(1,len(verified)+1))):
                    self.pending_history = (day, digest, path, None)
                    raise ValueError("Handover minute changed during repair")
                incoming[SPOT]=verified
            elif not overlap or stream.closed[SPOT][max(overlap)][3]!=incoming[SPOT][max(overlap)][3]:
                self.pending_history = (day, digest, path, None)
                raise ValueError("No matching spot overlap")
            coverage = set(stream.closed[SPOT]).union(incoming.get(SPOT,{}))
            if any(now-MIN*i not in coverage for i in range(2,(now-opening)//MIN+1)):
                # Only a verified checkpoint with matching live overlap can retry.
                self.pending_history = (day, digest, path, set(incoming.get(SPOT,{})))
                raise ValueError("Incomplete morning spot history")
            for token,rows in incoming.items():
                for ts,values in rows.items():
                    stream.closed[token][ts] = tuple(values[:6])
                    stream.totals[token][ts] = values[6]
                stream.scale[token] = 1
        self.audit_tokens.update(tokens)
        self.depth.subscribe(set(incoming)-{SPOT})
        self.pending_history=None
        self.center = None

    def repair_spot(self, download, now):
        """Patch gaps or rebuild a disputed sealed prefix. Never replay past orders."""
        from time import monotonic
        from math import isfinite
        pending = self.pending_history
        if self.history_error and not pending:
            return False
        first = datetime.combine(now.date(),time(9,15))
        stop = now.replace(second=0,microsecond=0)
        if stop <= first or stop.time() >= CLOSE or not self.depth.connected.is_set():
            return False
        stream = self.stream()
        with stream.lock:
            present = set(stream.closed[SPOT])
        if pending:
            if pending[0] != now.date():
                return False
            if pending[3] is None:
                rows = download(SPOT,first,stop-MIN,"NSE",monotonic()+6.)
                verified = {}
                for i in range((stop-first)//MIN):
                    ts=first+i*MIN
                    if ts not in rows:
                        return False
                    o,h,l,c,v=rows[ts]
                    if not (all(map(isfinite,(o,h,l,c,v))) and 0<l<=min(o,c)<=max(o,c)<=h and v>=0):
                        raise ValueError("Invalid handover history")
                    verified[ts]=(o,h,l,c,v,None,0)
                if not self.depth.connected.is_set():
                    return False
                self.restore(*pending[:3],verified=verified)
                self.repaired+=len(verified)
                self.pending_history=self.history_error=None
                print("[WS] Rebuilt sealed NIFTY history",len(verified))
                return True
            present.update(pending[3])
        holes = [first+i*MIN for i in range((stop-first)//MIN) if first+i*MIN not in present]
        if holes:
            rows = download(SPOT, holes[0], holes[-1], "NSE", monotonic()+2.)
            valid = {}
            for ts in holes:
                if ts not in rows:
                    continue
                o,h,l,c,v = rows[ts]
                if not (all(map(isfinite,(o,h,l,c,v))) and 0<l<=min(o,c)<=max(o,c)<=h and v>=0):
                    raise ValueError("Invalid spot repair")
                valid[ts]=(o,h,l,c,v,None)
            with stream.lock:
                for ts,bar in valid.items():
                    if ts not in stream.closed[SPOT]:
                        stream.closed[SPOT][ts]=bar
                        stream.totals[SPOT][ts]=0
                        stream.scale[SPOT]=1
                        self.repaired += 1
            if len(valid)!=len(holes):
                return False
            print("[WS] Repaired sealed NIFTY minutes",len(valid))
        if pending:
            self.restore(*pending[:3])
            self.pending_history = None
            self.history_error = None
            return True
        return False

    def option_audit(self, api, now):
        """Bounded historical comparison. Never feed broker corrections to trading."""
        if now.time() < CLOSE:
            raise ValueError("Option audit requires closed market")
        stream = self.stream()
        with stream.lock:
            tokens = dict(self.audit_tokens)
            if not tokens:
                return {"samples":0,"reason":"No eligible grid rows"}
            checks = [(k,tokens[k],dict(stream.closed[k])) for k in sorted(tokens)[:3]]
        result = dict(samples=0,volume_drift=0,close_drift=0,unavailable=0)
        for token,lot,rows in checks:
            self.sleep(2)
            try:
                data = api.getCandleData(dict(exchange="NFO",symboltoken=token,interval="ONE_MINUTE",
                    fromdate=f"{now.date()} 09:15",todate=f"{now.date()} 15:29"))
                if not data or not data.get("status") or not data.get("data"):
                    raise ValueError("No history")
                for stamp,_,_,_,price,volume in data["data"]:
                    bar = rows.get(pd.Timestamp(stamp).tz_localize(None))
                    if bar is not None:
                        result["samples"] += 1
                        result["volume_drift"] += int(bar[4] != float(volume)*lot)
                        result["close_drift"] += int(abs(bar[3]-float(price))>.001)
            except Exception:
                result["unavailable"] += 1
        return result

    def audit(self, api, now, historical=None):
        """Reconcile index history only after trading. Never repair paper fills."""
        if historical is None:
            if now.time() < CLOSE:
                raise ValueError("Audit requires closed market")
        elif historical >= now.date() or now.time() >= time(9,14):
            raise ValueError("Invalid premarket history request")
        day = historical or now.date()
        first = datetime.combine(day,time(9,15))
        last = first+374*MIN
        data = api.getCandleData(dict(exchange="NSE",symboltoken=SPOT,interval="ONE_MINUTE",
            fromdate=first.strftime("%Y-%m-%d %H:%M"),todate=last.strftime("%Y-%m-%d %H:%M")))
        if not data or not data.get("status"):
            raise ValueError("No broker audit history")
        official = pd.DataFrame(data["data"],columns=COLUMNS)
        official.timestamp = pd.to_datetime(official.timestamp).dt.tz_localize(None)
        if not pd.date_range(first,last,freq="min").equals(pd.DatetimeIndex(official.timestamp)):
            raise ValueError("Incomplete broker audit history")
        if not (official[COLUMNS[1:5]].gt(0).all().all() and
                (official.low<=official[["open","close"]].min(axis=1)).all() and
                (official.high>=official[["open","close"]].max(axis=1)).all()):
            raise ValueError("Invalid spot data")
        local = self.frame(now).set_index("timestamp")
        ref = official.set_index("timestamp")
        diff = local.reindex(ref.index)[COLUMNS[1:5]] - ref[COLUMNS[1:5]]
        # The market closes before any 15:30 boundary packet is accepted.
        # Distinguish the unsealed final minute from a gap during scanning.
        missing = diff.isna().any(axis=1)
        report = dict(day=str(day),missing=int(missing.sum()),
                      intraday_missing=int(missing.iloc[:-1].sum()),last_unsealed=bool(missing.iloc[-1]),
                      drift=int((diff.abs()>.001).any(axis=1).sum()))
        prior = self.seed(day)
        combined = pd.concat([prior[prior.timestamp < pd.Timestamp(day)],official],ignore_index=True)
        temp = self.history.with_suffix(".tmp")
        combined.to_csv(temp,index=False)
        temp.replace(self.history)
        if historical:
            self.prior = combined
        return report
