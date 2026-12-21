"""Final E live market data. Authentication and post-close audit are separate."""
from datetime import datetime, time
import gzip
import hashlib
import json
from pathlib import Path

import pandas as pd

from config import config
from src.data.session_feed import CandleFeed, Deadline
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
        self.history_error = None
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
        if self.center and abs(center-self.center) < 4*step:
            return
        tokens = set()
        for rank in (1,2):
            for i in range(-30,31):
                for side in ("CE","PE"):
                    c = get_option_contract_by_rank(today,center+i*step,side,expiry_rank=rank)
                    if c and str(c["token"]).isdigit():
                        tokens.add(str(c["token"]))
        if not tokens or len(depth.tokens | tokens) > 980:
            raise ValueError("Missing NFO contracts or subscription capacity exceeded")
        depth.subscribe(tokens)
        self.center = center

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
        self.spot_status = ("WS previous session incomplete" if not ready else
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
                return None
            if start.time()==time(9,15) and sum(r[5] for r in rows)!=cumulative:
                return None  # earlier trading missing, so no reliable option VWAP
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

    def restore(self, day, digest, path=CHECKPOINT):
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
            if not any(stream.closed[SPOT][t][3]==incoming[SPOT][t][3] for t in overlap):
                raise ValueError("No matching spot overlap")
            for token,rows in incoming.items():
                for ts,values in rows.items():
                    stream.closed[token][ts] = tuple(values[:6])
                    stream.totals[token][ts] = values[6]
                stream.scale[token] = 1
            opening = datetime.combine(day,time(9,15))
            if any(now-MIN*i not in stream.closed[SPOT] for i in range(2,(now-opening)//MIN+1)):
                raise ValueError("Incomplete morning spot history")
        self.audit_tokens.update(tokens)
        self.depth.subscribe(set(incoming)-{SPOT})
        self.center = None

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
        report = dict(day=str(day),missing=int(diff.isna().any(axis=1).sum()),
                      drift=int((diff.abs()>.001).any(axis=1).sum()))
        prior = self.seed(day)
        combined = pd.concat([prior[prior.timestamp < pd.Timestamp(day)],official],ignore_index=True)
        temp = self.history.with_suffix(".tmp")
        combined.to_csv(temp,index=False)
        temp.replace(self.history)
        if historical:
            self.prior = combined
        return report
