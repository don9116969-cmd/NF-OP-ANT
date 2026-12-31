"""After-close signal diagnostics. Does not import a trader, submit orders or write journals."""
from datetime import time
from io import BytesIO
import json
import os
from pathlib import Path
import time as clock
from zipfile import ZipFile

import pandas as pd

from config import config, option_charges
from src import cloud_health as health
from src.data.paper_depth import ist_now
from src.data.session_feed import CandleFeed, nfo_quantity
from src.data.real_option_feed import get_option_contract_by_rank, is_liquid_real_bar
from src.paper_books import filename, LABEL
from src.paper_execution import paper_only
from src.scan_report import expected
from src.strategies.portfolio_core import step_option_position_on_bars
from src.strategies.portfolio_p1_st_pm import evaluate_p1_entry
from src.strategies.portfolio_p2_ema_swing import evaluate_p2_entry
from src.strategies.portfolio_p3_ibs_swing import evaluate_p3_entry
from src.strategies.portfolio_p4_ampb_am import evaluate_p4_entry

EVALUATE = dict(p1=evaluate_p1_entry,p2=evaluate_p2_entry,p3=evaluate_p3_entry,p4=evaluate_p4_entry)


def archives(quiet=None):
    scans = {"E":[]}
    for run in health.day_runs():
        name = f"paper-orders-{run['id']}-{run['run_attempt']}"
        items = health.github(f"actions/runs/{run['id']}/artifacts")["artifacts"]
        for item in items:
            if item["name"] != name or item["expired"]:
                continue
            with ZipFile(BytesIO(health.github(f"actions/artifacts/{item['id']}/zip",True))) as archive:
                if quiet is not None and "held_inactive.json" in archive.namelist():
                    try:
                        inactive=json.loads(archive.read("held_inactive.json"))
                        for token,minutes in inactive.items():
                            if token.isdigit() and isinstance(minutes,list):
                                quiet.setdefault(token,set()).update(t for t in minutes if isinstance(t,str))
                    except (ValueError,AttributeError):
                        print("[Held] Invalid turnover archive")
                for book in scans:
                    path = filename("paper_scans.jsonl",book)
                    if path in archive.namelist():
                        scans[book].extend(json.loads(line) for line in archive.read(path).splitlines() if line.strip())
    return scans


class Historical(CandleFeed):
    """Read full sessions once, expose only the completed prefix to each evaluator."""
    def __init__(self, api, day):
        super().__init__(api)
        self.oi = api.getOIData
        self.day = day
        self.depth = self
        self.frames = {}
        self.zero_evidence = {}
        self.until = clock.monotonic()+720

    def use_scan(self, records, slot, at):
        """Only accept explicit sealed zero-volume evidence for this decision."""
        self.zero_evidence = {}
        for row in records:
            if (row.get("book") != "E" or row.get("slot") != slot
                    or row.get("direction") not in ("CE","PE")
                    or pd.Timestamp(row.get("time")) != at
                    or pd.Timestamp(row.get("signal")) != at-pd.Timedelta(minutes=1)):
                continue
            for strike in row.get("zero_volume_strikes",[]):
                if strike in row.get("screened_strikes",[]):
                    self.zero_evidence[at-pd.Timedelta(minutes=1),row["direction"],strike] = True

    def download(self, token, method, exchange="NFO"):
        params = dict(exchange=exchange,symboltoken=token,interval="ONE_MINUTE",
                      fromdate=self.day+" 09:15",todate=self.day+" 15:29")
        for attempt in range(6):
            if clock.monotonic() >= self.until:
                raise TimeoutError
            clock.sleep(1.1+attempt)
            try:
                response = method(params.copy())
                if response and response.get("status") and response.get("data"):
                    return response["data"]
            except Exception:
                pass
        raise ValueError("Missing historical data")

    def candles(self, token, exchange="NFO"):
        data = self.download(token,self.read,exchange)
        df = pd.DataFrame(data,columns=["timestamp","open","high","low","close","volume"])
        df.index = pd.to_datetime(df.pop("timestamp")).dt.tz_localize(None)
        if not df.index.is_unique or any(str(t.date()) != self.day for t in df.index):
            raise ValueError("Session mismatch")
        return df.sort_index()

    def signal_oi(self,token,end):
        return self.frames[str(token)].at[end,"oi"]

    def chain(self,date,strikes,side,rank,start,end,**kwargs):
        rows = {}
        self.scan = dict(received=0,liquid=0,reason="No eligible strike")
        for k in strikes:
            c = get_option_contract_by_rank(date,k,side,expiry_rank=rank)
            if not c:
                raise ValueError("Missing contract")
            token = str(c["token"])
            if token not in self.frames:
                df = self.candles(token)
                if end not in df.index and self.zero_evidence.get((end,side,k)):
                    continue
                df.volume = nfo_quantity(df.volume,c)
                oi = pd.DataFrame(self.download(token,self.oi))
                oi.index = pd.to_datetime(oi.time).dt.tz_localize(None)
                df["oi"] = oi.oi
                self.frames[token] = df
            frame = self.frames[token].loc[start:end]
            if end not in frame.index and self.zero_evidence.get((end,side,k)):
                continue
            if end not in frame.index or pd.isna(frame.at[end,"oi"]):
                raise ValueError("Missing signal minute or OI")
            rows[k] = (frame,c["symbol"],"Historical audit",c)
        self.scan["received"] = len(rows)
        return rows


def estimate(feed,pos,book):
    slot = pos["slot_key"].upper()
    start = pd.Timestamp(pos["entry_time"])
    qty = int(pos["contract"]["lotsize"])
    frame = feed.frames[str(pos["contract"]["token"])].loc[start:]
    entry = frame.loc[start]
    if not is_liquid_real_bar(entry,min_volume=qty,allow_zero_oi=False):
        raise ValueError("Unverified entry liquidity")
    buy = round(float(entry.open)*(1+config.SLIPPAGE_PCT),2)
    cost = round(buy*qty,2)
    debit = cost + (option_charges(cost,0,feed.day) if book in ("B","E") else 0)
    if buy < config.DYNAMIC_MIN_PREMIUM or debit > getattr(config,slot+"_MAX_BUDGET"):
        return "Opening price outside budget",False
    pos.update(cost=cost,entry_p=buy,peak_p=buy,lot_size=qty,
               sl_p=round(buy*(1-getattr(config,slot+"_SL_PCT")),2),
               tp_p=round(buy*(1+getattr(config,slot+"_TARGET_PCT")),2))
    closed = step_option_position_on_bars(pos,frame,start.date())
    end = pd.Timestamp(feed.day+" "+(closed["exit_time"] if closed else "15:29:00"))
    if (not pd.date_range(start,end,freq="min").isin(frame.index).all()
            or not is_liquid_real_bar(frame.loc[end],min_volume=qty,allow_zero_oi=False)):
        raise ValueError("Incomplete trade path")
    if closed:
        detail = f"{closed['exit_reason']} {end:%H:%M} · net ₹{closed['net_pnl']:+.2f}"
    else:
        mark = round(float(frame.at[end,"close"])*(1-config.SLIPPAGE_PCT),2)
        net = (mark-buy)*qty-option_charges(cost,mark*qty,feed.day)
        detail = f"OPEN · estimated liquidation ₹{net:+.2f}"
    return f"{pos['symbol']} × {qty} @ ₹{buy:.2f} · {detail}",True


def review(feed,spot,events,book):
    day = feed.day
    feed.book = book
    lines = [f"🔍 {LABEL[book]} · {day} · MISSED SCAN REPLAY ONLY",
             "Independent signals · no journal entries · fills and available cash unverified.",
             f"Minute opens, {config.SLIPPAGE_PCT:.1%} slippage per side and charges."]
    entered = set()
    ambiguous = set()
    for slot,minute in expected(day):
        stamp = pd.Timestamp(day+" "+minute)
        rows = [e for e in events if e.get("book","A")==book and e["slot"]==slot
                and e["time"][:16]==stamp.isoformat()[:16]]
        if any(e["reason"]=="Filled" for e in rows):
            entered.add(slot)
            continue
        if rows and not any(e.get("warning") for e in rows):
            continue
        label = f"{minute} {slot.upper()} · "
        if slot in entered or (book!="E" and slot=="p2" and "p3" in entered):
            lines.append(label+"Skipped after earlier entry")
            continue
        if book!="E" and slot=="p2" and "p3" in ambiguous:
            lines.append(label+"P3 priority unresolved")
            continue
        try:
            if hasattr(feed,"use_scan"):
                feed.use_scan(rows,slot,stamp)
            feed.scan = None
            feed.spot_reason = "No signal"
            pos = EVALUATE[slot](feed,spot[spot.timestamp<stamp],stamp.date(),stamp,
                                 signal_only=True,max_entry_lag_mins=1)
            if not pos:
                detail = feed.scan["reason"] if feed.scan else feed.spot_reason
            else:
                detail, filled = estimate(feed,pos,book)
                if filled:
                    entered.add(slot)
            lines.append(label+detail)
        except Exception as exc:
            ambiguous.add(slot)
            reasons = {"Missing historical data","Session mismatch","Missing contract",
                       "Missing signal minute or OI","Unverified entry liquidity","Incomplete trade path"}
            lines.append(label+"Unverified · "+(str(exc) if str(exc) in reasons else type(exc).__name__))
    return "\n".join(lines) if len(lines)>3 else None


def main():
    paper_only()
    now = ist_now()
    if now.time()<time(15,30) or str(now.date())!=health.DAY:
        raise RuntimeError("After-close only")
    scans = archives()
    if not any(scans.values()):
        raise RuntimeError("Missing archives")
    if all(not review_needed(events,book,health.DAY) for book,events in scans.items()):
        return
    import pyotp
    from src.data.smartapi_client import SmartConnect
    from src.data.upstox_primary import history_reader
    api = history_reader()
    feed = Historical(api,health.DAY)
    today = feed.candles("99926000","NSE")
    if not today.index.equals(pd.date_range(health.DAY+" 09:15",periods=375,freq="min")):
        raise RuntimeError("Spot history incomplete")
    history = pd.read_csv("data/nifty_1min_real.csv",parse_dates=["timestamp"])
    spot = pd.concat([history[history.timestamp<health.DAY],today.reset_index()],ignore_index=True)
    reports = [review(feed,spot,scans[book],book) for book in scans]
    reports = [r for r in reports if r]
    Path("missed-scans.txt").write_text("\n\n".join(reports),encoding="utf8")
    health.telegram(reports)


def review_needed(events,book,day):
    clean = {(e["slot"],e["time"][11:16]) for e in events if e["time"][:10]==day
             and e.get("book","A")==book and not e.get("warning")}
    return any(e.get("warning") for e in events) or bool(set(expected(day))-clean)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        health.telegram("⚠️ Missed scan replay unavailable · "+type(exc).__name__+" · paper journals unchanged.")
        raise SystemExit("After-close replay failed") from None
