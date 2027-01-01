"""Daily nine-strategy paper reconciliation. Historical candles cannot prove a depth fill."""
import csv
import json
import os
import subprocess
from collections import Counter
from datetime import datetime, timedelta, time
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

from config import config
from src import cloud_health as health
from src.data.paper_depth import ist_now
from src.growth import model as gm
from src.growth.feed import Feed, minute
from src.data.history_gate import history as gate
from src.missed_scans import Historical, archives, EVALUATE
from src.paper_execution import apply_entry, paper_only
from src.scan_report import expected
from src.strategies.f1_hybrid import step_hybrid_f1, _bars, compute_futures_15m_indicators
from src.utils.market_calendar import is_trading_day, get_next_trading_day

DATA = Path("data")
MIN = timedelta(minutes=1)
NAMES = {"NIFTY": "Cond60"}
SYNC = ("hybrid_spot.csv", "nifty_fut_1min_real.csv", "growth.json", "futures_state.json")


def git(*args):
    return subprocess.check_output(["git", *args], stderr=subprocess.DEVNULL)


def read(name, ref=None):
    raw = git("show", ref+":data/"+name) if ref else (DATA/name).read_bytes()
    return json.loads(raw)


def journal(name):
    with (DATA/name).open(encoding="utf-8-sig", newline="") as stream:
        return [r for r in csv.DictReader(stream) if r.get("record_type")=="forward_paper"]


def checked(frame, day, full=False):
    if frame.empty or not frame.index.is_unique or not frame.index.is_monotonic_increasing:
        raise ValueError("bad timestamps")
    grid = pd.date_range(day+" 09:15", periods=375, freq="min")
    if not frame.index.isin(grid).all() or (full and not grid.equals(frame.index)):
        raise ValueError("session gap")
    if not (np.isfinite(frame.values).all() and (frame.volume>=0).all() and
            (frame.low>0).all() and (frame.low<=frame[["open","close"]].min(axis=1)).all()
            and (frame.high>=frame[["open","close"]].max(axis=1)).all()):
        raise ValueError("invalid prices")
    return frame


class History(Historical):
    def __init__(self, api, day):
        super().__init__(api, day)
        self.raw = {}
        self.until += 420

    def download(self,token,method,exchange="NFO"):
        def paced(params):
            return gate.read(method,params,attempts=1,deadline=self.until)
        return super().download(token,paced,exchange)

    def candles(self, token, exchange="NFO"):
        key = exchange,str(token)
        if key not in self.raw:
            self.raw[key] = checked(super().candles(str(token),exchange), self.day, exchange=="NSE")
        return self.raw[key].copy()

    def complete_session(self, token, exchange):
        # A transient partial response must not poison all later comparisons.
        for attempt in range(2):
            try:
                frame = checked(self.candles(token,exchange), self.day, True)
                if exchange == "NFO" and (frame.volume<=0).any():
                    raise ValueError("F1 liquidity gap")
                return frame
            except ValueError:
                self.raw.pop((exchange,str(token)),None)
                if attempt:
                    raise


class ReplayFeed(Feed):
    """Run the deployed Growth scanner with cached histories and a strict time cutoff."""
    def __init__(self, history, spot):
        super().__init__(SimpleNamespace(getCandleData=history.read),
                         SimpleNamespace(minutes=None,subscribe=lambda tokens: None))
        self.history, self.spot = history, spot
        self.bank = None

    def expired(self, end):
        return False

    def candles(self, token, start, end, exchange="NFO"):
        if token=="99926000":
            frame = self.spot
        elif token=="99926009":
            if self.bank is None:
                self.bank = self.download(token,start,end.replace(hour=15,minute=29),"NSE",None)
            return {t:r for t,r in self.bank.items() if start<=t<=end}
        else:
            frame = self.history.candles(token)
        rows = {t:tuple(map(float,r)) for t,r in zip(frame.loc[start:end].index,frame.loc[start:end].values)}
        if exchange=="NFO" and end not in rows:
            # A full-day response can end at 15:29 yet lack the exact 10:29
            # decision candle. Ask again with that minute as the end so the
            # reader can detect a missing tail and consult the reserve.
            fresh = self._angel(token,start,end,exchange,self.history.until)
            if end not in fresh or fresh[end][4]<=0:
                raise ValueError("missing original option minute")
            if any(t not in fresh or fresh[t]!=bar for t,bar in rows.items()):
                raise ValueError("conflicting option history")
            return fresh
        return rows


def merged(name, today):
    old = pd.read_csv(DATA/name,index_col="timestamp",parse_dates=True)
    return pd.concat([old[old.index<today.index[0].normalize()],today])


def f1_events(rows, held, day):
    events = Counter()
    for r in rows:
        for mode in ("entry","exit"):
            if r.get(mode+"_date")==day:
                events[mode,r[mode+"_time"][:5],r["symbol"],r["direction"],int(r["lots"]),float(r[mode+"_p"])] += 1
    if held and str(held["entry_time"])[:10]==day:
        events["entry",str(held["entry_time"])[11:16],held["symbol"],held["direction"],held["lots"],held["entry_p"]] += 1
    return events


def identity(p, *, ignore_price=False):
    if not p:
        return None
    fields = ("symbol","direction","lots","lot_size")
    if not ignore_price:
        fields += ("entry_p",)
    return tuple(p[k] for k in fields)+(pd.Timestamp(p["entry_time"]),)


def f1(feed, ref, lines, save):
    day = feed.day
    state = read("futures_state.json")
    nowpos = read("hybrid_position.json").get("f1")
    g = read("growth.json")
    old = read("futures_state.json",ref)
    pos = read("hybrid_position.json",ref).get("f1")
    before = read("growth.json",ref)["f1"]
    start = pd.Timestamp(old["last_1m_bar"])
    # A flat account switches its history file on the first session after
    # expiry. No live leg crossed contracts, so replay the new series from
    # the old decision cursor. Never migrate a held or unconfirmed position.
    switched = (old["expiry_date"] == str(start.date()) < day and
                start.time() == time(15,25) and not pos and not before["position"] and
                state["expiry_date"] >= day and old["active_symbol"] != state["active_symbol"]
                and old["active_token"] != state["active_token"])
    if switched:
        old = dict(old, **{k:state[k] for k in ("active_symbol","active_token","expiry_date")})
        lines.append("F1 flat after expiry · replay "+state["active_symbol"])
    if old["expiry_date"]<=day or old["active_symbol"]!=state["active_symbol"]:
        rows=[r for r in journal("futures_journal.csv") if r["exit_date"]==day and r["symbol"]==old["active_symbol"]]
        rolls=[r for r in rows if "Rollover" in r["exit_reason"]]
        if nowpos and nowpos["symbol"]==old["active_symbol"] and old["expiry_date"]<=day:
            lines.append("🚨 F1 expired contract still held")
        elif rolls and not nowpos:
            lines.append("⚠️ F1 expiry exit "+rolls[-1]["exit_time"]+" · flat, verify replacement")
        elif rolls and nowpos and state["active_symbol"]==nowpos["symbol"] and state["expiry_date"]>day:
            lines.append("F1 rollover recorded · "+nowpos["symbol"]+" · prices unverified")
        else:
            lines.append("❓ F1 contract transition · verify both legs")
        lines.append("F1 expiry replay incomplete · contract records only")
        return
    if (not time(9,15)<=start.time()<=time(15,25) or str(get_next_trading_day(start.date()))!=day
            or old["active_token"]!=state["active_token"]
            or before["cursor"]!=old["last_1m_bar"]):
        raise ValueError("roll or previous gap")
    contract = (pos or nowpos or {}).get("contract")
    if not contract:
        from src.data.real_option_feed import get_active_futures_contract
        contract = get_active_futures_contract(pd.Timestamp(day).date())
    if contract["symbol"]!=old["active_symbol"] or str(contract["token"])!=str(old["active_token"]):
        raise ValueError("contract mismatch")
    if switched and str(contract.get("expiry_date"))[:10]!=state["expiry_date"]:
        raise ValueError("replacement expiry mismatch")
    if isinstance(feed,History):
        spot = merged("hybrid_spot.csv",feed.complete_session("99926000","NSE"))
        today = feed.complete_session(contract["token"],"NFO")
    else:
        spot = merged("hybrid_spot.csv",feed.candles("99926000","NSE"))
        today = checked(feed.candles(contract["token"]),day,True)
    if (today.volume<=0).any():
        raise ValueError("F1 liquidity gap")
    fut = merged("nifty_fut_1min_real.csv",today)
    prior=pd.date_range(start,start.replace(hour=15,minute=29),freq="min")
    if not prior.isin(spot.index).all() or not prior.isin(fut.index).all():
        raise ValueError("prior close missing")
    end = today.index[-1]
    result, buys, sells, cursor, last = step_hybrid_f1(
        fut.reset_index(),pos,start,old["last_15m_bar"],end,contract,spot.reset_index(),before["balance"])
    if cursor!=end.replace(minute=25) or last!=end.replace(minute=0):
        raise ValueError("incomplete F1 replay")
    if any(str(e["entry_time"])[:10]!=day for e in buys) or any(e["exit_date"]!=day for e in sells):
        raise ValueError("previous trades unresolved")
    projected = Counter()
    for e in buys:
        projected["entry",str(e["entry_time"])[11:16],e["symbol"],e["direction"],e["lots"],e["entry_p"]] += 1
    for e in sells:
        projected["exit",e["exit_time"][:5],e["symbol"],e["direction"],int(e["lots"]),e["exit_p"]] += 1
    actual = f1_events(journal("futures_journal.csv"),nowpos,day)
    lines.append(f"⚡ F1 · 75 boundaries · replay {len(buys)} entries / {len(sells)} exits")
    # Preserve price differences without reporting a matched exit as missing.
    def decisions(events):
        return Counter(k[:-1] for k in events.elements())
    price_only = projected!=actual and decisions(projected)==decisions(actual)
    if price_only:
        for event in (projected-actual).elements():
            mode,tm,symbol,side,lots,price=event
            lines.append(f"⚠️ F1 fill price differs · {tm} {mode} {symbol} {side} ×{lots} · replay ₹{price:.2f}")
    for label, diff in ([] if price_only else [("⚠️ Replay only",projected-actual),("⚠️ Paper only",actual-projected)]):
        for mode,tm,symbol,side,lots,price in diff.elements():
            lines.append(f"{label} · {tm} {mode} {symbol} {side} ×{lots} ₹{price:.2f}")
    for (mode,tm,symbol,side,lots,price),count in actual.items():
        lines.append(f"Paper {tm} {mode} {symbol} {side} ×{lots} ₹{price:.2f}")
    # A matched same-day entry with different prices is still the same
    # position. Report risk drift and final-bar warnings before returning.
    same_entry = price_only and result and str(result["entry_time"])[:10]==day
    if (decisions(projected)!=decisions(actual) or
            identity(result,ignore_price=same_entry)!=identity(nowpos,ignore_price=same_entry)):
        lines.append("⚠️ F1 mismatch · checkpoint unchanged")
        return
    if result:
        drift = [k for k in ("sl_p","stop_stage","peak_pts","be_armed") if result[k]!=nowpos[k]]
        if drift:
            details = ", ".join(f"{k} {nowpos[k]} → {result[k]}" for k in drift)
            lines.append("⚠️ F1 trades matched but trailing state differs (paper → replay) · "+details+" · checkpoint unchanged")
        final = _bars(spot,5).iloc[-1]
        signal = compute_futures_15m_indicators(_bars(spot,15).reset_index()).iloc[-1].signal
        short = result["direction"]=="SHORT"
        hit = final.high>=result["sl_p"] if short else final.low<=result["sl_p"]
        lines.append(f"{result['direction']} {result['symbol']} · stop {result['sl_p']:.2f} · close ₹{today.close.iloc[-1]:.2f}")
        live_hit = final.high>=nowpos["sl_p"] if short else final.low<=nowpos["sl_p"]
        if hit or live_hit or signal==(1 if short else -1):
            lines.append("⚠️ Final bar calls for exit at next open")
        if drift:
            return
    if price_only:
        lines.append("F1 decisions matched · price discrepancy · checkpoint unchanged")
        return
    if not save:
        lines.append("F1 matched · read-only")
        return
    if (g["f1"]["cursor"]!=state["last_1m_bar"] or pd.Timestamp(state["last_1m_bar"])>cursor
            or bool(g["f1"]["position"])!=bool(nowpos)):
        raise ValueError("ledger mismatch")
    state.update(last_1m_bar=cursor.isoformat(),last_15m_bar=last.isoformat())
    g["f1"]["cursor"]=state["last_1m_bar"]
    if nowpos:
        if any(g["f1"]["position"].get(k)!=nowpos[k] for k in ("sl_p","direction","entry_p","symbol","lots")):
            raise ValueError("F1 summary mismatch")
        g["f1"]["position"].update(mark=float(fut.at[cursor,"open"]),asof=str(cursor)[:16])
    for name,frame in zip(SYNC,(spot,fut)):
        # Keep historical rows byte-stable, replace only today's session.
        path=DATA/name
        with path.open(encoding="utf8") as stream:
            prefix=[line for line in stream if line.startswith("timestamp,") or line[:10]<day]
        path.write_text("".join(prefix)+frame.loc[day:].to_csv(header=False),encoding="utf8")
    for name,obj in zip(SYNC[2:],(g,state)):
        (DATA/name).write_text(json.dumps(obj,indent=2,allow_nan=False),encoding="utf8")
    lines.append("✅ F1 matched · candles through 15:29 · checkpoint 15:25")

def actual_options(day, growth):
    """Return entry minutes, exit minutes and contracts from durable paper records."""
    records = []
    for row in journal("trade_journal.csv"):
        if row["date"]!=day or not row["strategy"].startswith("Portfolio P"):
            continue
        slot=row["strategy"].split()[1].rstrip(":").lower()
        records.append((slot,row["symbol"],pd.Timestamp(row["entry_date"]+" "+row["entry_time"]),
                        pd.Timestamp(day+" "+row["exit_time"]),row))
    for slot,p in read("active_positions.json").items():
        if p and slot in EVALUATE:
            records.append((slot,p["symbol"],pd.Timestamp(p["entry_time"]),None,p))
    for p in [*growth["history"],*growth["positions"].values()]:
        if "exit" not in p or p["exit"][:10]==day:
            records.append((p["strategy"],p["symbol"],pd.Timestamp(p["entry"]),
                            pd.Timestamp(p["exit"]) if p.get("exit") else None,p))
    return records


def compare_entry(signal, filled, reason):
    if signal and filled:
        return "✅ "+signal if signal==filled else f"⚠️ Contract differs · replay {signal}, paper {filled}"
    if filled:
        return "⚠️ Paper only · "+filled
    if signal:
        blocked=reason.startswith(("blocked · ","Pause ","Managing ","P3 already","Monthly ","Weekly ","Daily ","No free "))
        return ("⏸ Filtered · " if blocked else "⚠️ Possible missed entry · ")+signal
    return "No setup"


def entry_guard(records,slot,at):
    for key,_,opened,closed,_ in records:
        if slot=="p2" and key in ("p2","p3") and closed is not None and closed.date()==at.date() and closed<=at:
            return "Pause after swing exit"
        if key==slot and opened.floor("min")<at:
            if closed is None or closed>=at:return "Managing existing position"
            if opened.date()==at.date():return "Daily entry limit"
    return ""


def entries(feed, growthfeed, frame, records, scans, audit, lines):
    day=feed.day
    opening=pd.Timestamp(day+" 09:15")
    candidates={}
    checked_entries=set()
    feed.book="E"
    schedule=[(pd.Timestamp(day+" "+at),slot) for slot,at in expected(day)]
    schedule.extend((opening+(i+1)*MIN,s) for i,s in
                    [*((m,"NIFTY") for m in range(14,285,30)),*gm.SIGNALS.items()])
    for at,slot in sorted(schedule):
        label=f"{at:%H:%M} {NAMES.get(slot,slot.upper())}"
        actual=[sym for s,sym,t,_,_ in records if slot==s and t.floor("min")==at]
        filled=", ".join(actual)
        checked_entries.add((slot,at))
        if slot in EVALUATE:
            rows=[r for r in scans if r["slot"]==slot and pd.Timestamp(r["time"]).floor("min")==at]
            reason=" / ".join(dict.fromkeys(r["reason"] for r in rows)) or "missing"
            if any(r.get("warning") for r in rows):
                reason="flagged · "+reason
        else:
            reason=audit.get((at-MIN).strftime("%Y-%m-%d %H:%M"),"missing")
        if (not filled and reason=="Managing existing position"
                and entry_guard(records,slot,at)==reason):
            lines.append(f"{label} · Occupied | live {reason}")
            continue
        try:
            if slot in EVALUATE:
                if frame.empty:raise ValueError("No spot history")
                feed.use_scan(rows,slot,at)
                feed.scan=None
                feed.spot_reason="No signal"
                signal=EVALUATE[slot](feed,frame[frame.timestamp<at],at.date(),at,
                                      signal_only=True,max_entry_lag_mins=1)
            else:
                signal=growthfeed._scan((at-MIN).to_pydatetime(),slot)
            symbol=signal["symbol"] if signal else ""
            if signal:
                candidates[slot,at,symbol]=signal
            guard=entry_guard(records,slot,at)
            result=compare_entry(symbol,filled,guard or reason)
            if guard and signal:result+=" · "+guard
            if not signal and not filled and slot in EVALUATE:
                result=feed.scan["reason"] if feed.scan else feed.spot_reason
        except Exception as exc:
            result="❓ Unverified "+diagnosis(exc)+(" · paper "+filled if filled else "")
        if reason in ("missing","data error","paused or timed out","awaiting quote") or reason.startswith("flagged"):
            reason="⚠️ "+reason
        lines.append(f"{label} · {result} | live {reason}")
    for s,sym,t,_,_ in records:
        if str(t.date())==day and (s,t.floor("min")) not in checked_entries:
            lines.append(f"⚠️ Off-schedule paper entry {s} {sym} {t:%H:%M}")
    return candidates


def entry_state(slot,sym,at,row,candidates):
    if slot not in EVALUATE:
        return dict(row,stop=row["ep"]*(1-gm.SL[slot]),state="stop",pending="",peak=0.,
                    bars=0,dip=0,recovered=False,last="",mae=0.)
    signal=dict(candidates.get((slot,at.floor("min"),sym),{}))
    order=row.get("entry_order") or json.loads(row["entry_depth"])["execution"]
    if not signal:
        from src.data.real_option_feed import ensure_scrip_master
        contract=next(c for c in ensure_scrip_master(name="NIFTY") if str(c["token"])==str(order["token"]) and c["symbol"]==sym)
        upper=slot.upper()
        signal=dict(slot_key=slot,symbol=sym,contract=contract,
                    expiry_date=str(datetime.strptime(contract["expiry"],"%d%b%Y").date()),
                    max_hold_days=getattr(config,upper+"_MAX_HOLD_DAYS",0),
                    max_hold_mins=getattr(config,upper+"_MAX_HOLD_MINS",None))
        for k in ("trail_trigger_pct","trail_floor_pct","trail_giveback_pct"):
            signal[k]=getattr(config,upper+"_"+k.upper(),None)
    signal.update(book="E",entry_time=str(at),trail_armed=False)
    apply_entry(signal,order)
    return signal


def exit_trigger(slot,p,frame,crosses):
    # A partial entry minute may contain pre-fill extremes. Do not use them.
    for t,r in frame.iterrows():
        if r.volume<=0:
            raise ValueError("empty minute")
        if slot in EVALUATE:
            if p.get("pending_exit") or t>=pd.Timestamp(p["deadline"]).ceil("min"):
                return t,"pending/time"
            stop=p["sl_p"]
            if p.get("trail_armed"):
                stop=max(stop,round(p["entry_p"]*(1+p["trail_floor_pct"]),2),
                         round(p["peak_p"]*(1-p["trail_giveback_pct"]),2))
            if r.low<=stop:return t,"trail" if p.get("trail_armed") else "stop"
            if r.high>=p["tp_p"]:return t,"target"
            if p.get("trail_trigger_pct") and r.high>=p["entry_p"]*(1+p["trail_trigger_pct"]):
                p["trail_armed"]=True
            if p.get("trail_armed"):p["peak_p"]=max(p["peak_p"],r.high)
        else:
            if p["pending"] or gm.timed(p,str(t.date()),minute(t)):return t,"pending/time"
            reason=gm.barrier(p,r.low,r.high)
            if reason:return t,reason
            gm.advance(p,t.strftime("%Y-%m-%d %H:%M"),r.high,r.low,r.close,
                       crosses.get(t,(p["side"],))[0]!=p["side"])
            if p["pending"]:return t,p["pending"]
    return None,""


def missing_trade_minutes(token, bars, start, end, evidence=None):
    """Require independent same-session turnover evidence for each absent minute."""
    absent = pd.date_range(start,end,freq="min").difference(bars.index)
    if isinstance(evidence,dict):
        quiet=evidence.get(str(token),set())
        absent=absent.difference([t for t in absent if t.isoformat() in quiet])
    if not len(absent):
        return absent
    import gzip
    from src.data.held_bars import HeldBars
    from src.data.stream_minutes import StreamMinutes
    checkpoint = DATA/"final_e_minutes.json.gz"
    if not checkpoint.exists():
        return absent
    day, payload, _ = json.loads(gzip.decompress(checkpoint.read_bytes()))
    if day!=str(start.date()) or end.date()!=start.date():
        return absent
    stream = StreamMinutes(live=True)
    token = str(token)
    for ts,*values,total in payload.get(token,[]):
        t = datetime.fromisoformat(ts)
        if (len(values)!=6 or t.date()!=start.date() or t.second or t.microsecond
                or t in stream.closed[token] or not 0<values[4]<=total):
            return absent
        stream.closed[token][t] = tuple(values)
        stream.totals[token][t] = total
    quiet = HeldBars(stream).inactive(token,start,end)
    return absent.difference(list(quiet))


def exits(feed, growthfeed, records, candidates, ref, lines):
    day=feed.day
    opening=pd.Timestamp(day+" 09:15")
    previous=read("active_positions.json",ref)
    try:
        if growthfeed is not None:
            previous.update(read("growth.json",ref)["growth"]["positions"])
    except subprocess.CalledProcessError:
        lines.append("❓ Growth opening ledger unavailable")
    for s,p in previous.items():
        if p and not any(slot==s and p["symbol"]==sym and at<opening for slot,sym,at,_,_ in records):
            lines.append(f"⚠️ {s} missing carried position or exit record")
    if not records:lines.append("No recorded option positions to check")
    for slot,sym,at,exit_at,row in records:
        actual="open" if exit_at is None else f"exit {exit_at:%H:%M} · net ₹{float(row.get('net',row.get('net_pnl'))):+,.2f}"
        label=f"{NAMES.get(slot,slot.upper())} {sym} · paper {actual}"
        try:
            p=dict(previous[slot]) if at<opening else entry_state(slot,sym,at,row,candidates)
            if p["symbol"]!=sym:raise ValueError("opening mismatch")
            token=p["contract"]["token"] if slot in EVALUATE else p["token"]
            start=max(opening,at.floor("min")+MIN)
            end=exit_at.floor("min") if exit_at is not None else opening+374*MIN
            bars=feed.candles(token).loc[start:end]
            missing = missing_trade_minutes(token,bars,start,end,getattr(feed,"quiet",None))
            if bars.empty or len(missing):
                first = missing[0] if len(missing) else start
                lines.append(f"{label} | ❓ Exit unverified · incomplete trade path from {first:%H:%M}")
                continue
            crosses=growthfeed.nifty(end.to_pydatetime()) if slot=="NIFTY" else {}
            ts,why=exit_trigger(slot,p,bars,crosses)
            if ts is None:
                detail="No candle trigger" if exit_at is None else "❓ Paper exit only · check bids"
            else:
                status="⚠️ Possible missed exit" if exit_at is None else (
                    "⚠️ Earlier trigger" if ts+2*MIN<=exit_at else "Trigger near exit")
                detail=f"{status} {ts:%H:%M} {why}"
        except Exception as exc:
            detail="❓ Exit unverified · "+diagnosis(exc)
        lines.append(label+" | "+detail)

def verify_final_exits(api):
    """Read-only repeat of the P1–P4 audit from recorded orders, without alerts."""
    paper_only()
    day=str(ist_now().date())
    ref=git("rev-list","-1","--before="+day+"T09:14:59+05:30","HEAD").decode().strip()
    if not ref or ist_now().time()<time(15,35):
        raise RuntimeError("Closing snapshot unavailable")
    records=[r for r in actual_options(day,read("growth.json")["growth"]) if r[0] in EVALUATE]
    lines=[]
    exits(History(api,day),None,records,{},ref,lines)
    for line in lines:
        print("[Exit audit]",line)


def diagnosis(exc):
    # Only fixed local messages are safe to send. SDK exceptions can contain headers.
    known = {"missing original option minute","conflicting option history","bad timestamps","session gap","invalid prices","Missing historical data",
             "Missing signal minute or OI","Session mismatch","roll or previous gap",
             "contract mismatch","F1 liquidity gap","prior close missing","incomplete F1 replay",
             "previous trades unresolved","ledger mismatch","F1 summary mismatch","Missing contract"}
    return str(exc) if isinstance(exc,ValueError) and str(exc) in known else type(exc).__name__


def section(lines,title,fn,*args):
    lines.append("\n"+title)
    try:
        return fn(*args)
    except Exception as exc:
        lines.append("❓ Unverified · "+diagnosis(exc))
        return None


def daily_execution(day, records, lines):
    from src.execution_review import execution_review
    lines.extend(execution_review(day,records,journal("futures_journal.csv")))


def reconcile(api,day,scans,ref,save=False,quiet=None):
    feed=History(api,day)
    feed.quiet=quiet
    lines=[f"🔍 Nine · {day} IST · PAPER",
           "🅱️ P2 + P3 · independent entries",
           "Candle replay vs paper records. Signals are candidates, not guaranteed fills.",
           "Bid paths, partial entry minutes, P3 bid protection and available capital cannot be reconstructed from candles."]
    if git("ls-tree","--name-only",ref,"data/hybrid_position.json"):
        section(lines,"⚡ Futures",f1,feed,ref,lines,save)
    else:
        lines.append("❓ F1 opening snapshot predates unified bot · checkpoint unchanged")
    g=read("growth.json")
    records=actual_options(day,g["growth"])
    try:
        spot=merged("nifty_1min_real.csv",feed.candles("99926000","NSE"))
    except Exception:
        lines.append("❓ NIFTY spot unavailable")
        spot=pd.DataFrame(columns=["close"],index=pd.DatetimeIndex([],name="timestamp"))
    replay=ReplayFeed(feed,spot)
    candidates=section(lines,"📋 Entries · execution times",entries,feed,replay,spot.reset_index(),
                       records,scans,g["audit"],lines) or {}
    section(lines,"📤 Option exits",exits,feed,replay,records,candidates,ref,lines)
    section(lines,"📊 Execution review",daily_execution,day,records,lines)
    flags=sum("⚠️" in line or "❓" in line for line in lines)
    lines.insert(1,f"{flags} lines need review · no trades added or removed")
    lines.insert(2,"🟢 P1–P4 + Cond60 · 🔵 E4, BN1, Buffer · ⚡ F1")
    return "\n".join(lines)


def close_archives(feed, lines):
    """Archive only verified complete sessions, separately from trade state."""
    state=read("futures_state.json")
    sources=[("nifty_1min_real.csv","99926000","NSE"),
             ("banknifty_1min_real.csv","99926009","NSE"),
             ("hybrid_spot.csv","99926000","NSE")]
    if state.get("expiry_date","")>=feed.day and state.get("active_token"):
        sources.append(("nifty_fut_1min_real.csv",state["active_token"],"NFO"))
    written=[]
    for name,token,exchange in sources:
        path=DATA/name
        try:
            frame=checked(feed.complete_session(str(token),exchange),feed.day,True)
            if exchange=="NFO" and (frame.volume<=0).any():
                raise ValueError("Illiquid futures session")
            with path.open(encoding="utf8") as source:
                prefix=[line for line in source if line.startswith("timestamp,") or line[:10]<feed.day]
            if not prefix or not prefix[0].startswith("timestamp,") or not prefix[-1].endswith("\n"):
                raise ValueError("Unexpected CSV header")
            temp=path.with_suffix(".session.tmp")
            temp.write_text("".join(prefix)+frame.to_csv(header=False),encoding="utf8")
            temp.replace(path)
            written.append(str(path))
            lines.append("✅ "+name+" · 375 sealed minutes")
        except Exception as exc:
            lines.append("⚠️ "+name+" incomplete · "+type(exc).__name__)
    return written


def concise_report(report):
    rows=report.splitlines()
    flags=[r for r in rows if any(c in r for c in ("⚠","❓","🚨"))]
    issues=[r for r in flags if "Possible missed" in r or "❓" in r or "🚨" in r
            or "⚠" in r.split(" | live ")[0]]
    output=[rows[0],f"📋 {len(flags)} checks flagged · {len(issues)} need review"]
    output.extend(r for r in rows if r.startswith(("💰 ","📐 ")))
    output.extend(r[:190] for r in issues[:10])
    if len(issues)>10:
        output.append(f"… {len(issues)-10} more in report")
    run=os.getenv("GITHUB_RUN_ID")
    if run:
        output.append("📎 Full replay · https://github.com/don9116969-cmd/NF-OP-ANT/actions/runs/"+run)
    output.append("Paper only · no fills changed")
    return "\n".join(output)


def main():
    paper_only()
    now=ist_now()
    day=str(now.date())
    if now.time()<time(15,35) or not is_trading_day(now.date()) or day!=health.DAY:
        raise RuntimeError("Outside after-close session")
    from src.utils.git_sync import unified_destination
    if not unified_destination():raise RuntimeError("Wrong repository")
    ref=git("rev-list","-1","--before="+day+"T09:14:59+05:30","HEAD").decode().strip()
    if not ref:raise RuntimeError("Opening snapshot unavailable")
    if any(run["status"]=="in_progress" for run in health.day_runs()):
        raise RuntimeError("Session still running")
    quiet={}
    try:
        scans=archives(quiet)["E"]
    except Exception:
        scans=[]
    from src.data.upstox_primary import history_reader
    api=history_reader()
    report=reconcile(api,day,scans,ref,True,quiet)
    checks=[]
    names=close_archives(History(api,day),checks)
    report+="\n"+"\n".join(checks)
    if "✅ F1 matched" in report:
        names=sorted(set(names+["data/"+n for n in SYNC]))
    if names and git("diff","--name-only","--",*names):
        git("add","--",*names)
        git("commit","-m","Reconcile F1 "+day+" [skip ci]","--",*names)
        git("push","origin","HEAD:refs/heads/main")
    Path("reconciliation.txt").write_text(report,encoding="utf8")
    health.telegram(concise_report(report))
    print("Telegram accepted nine-strategy reconciliation",day)


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        health.telegram("🚨 Daily paper reconciliation failed · "+type(exc).__name__+" · review GitHub Actions")
        raise SystemExit("Reconciliation failed") from None
