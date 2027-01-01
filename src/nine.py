"""One paper owner. Separate options accounts, strategy-specific risk and isolated F1."""
import csv
import json
import math
import os
from time import monotonic
from pathlib import Path
from queue import Queue
from threading import Event, RLock, Thread
from datetime import datetime, timedelta
from config import config
from src.paper_execution import paper_only, paused
from src.data.paper_depth import ist_now
from src.growth.state import load, PATH
from src.growth.engine import Engine
from src.growth.hybrid import Futures, snapshot
from src.growth.telegram import report

FILES = ["data/active_positions.json","data/trade_journal.csv","data/growth.json", "data/hybrid_position.json","data/hybrid_spot.csv",
         "data/futures_state.json","data/futures_journal.csv","data/nifty_fut_1min_real.csv"]
from src.portfolios import CAPITAL, account, booked, reserved
PUBLISH = RLock()


def enabled():
    return os.getenv("NFOP_NINE") == "1"


def f1_tokens(position):
    if not position:return set()
    token=str(position["contract"]["token"])
    if not token.isdigit():raise ValueError("Invalid held F1 token")
    return {token}


def tokens():
    state=load()
    held=json.loads(Path("data/hybrid_position.json").read_bytes()).get("f1")
    return f1_tokens(held) | {str(p["token"]) for k in ("growth","shadow") for p in state[k]["positions"].values()}


def available(trader,state,slot="NIFTY"):
    key = account(slot)
    if key == "FUTURES":
        raise ValueError("F1 cannot draw options cash")
    amount = CAPITAL[key] + booked(state["growth"],key) - reserved(state,key)
    if key == "NIFTY":
        # Final E also withholds unsettled same-minute exits.
        amount += trader._available_option_equity() - CAPITAL[key] - trader._deployed_option_capital()
    if not math.isfinite(amount):
        raise ValueError("Invalid options balance")
    return max(0.,amount)


class GrowthDepth:
    """Use the owner's WS snapshots and an independent minute accumulator."""
    rest_calls=rest_errors=0
    def __init__(self,depth):
        self.depth=depth
        self.minutes=depth.growth_minutes
        self.connected=depth.connected
        self.track_open=depth.track_open
        self.since=depth.since
        self.subscribe=depth.subscribe

    def live_quote(self,token,after):
        return self.depth.snapshot(token,after,fallback=False)


class Store:
    def __init__(self,path=PATH):
        self.path=path
        self.failed=False
        self.sync_blocked=False
        self.retry_at=0.
        self.backoff=5.
        self.lock=PUBLISH
        self.dirty=Event()

    @property
    def failed(self):
        return self._failed or self.sync_blocked

    @failed.setter
    def failed(self,value):
        # Successful publication must not clear a ledger or monitoring failure.
        self._failed=value

    def save(self,state,publish=True):
        tmp=self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(state,allow_nan=False,indent=2),encoding="utf8")
        tmp.replace(self.path)
        if publish:self.dirty.set()


def summary(state,day,command="/status",depth=None,now=None):
    from src.portfolios import dashboard
    if command in ("/help","/start"):
        return "📊 /status · /today · /strategies · /performance\n🟢 /nifty · 🔵 /banknifty · ⚡ /futures\n📒 /journal · /download · /scans · /health\n🔒 Paper only"
    if command=="/scans":
        path=Path("data/paper_scans.jsonl")
        lines=["🟢 NIFTY · P1–P4 · this shift · 🅱️ P2 + P3 independent"]
        if path.exists():
            for line in path.read_text(encoding="utf8").splitlines():
                if not line.strip():continue
                event=json.loads(line)
                if event.get("book")=="E" and event["time"][:10]==str(day):
                    lines.append(f"{event['time'][11:16]} {event['slot']} · {str(event.get('reason') or 'unconfirmed')[:70]}")
        if len(lines)==1:lines.append("No records yet")
        from src.signal_recovery import report as late_checks
        late = late_checks(day)
        if late:lines.append(late)
        lines.extend([scans(state,day),f"⚡ F1 through {state['f1'].get('cursor') or 'unconfirmed'} IST"])
        return "\n".join(lines)
    if command=="/health":
        return report(state,command,day)
    command={"/e":"/nifty","/growth":"/strategies"}.get(command,command)
    with open("data/trade_journal.csv",encoding="utf-8-sig") as stream:
        rows=[r for r in csv.DictReader(stream) if r.get("record_type")=="forward_paper" and r["strategy"].startswith("Portfolio P")]
    b=state["growth"]
    f=state["f1"]
    if command=="/trades":
        exits=[(r["date"]+" "+r["exit_time"],r["strategy"].split(":")[0],float(r["net_pnl"])) for r in rows]
        exits.extend((r["exit"],r["strategy"],float(r["net"])) for r in b["history"])
        exits.extend((r["exit"][:10]+" "+r.get("exit_time",""),"F1",float(r["net"])) for r in f["history"])
        return "Nine | Recent paper exits (IST)\n"+("\n".join(
            f"{when[:16]} {slot} INR {net:+,.2f}" for when,slot,net in sorted(exits,reverse=True)[:10]
        ) or "No paper exits")
    if command=="/performance":
        from src.performance import comparison
        return comparison(state, rows, day, now or ist_now())
    pos=json.loads(Path("data/active_positions.json").read_bytes())
    return dashboard(state,rows,pos,day,command,depth,now or ist_now())


def scans(state,day):
    from src.growth.model import SIGNALS
    lines=[]
    for m in (*range(14,285,30),*SIGNALS):
        h,mi=divmod(555+m,60)
        key=f"{day} {h:02}:{mi:02}"
        lines.append(f"{key[-5:]} {SIGNALS.get(m,'Cond60')} · {state['audit'].get(key,'no record')}")
    return "🔎 Cond60 + BANKNIFTY · signal candles IST\n"+"\n".join(lines)


class Nine:
    def __init__(self,trader):
        paper_only()
        if not config.F1_ENABLED or not config.F1_PAPER_ONLY or trader.book!="E":
            raise RuntimeError("Paper-only Final E owner required")
        self.trader=trader
        self.cash=RLock()
        self.stop=Event()
        self.store=Store()
        self.publisher=None
        self.state=load()
        self.state["mode"]="unified"
        self.state["f1_observed"]={k:v for k,v in self.state.get("f1_observed",{}).items()
                                   if k.startswith(str(ist_now().date()))}
        self.state["audit"]={k:v for k,v in self.state.get("audit",{}).items() if k.startswith(str(ist_now().date()))}
        self.messages=Queue()
        from types import SimpleNamespace
        # No order methods are available to either imported engine.
        reader=SimpleNamespace(getCandleData=trader.smart_api.getCandleData,ltpData=trader.smart_api.ltpData)
        self.engine=Engine(self.state,self.store,self.messages.put,reader,GrowthDepth(trader.broker.depth))
        reader_warm=getattr(trader,"standby",None)
        if reader_warm and trader.receipt.get("previous"):
            # Preserve the new engine's held-token registrations. Only copy
            # sealed index prefixes from the current stream generation.
            if reader_warm.generation==trader.broker.depth.growth_minutes.generation:
                self.engine.feed.prefix.update(reader_warm.feed.prefix)
        self.engine.pool=self
        from src.data.upstox_backup import configured
        self.primary=getattr(trader.broker.depth,"upstox",None)
        self.backup=None if self.primary else configured(trader.broker.depth,self.messages.put)
        self.engine.feed.backup=self.backup
        from src.data.held_bars import HeldBars
        trader.held_bars=HeldBars(trader.broker.depth.minutes)
        trader.held_bars.exchange_read=getattr(self.primary,"sealed",None)
        from src.data.live_feed import LiveFeed
        from src.data.grid_repair import GridRepair
        if isinstance(trader.feed,LiveFeed):
            trader.feed.sleep=trader._paper_wait
            trader.feed.backup=self.backup
            trader.held_bars.backup=self.backup
            trader.feed.grid_repair=GridRepair(trader.feed,self.engine.feed.download,
                                               getattr(trader.smart_api,"getOIData",None),trader._paper_wait)
        if trader.receipt.get("previous"):
            self.resume_growth(datetime.fromisoformat(trader.receipt["since"]))
        self.recovering_history = bool(trader.receipt.get("previous") and not trader.receipt.get("recovery")
            and getattr(trader,"handoff_quotes_verified",False) and getattr(trader.feed,"pending_history",None)
            and trader.feed.history_error and not self.store.failed)
        # Only P1-P4 consume this checkpoint. Growth and F1 use separate
        # histories, with their own completeness and account safety checks.
        self.store.history_block = False
        history_only = (trader.receipt.get("previous") and not trader.receipt.get("recovery")
                        and getattr(trader,"handoff_quotes_verified",False) is True
                        and getattr(trader.feed,"history_error",None) and not self.store.failed)
        if history_only and not self.recovering_history:
            self.messages.put("⚠️ P1–P4 history unavailable · entries blocked for these four only")
        elif not self.recovering_history and (trader.receipt.get("recovery") or getattr(trader.feed,"history_error",None)
                or (trader.receipt.get("previous") and not getattr(trader,"handoff_verified",False))):
            self.store.failed=True
            self.messages.put("⚠️ Unverified takeover · new entries suspended, exits monitored")
        self.futures=Futures(reader,self.store,ist_now().date(),self.messages.put)
        self.futures.tape=self.engine.feed.tape
        held = self.futures.trader.active_positions.get("f1")
        if held and self.futures.tape:
            token = next(iter(f1_tokens(held)))
            self.futures.tape.watch(token, held["lot_size"])
            self.futures.tape.f1_token = token
            trader.broker.depth.watch_priority(token)
        self.state["f1"]=snapshot(self.futures.trader)
        self.thread=Thread(target=self.run,daemon=True)
        self.engine.shared_used=self.trader.broker.used
        self.engine.trade_lock=self.cash
        self.sender=Thread(target=self.alerts,daemon=True)
        self.closed=False

    def resume_growth(self,since):
        # The current stop belongs to the morning checkpoint. Pre-transfer
        # prints cannot trigger a stop which may have been raised later.
        gaps=[]
        for key,slot,pos in self.engine.open():
            start=max(since,datetime.fromisoformat(pos["fill"]))
            self.engine.cursors[key,slot,pos["fill"]]=start
            ticks=self.trader.broker.depth.transfer_ticks(str(pos["token"]))
            before=[stamp for stamp,_ in ticks if stamp<=start]
            window=[before[-1] if before else start]+[ts for ts,_ in ticks if ts>start]+[ist_now()]
            if not before or any((b-a).total_seconds()>2 for a,b in zip(window,window[1:])):
                gaps.append(slot)
        if gaps:
            self.trader.handoff_verified=False
            self.store.failed=True
            self.messages.put("⚠️ Growth quote gaps · "+", ".join(gaps)+" · monitoring exits only")

    def transferring(self):
        return bool(self.publisher and self.publisher.is_alive())

    def free(self,slot="NIFTY"):
        if self.store.failed or self.stop.is_set() or paused() or (self.thread.ident is not None and not self.thread.is_alive()):
            return 0.
        return available(self.trader,self.state,slot)

    def alerts(self):
        from src.notifications.notifier import send_telegram_alert
        while True:
            text=self.messages.get()
            try:
                if text is None:return
                from hashlib import sha256
                key=sha256((str(ist_now().date())+text).encode()).hexdigest()[:24]
                send_telegram_alert(text,alert_key="NINE:"+key)
            except Exception as exc:
                print("[Nine] Telegram",type(exc).__name__)
            finally:self.messages.task_done()

    def start(self):
        self.sender.start()
        if self.backup:
            self.backup.thread.start()
        self.thread.start()
        self.repair_thread=Thread(target=self.repair_history,daemon=True)
        self.repair_thread.start()
        from src.signal_recovery import watch
        self.recovery_thread = Thread(target=watch, args=(self, ist_now), daemon=True, name="signal-audit")
        self.recovery_thread.start()
        if self.primary and getattr(self.primary,"reserve",None):
            Thread(target=self.check_opening,daemon=True,name="opening-cross-check").start()

    def check_opening(self):
        # Never hold a portfolio lock or wait for history on the exit path.
        first=ist_now().replace(hour=9,minute=15,second=0,microsecond=0)
        if ist_now()>=first+timedelta(minutes=5):
            return
        tokens={str(p["contract"]["token"]) for p in list(self.trader.active_positions.values())
                if p and p.get("entry_order") and str(p["entry_time"])[:10]<str(first.date())}
        tokens.update(str(p["token"]) for _,_,p in list(self.engine.open())
                      if p["entry"][:10]<str(first.date()))
        while tokens and not self.stop.wait(2):
            now=ist_now()
            if now<first+timedelta(seconds=62):
                continue
            if now>=first+timedelta(minutes=5):
                print("[Held] Angel opening unverified",sorted(tokens))
                return
            for token in list(tokens):
                if self.stop.is_set():
                    return
                try:
                    if self.primary.verify_opening(token,first):
                        tokens.remove(token)
                except Exception as exc:
                    print("[Held] Opening cross-check deferred",token,type(exc).__name__)
            if tokens and self.stop.wait(15):
                return

    def repair_history(self):
        from src.data.live_feed import LiveFeed
        from src.data.history_gate import history, purpose
        import time
        feed=self.trader.feed
        if not isinstance(feed,LiveFeed):return
        feed.repair_enabled=True
        checked=None
        attempts={}
        warned=set()
        gaps={}
        spot_retry=0.
        while not self.stop.wait(.5):
            now=ist_now()
            minute=now.replace(second=0,microsecond=0)
            if now.second>=3:
                # Queue held repairs ahead of background scans. Check local
                # exchange data even during a broker history cooldown.
                def due(slot):
                    p=self.trader.active_positions.get(slot) or {}
                    return attempts.get((slot,p.get("entry_time")),datetime.min)
                for slot in sorted(("p3","p2","p1","p4"), key=due):
                    pos=self.trader.active_positions.get(slot)
                    if not pos or pos.get("pending_exit") or pos.get("closed_record"):
                        continue
                    key=(slot,pos["entry_time"])
                    if now<attempts.get(key,datetime.min):continue
                    try:
                        with purpose("final_e_exit",0):
                            missing=self.trader.held_bars.repair(dict(pos),now,self.engine.feed.download,
                                                             getattr(self.trader.smart_api,"getOIData",None))
                    except Exception as exc:
                        print("[Held] Repair deferred",slot,type(exc).__name__)
                        missing=True
                    if missing:
                        attempts[key]=now+timedelta(seconds=15)
                        since=gaps.setdefault(key,now)
                        if key not in warned and (now-since).total_seconds()>=30:
                            warned.add(key)
                            self.messages.put(f"⚠️ {slot.upper()} · option history gap · retrying, live stops active")
                    else:
                        gaps.pop(key,None)
                        attempts[key]=minute+timedelta(minutes=1)
                        if key in warned:
                            warned.remove(key)
                            self.messages.put(f"✅ {slot.upper()} · option history restored")
                    if self.stop.is_set():break
            if checked==minute or not 5<=now.second<=50 or max(spot_retry,history.next_at)>time.monotonic():
                continue
            try:
                with purpose("spot_gap"):
                    restored=feed.repair_spot(self.engine.feed.download,now)
                if restored and self.recovering_history and not self.store.failed:
                    self.trader.handoff_verified=True
                    self.recovering_history=self.store.history_block=False
                    monitor=getattr(self.trader,"health_monitor",None)
                    if monitor:monitor.stats["handoff_verified"]=True
                    print("[WS] Handover history verified · future scans resumed")
                if self.recovering_history:
                    spot_retry=time.monotonic()+5
                else:
                    checked=minute
            except Exception as exc:
                print("[WS] Spot repair deferred",type(exc).__name__)
                spot_retry=time.monotonic()+10

    def run(self):
        self.engine.warm(ist_now().date())
        warned=False
        while not self.stop.is_set():
            try:
                now=ist_now()
                self.futures.tick(self.state,now)
            except Exception as exc:
                if not self.futures.lagging:
                    self.messages.put("F1 monitor delayed: "+type(exc).__name__)
                self.futures.lagging=True
                self.store.failed=True
            try:
                # A failed futures refresh must never skip a pending options exit.
                self.engine.step(ist_now())
                warned=False
            except Exception as exc:
                self.store.failed=True
                if not warned:
                    self.messages.put("⚠️ Growth monitor · "+type(exc).__name__+" · new options paused")
                warned=True
            # Collect completed scans and post-latency WS offers promptly.
            # Keep the normal idle cadence and never poll the broker here.
            busy = (getattr(self.engine,"offers",None) or getattr(self.engine,"jobs",None)
                    or ist_now().second<2)
            self.stop.wait(.05 if busy else .18)

    def coverage(self,now):
        from src.growth.model import SIGNALS
        flags=[]
        if not self.thread.is_alive() or self.store.failed:flags.append("growth suspended")
        elif paused():flags.append("paper entries paused")
        check=now.hour*60+now.minute-555
        due=[m for m in (*range(14,285,30),*SIGNALS) if m+2<=check]
        audit=self.state["audit"]
        bad=("missed","data error","paused or timed out","awaiting quote")
        done=sum(audit.get(f"{now:%Y-%m-%d} {(555+m)//60:02}:{(555+m)%60:02}","missed") not in bad for m in due)
        if done<len(due):
            # Keep the day degraded, but identify gaps inherited by a healthy successor.
            since = self.trader.receipt.get("since") if self.trader.receipt.get("previous") else None
            start = now.replace(hour=9,minute=15,second=0,microsecond=0)
            inherited = since and all(
                start+timedelta(minutes=m+2) <= datetime.fromisoformat(since)
                for m in due if audit.get(f"{now:%Y-%m-%d} {(555+m)//60:02}:{(555+m)%60:02}","missed") in bad)
            flags.append("inherited growth scans" if inherited else "growth scans")
        cursor=str(self.state["f1"].get("cursor") or "")[:16]
        if check>=2:
            limit=now.replace(hour=15,minute=25,second=0,microsecond=0)
            f1_due=min(limit,now-timedelta(seconds=60))
            f1_due=f1_due.replace(minute=f1_due.minute//5*5,second=0,microsecond=0)
            if self.futures.lagging or not cursor or not f1_due<=datetime.fromisoformat(cursor)<=now:
                flags.append("F1 stale")
        return f"~Growth_{done}/{len(due)}_F1_{cursor[11:] or '-'}",flags

    def publish(self):
        if self.publisher and self.publisher.is_alive():return
        if (self.store.dirty.is_set() and self.trader.shift and not self.stop.is_set()
                and monotonic()>=self.store.retry_at):
            self.publisher=Thread(target=self._publish,daemon=True)
            self.publisher.start()

    def _publish(self):
        if not self.stop.is_set():
            from src.utils.git_sync import git_sync_push
            self.store.dirty.clear()
            if not git_sync_push("Nine paper checkpoint"):
                self.store.dirty.set()
                if not self.store.sync_blocked:
                    self.messages.put("⚠️ Checkpoint delayed · entries paused · retrying")
                self.store.sync_blocked=True
                self.store.retry_at=monotonic()+self.store.backoff
                self.store.backoff=min(120.,self.store.backoff*2)
            elif self.store.sync_blocked:
                self.store.sync_blocked=False
                self.store.backoff=5.
                self.store.retry_at=0.
                self.messages.put("✅ Paper checkpoint restored")

    def close(self,closing=False):
        if self.closed:return
        self.stop.set()
        if self.backup:self.backup.close()
        self.thread.join(timeout=12)
        if getattr(self,"repair_thread",None):self.repair_thread.join(timeout=5)
        if getattr(self,"recovery_thread",None):self.recovery_thread.join(timeout=2)
        if self.publisher:
            self.publisher.join(timeout=90)
            if self.publisher.is_alive():raise RuntimeError("Publisher stalled")
        if self.thread.is_alive():raise RuntimeError("Growth owner did not stop")
        self.futures.close(self.state)
        self.engine.worker.shutdown(wait=True,cancel_futures=True)
        if not closing:
            # No new orders during transfer. Persist any last observed barrier.
            from src.growth.model import barrier
            for key,slot,pos in self.engine.open():
                if pos["pending"]:continue
                cursor=self.engine.cursors.get((key,slot,pos["fill"]),datetime.fromisoformat(pos["fill"]))
                if pos.get("last"):
                    from datetime import timedelta
                    cursor=max(cursor,datetime.fromisoformat(pos["last"])+timedelta(minutes=1))
                for ts,bid in self.engine.depth.since(pos["token"],cursor):
                    if ts<=datetime.fromisoformat(pos["fill"]):continue
                    reason=barrier(pos,bid,bid)
                    if reason:
                        self.engine.order_exit(key,pos,reason,bid,ts)
                        break
        self.store.save(self.state)
        if closing:
            self.messages.put(summary(self.state,ist_now().date(),"/today")+
                              "\n📋 /trades · /scans · /health")
        self.messages.put(None)
        self.sender.join(timeout=25)
        if self.sender.is_alive():raise RuntimeError("Telegram delivery queue stalled")
        self.closed=True
