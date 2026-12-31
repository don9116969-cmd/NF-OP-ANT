"""Single writer. Background candle scans never mutate either paper account."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import datetime,timedelta
import os
import time

from src.paper_execution import opening_wait
from . import model as gm
from .feed import Feed,minute,MIN,universe
from src.data.history_gate import history
from src.data.paper_depth import ist_now
from .telegram import describe,report
from src.utils.market_calendar import get_next_trading_day

BOOKS = ("growth","shadow")
LATENCY = timedelta(milliseconds=200)


def stamp(t):
    return t.isoformat(" ",timespec="minutes")


def sweep(levels,qty):
    total = 0.
    for price,units in levels:
        take = min(qty,units)
        total += take*price
        qty -= take
        if not qty:
            return total
    return None


def buy(b,c,quote,now,free=None):
    day = stamp(now)[:10]
    for n in range(5,0,-1):
        qty = c["lot"]*n
        debit = sweep(quote.asks,qty)
        if not debit or (free is not None and debit+120*n>free):
            continue
        ep = debit/qty
        if gm.size(b,c["slot"],day,ep,c["lot"],c["liq"],shared_free=free)<n:
            continue
        p = gm.enter(b,c["slot"],stamp(now),c["side"],c["strike"],c["expiry"],
                     c["lot"],ep,c["liq"],limit=n,shared_free=free)
        p.update(token=c["token"],symbol=c["symbol"],fill=quote.timestamp.isoformat(),
                 source=quote.source,reference=c["price"],mark=quote.bids[0][0],asof=str(quote.timestamp),
                 first_high=ep,first_low=ep,first_close=ep,entry_slip=ep/c["price"]-1)
        return p


def replay_start(p):
    base=p.get("gap_anchor",p)
    return datetime.fromisoformat(base["last"])+MIN if base["last"] else datetime.fromisoformat(p["entry"])


def missing_minute(start,end,rows):
    t=start
    while t<=end:
        if minute(t)>=375:
            t=datetime.combine(get_next_trading_day(t.date()),datetime.min.time()).replace(hour=9,minute=15)
        elif t not in rows:
            return t
        else:
            t+=MIN
    return None


class Engine:
    def __init__(self,state,store,send,api,depth):
        self.state,self.store,self.send = state,store,send
        self.unified = state.get("mode")=="unified"
        self.books = ("growth",) if self.unified else BOOKS
        self.signals = gm.SIGNALS
        self.depth = depth
        self.feed = Feed(api,depth)
        self.worker = ThreadPoolExecutor(1)
        self.jobs = {}
        self.offers = {}
        self.cursors = {}
        self.retry = {}
        self.processed = {}
        self.consumed = {}
        self.state.setdefault("audit",{})
        self.paused = os.environ.get("STOP_PAPER","").lower() in ("1","true","yes")
        self.heartbeat = ""
        for _,_,p in self.open():
            depth.track_open(p["token"])
            if self.feed.tape:
                self.feed.tape.watch(p["token"],p["lot"])

    def warm(self,day):
        # Preload instruments outside the decision minute. Retry on demand.
        def prepare():
            for nifty in (True,False):
                try:
                    self.feed.chains[nifty] = universe(day,nifty)
                except Exception as exc:
                    print("Master unavailable",type(exc).__name__)
            if self.unified and self.feed.tape and not self.feed.tape.f1_token:
                from src.data.real_option_feed import get_active_futures_contract
                try:
                    contract = get_active_futures_contract(day,"NIFTY")
                    self.feed.tape.watch(contract["token"],contract["lotsize"])
                    self.feed.tape.f1_token = str(contract["token"])
                    owner = getattr(self.depth,"depth",None)
                    if owner is not None:
                        owner.watch_priority(contract["token"])
                except Exception as exc:
                    print("Futures preload deferred",type(exc).__name__)
        return self.worker.submit(prepare)

    def open(self):
        # Keep pre-existing shadow positions exit-only in unified mode.
        for key in BOOKS:
            for slot,p in list(self.state[key]["positions"].items()):
                yield key,slot,p

    def notify(self,key,text):
        if key not in self.state["alerts"]:
            self.state["alerts"] = self.state["alerts"][-149:]+[key]
            self.send(text)
            self.store.save(self.state)

    def audit(self,end,result):
        key = stamp(end)
        self.state["audit"][key] = result
        print("Growth decision",key,result)
        if result!="awaiting quote":
            self.store.save(self.state)

    def order_exit(self,key,p,reason,ref,now):
        if not p["pending"]:
            p["pending"] = reason
        p.update(trigger=now.isoformat(),exit_ref=ref)
        self.store.save(self.state)
        if key=="growth":
            self.send(f"Exit pending · {p['symbol']} · {p['pending']} · reference ₹{ref:.2f}")

    def snapshot(self,token,after):
        try:
            if self.feed.tape:
                return self.depth.live_quote(token,after)
            return self.depth.snapshot(token,after)
        except Exception as exc:
            # A throttled fallback is an unavailable quote. Keep pending exits.
            raise ConnectionError("depth fallback unavailable") from exc

    def monitor(self,key,slot,p,now):
        token = p["token"]
        day = str(now.date())
        if day>p["expiry"]:
            self.notify("expired"+p["fill"],"Expired unresolved position. Entries suspended. Review "+p["symbol"])
            return
        if not p["pending"] and p["entry"][:10]<day and minute(now)>=0:
            # A late independent opening check must use the stop that was in
            # force at the open, never a stop tightened by later candles.
            if (p.get("last") or "")[:10]<day and p.get("open_risk_day")!=day:
                p.update(open_risk_day=day,open_stop=p["stop"],open_state=p["state"])
            reader=getattr(getattr(self.depth,"depth",None),"upstox",None)
            first=now.replace(hour=9,minute=15,second=0,microsecond=0)
            for source in ("opening_bar","angel_opening"):
                bar=getattr(reader,source,{}).get(str(token))
                if (isinstance(bar,tuple) and len(bar)==4 and bar[0]==first
                        and p.get("open_risk_day")==day and 0<bar[2]<=p["open_stop"]):
                    p.update(opening_low=bar[2],opening_source=source)
                    self.order_exit(key,p,p["open_state"],p["open_stop"],now)
                    break
        if not p["pending"] and gm.timed(p,day,minute(now)):
            self.order_exit(key,p,"expiry" if day==p["expiry"] else "time",p["mark"],now)
        if not p["pending"]:
            tag = key,slot,p["fill"]
            cursor = self.cursors.get(tag,datetime.fromisoformat(p["fill"]))
            if p.get("last"):
                cursor=max(cursor,datetime.fromisoformat(p["last"])+MIN)
            ticks = [(ts,bid) for ts,bid in self.depth.since(token,cursor) if ts>=cursor]
            if not ticks and (now-cursor).total_seconds()>3:
                q = self.snapshot(token,now-timedelta(seconds=2))
                if q:
                    q.validate(ist_now())
                    if q.timestamp>cursor:
                        ticks.append((q.timestamp,q.bids[0][0]))
                if not ticks and (now-max(cursor,now.replace(hour=9,minute=15,second=0))).total_seconds()>30:
                    self.notify("stale"+day+token,"Quote feed delayed · "+p["symbol"])
            for ts,bid in ticks:
                if ts<=datetime.fromisoformat(p["fill"]):
                    continue
                self.cursors[tag] = ts
                p.update(mark=bid,asof=str(ts))
                if stamp(ts)==p["entry"]:
                    p.update(first_high=max(bid,p["first_high"]),first_low=min(bid,p["first_low"]),first_close=bid)
                reason = gm.barrier(p,bid,bid)
                if reason:
                    p.update(trigger_bid=bid,trigger_quote=ts.isoformat())
                    self.order_exit(key,p,reason,p["target"] if reason=="target" else p["stop"],ist_now())
                    break
        if p["pending"]:
            after = datetime.fromisoformat(p["trigger"])+LATENCY
            if now<after:
                return
            q = self.snapshot(token,max(after,now-timedelta(seconds=1)))
            if not q:
                if (now-after).total_seconds()>15:
                    self.notify("exit"+p["fill"],"Exit waiting for fresh depth · "+p["symbol"])
                return
            q.validate(ist_now())
            if (q.token!=token or q.timestamp<after or
                    self.consumed.get((key,token),datetime.min)>=q.timestamp):
                return
            qty = p["lot"]*p["lots"]
            proceeds = sweep(q.bids,qty)
            if not proceeds or minute(ist_now())>=375:
                return
            if opening_wait(ist_now(),p["pending"],q,proceeds/qty,p["stop"],p.get("target")):
                return
            with self.trade_lock if hasattr(self,"trade_lock") else nullcontext():
                self._settle(key,slot,p,token,q,proceeds,qty)

    def _settle(self,key,slot,p,token,q,proceeds,qty):
        if hasattr(self,"shared_used"):
            q.validate(ist_now())
            if self.shared_used.get((token,"SELL"),datetime.min)>=q.timestamp:return
            self.shared_used[token,"SELL"]=q.timestamp
        self.consumed[key,token] = q.timestamp
        xp = proceeds/qty
        p.update(exit_bids=[list(level) for level in q.bids],exit_qty=qty,exit_ask=q.asks[0][0])
        p.update(exit_quote=str(q.timestamp),exit_source=q.source,exit_slip=1-xp/p["exit_ref"],
                 peak=max(p["peak"],xp/p["ep"]-1),mae=min(p["mae"],xp/p["ep"]-1))
        b = self.state[key]
        gm.settle(b,slot,stamp(ist_now()),xp,p["pending"])
        self.store.save(self.state)
        if key=="growth":
            name="🟢 NIFTY · Cond60" if slot=="NIFTY" else "🔵 BANKNIFTY · "+slot
            self.send(f"🏁 {name} · {p['reason']} · net ₹{p['net']:+,.2f}\n"
                      f"{p['symbol']} ×{p['lots']} · ₹{p['ep']:.2f} → ₹{xp:.2f}")

    def apply(self,token,rows,crosses,end=None):
        incomplete=False
        for key,slot,p in self.open():
            if p["token"]!=token or p["pending"]:
                continue
            old,old_state = p["stop"],p["state"]
            if end is not None:
                start=replay_start(p)
                gap=missing_minute(start,end,rows)
                if gap:
                    incomplete=True
                    if "gap_anchor" not in p:
                        fields=("last","stop","state","bars","peak","mae","dip","recovered")
                        p["gap_anchor"]={k:p[k] for k in fields}
                        self.notify("bar-gap"+p["fill"],f"⚠️ {slot} · missing {stamp(gap)} · retrying history, live stops active")
                    # Keep newer live protection while the missing interval is fetched.
                elif "gap_anchor" in p:
                    p.update(p.pop("gap_anchor"))
                    if key=="growth":self.send(f"✅ {slot} · held candle history restored")
            for t,(o,h,l,c,v) in sorted(rows.items()):
                ts = stamp(t)
                if ts<p["entry"] or ts<=p["last"] or v<=0:
                    continue
                if ts==p["entry"]:
                    p["entry_open"] = o
                    p["open_slip"] = p["ep"]/o-1
                    h,l,c = p["first_high"],p["first_low"],p["first_close"]
                reason = gm.barrier(p,l,h)
                if reason:
                    self.order_exit(key,p,reason,p["target"] if reason=="target" else p["stop"],ist_now())
                    break
                gm.advance(p,ts,h,l,c,crosses.get(t,(p["side"],))[0]!=p["side"])
                if p["pending"]:
                    self.order_exit(key,p,p["pending"],c,ist_now())
                    break
            # History repair can tighten a stop, never loosen live protection.
            if p["stop"]<old:
                p["stop"],p["state"]=old,old_state
            if p["stop"]>old and key=="growth":
                self.send(f"{slot} · {p['state']} ₹{old:.2f} → ₹{p['stop']:.2f}\n"+describe(p))
            self.store.save(self.state,p["stop"]>old or p["bars"]%15==1)

        return incomplete

    def process(self,now):
        end = now.replace(second=0,microsecond=0)-MIN
        for tag,future in list(self.jobs.items()):
            if not future.done():
                continue
            del self.jobs[tag]
            kind,token,t = tag
            try:
                result = future.result()
            except Exception as exc:
                self.retry[tag] = now+timedelta(seconds=2 if kind=="scan" else 4)
                if kind=="scan":
                    print("[Decision retry]",token,stamp(t),type(exc).__name__,history.throttles)
                    request = self.feed.scan_request
                    stage = "spot" if request=="spot" else "option"
                    if isinstance(request,tuple) and len(request)>=3:
                        stage = f"{request[1]} {request[2]}"
                    self.state.setdefault("scan_errors",{})[stamp(t)] = f"{type(exc).__name__} · {stage}"
                    self.audit(t,"data error")
                if kind=="scan" and now>=t+2*MIN:
                    self.notify("expired"+stamp(t),f"{token} signal window missed · {stamp(t)} · history unavailable")
                    continue
                if now.second<12:
                    continue
                print("[Growth] Retrying",token,kind,t,type(exc).__name__)
                continue
            if kind=="bars":
                rows,crosses = result
                incomplete=self.apply(token,rows,crosses,t)
                if incomplete:
                    self.retry[tag]=now+timedelta(seconds=12)
                elif t in rows or minute(t)>=375:
                    self.processed[token] = t
                else:
                    self.retry[tag] = now+timedelta(seconds=4)
            else:
                if now>=t+2*MIN:
                    self.audit(t,"paused or timed out")
                    self.notify("expired"+stamp(t),f"⚠️ {token} · scan finished too late · {t:%H:%M} IST")
                    continue
                self.state["seen"] = self.state["seen"][-59:]+[stamp(t)]
                self.audit(t,"awaiting quote" if result else "no qualified setup")
                if result:
                    self.depth.track_open(result["token"])
                    self.offers[token] = (t,result,ist_now()+LATENCY)
                self.store.save(self.state,False)
        if minute(end)<0:
            return
        s = self.signals.get(minute(end))
        if end.minute in (29,59) and minute(end)<285:
            s = "NIFTY"
        # Start on the sealed index event. Keep the normal one-second
        # fallback for slow feeds and never request a forming candle.
        if now.second<1:
            index = "99926000" if s=="NIFTY" else "99926009"
            if not s or not self.feed.tape or not self.feed.tape.stream.lookup(index,end,end):
                return
        # Existing positions get first use of the serial candle worker.
        for key,slot,p in self.open():
            token = p["token"]
            tag = ("bars",token,end)
            if (p["pending"] or self.processed.get(token)==end or self.retry.get(tag,now)>now
                    or any(j[:2]==tag[:2] for j in self.jobs)):
                continue
            held=[q for _,_,q in self.open() if q["token"]==token and not q["pending"]]
            start=min(map(replay_start,held))
            if start<=end:
                self.jobs[tag] = self.worker.submit(self.feed.completed,token,start,end,slot=="NIFTY")

        if s and stamp(end) not in self.state["seen"]:
            tag = ("scan",s,end)
            if tag not in self.jobs and self.retry.get(tag,now)<=now:
                self.jobs[tag] = self.worker.submit(self.feed.scan,end,s)

    def enter(self,now):
        for s,(end,c,after) in list(self.offers.items()):
            if s not in gm.SLOTS or c.get("slot")!=s:
                del self.offers[s]
                continue
            if (now>=end+2*MIN or self.store.failed or self.paused or
                    any(p["expiry"]<str(now.date()) for _,_,p in self.open())):
                del self.offers[s]
                self.audit(end,"paused or timed out")
                self.send(f"Skipped {s} · paused, expired window or checkpoint offline")
                continue
            if now<after or any(p["pending"] for k,_,p in self.open() if k in self.books):
                continue
            q = self.snapshot(c["token"],max(after,now-timedelta(seconds=1)))
            if not q:
                continue
            now = ist_now()
            q.validate(now)
            if q.token!=c["token"] or q.timestamp<after:
                continue
            if now>=end+2*MIN:
                continue
            del self.offers[s]
            filled = False
            reason = "already traded today"
            for key in self.books:
                b = self.state[key]
                if any(r["strategy"]==s and (r["entry"][:10]==str(now.date()) or r["exit"]>=stamp(now)) for r in b["history"]):
                    continue
                if hasattr(self,"pool"):
                    with self.pool.cash:
                        free=self.pool.free(s)
                        current=ist_now()
                        q.validate(current)
                        if current>=end+2*MIN:
                            reason="entry deadline expired"
                            break
                        if self.shared_used.get((c["token"],"BUY"),datetime.min)>=q.timestamp:
                            reason="book already consumed"
                            continue
                        p=buy(b,c,q,current,free)
                        if p:self.shared_used[c["token"],"BUY"]=q.timestamp
                else:
                    p = buy(b,c,q,now)
                if p:
                    p["delay"] = ((current if hasattr(self,"pool") else now)-end-MIN).total_seconds()
                    if key=="growth":
                        filled = True
                        self.audit(end,"filled "+q.source)
                    self.store.save(self.state)
                    if key=="growth":
                        name="🟢 NIFTY · Cond60" if s=="NIFTY" else "🔵 BANKNIFTY · "+s
                        target=f" · TP ₹{p['target']:.2f}" if p["target"] else ""
                        self.send(f"{name} · PAPER BUY\n{p['symbol']} × {p['lots']} lot(s) · ₹{p['ep']:.2f}\n"
                                  f"🛡 SL ₹{p['stop']:.2f}{target} · {p['delay']:.1f}s")
                elif key=="growth":
                    debit = sweep(q.asks,c["lot"])
                    if s in b["positions"]:
                        reason = "position already open"
                    elif not gm.allowed(b,s,str(now.date())):
                        reason = "strategy paused or daily limit reached"
                    elif not debit:
                        reason = "too few units offered for one lot"
                    elif debit>gm.LIMIT[s]:
                        reason = f"one lot ₹{debit:,.2f} exceeds ₹{gm.LIMIT[s]:,}"
                    else:
                        reason = "insufficient free cash or premium allowance"
            if filled:
                continue
            self.audit(end,"blocked · "+reason)
            self.send(f"⏭ {s} · {now:%H:%M} IST\n{reason}")

    def step(self,now):
        day = str(now.date())
        tape = self.feed.tape
        if tape and 0<=minute(now)<375 and getattr(self,"grid_check",None)!=stamp(now):
            if 3<=now.second<=55:
                tape.warm_grid(self.feed.chains,now)
                self.grid_check = stamp(now)
        if self.heartbeat!=stamp(now):
            self.heartbeat = stamp(now)
            if self.unified:
                from src.paper_execution import paused
                self.paused = paused()
            self.state["entry_pause"] = self.paused or bool(self.store.failed)
            self.state["health"] = f"{self.heartbeat} IST · "+("WS connected" if self.depth.connected.is_set() else "WS unavailable")
            if tape:
                start = now.replace(hour=9,minute=15,second=0,microsecond=0)
                missed = []
                for i in (*range(14,285,30),*self.signals):
                    t = stamp(start+i*MIN)
                    if now>=start+(i+2)*MIN and t not in self.state["audit"]:
                        self.state["audit"][t] = "missed"
                        missed.append(t[-5:])
                if missed:
                    self.notify("gap"+stamp(now),"No recorded decision · "+", ".join(missed)+" IST · no late entries")
                for t,result in list(self.state["audit"].items()):
                    if result=="data error" and now>=datetime.fromisoformat(t)+2*MIN:
                        self.notify("expired"+t,f"Unresolved decision · {t} IST · data unavailable")
                summary = tape.stream.summary()
                counts = dict(tape.stats)
                self.state["feed"] = dict(summary,**counts,full=self.depth.rest_calls,errors=self.depth.rest_errors)
                self.state["health"] += (f" · WS reads Nifty {counts.get('ws_99926000',0)} / Bank {counts.get('ws_99926009',0)}"
                    f" / derivatives {counts.get('ws_nfo',0)} · repairs {counts.get('repairs',0)}"
                    f" · reconnects {summary['reconnects']} · FULL errors {self.depth.rest_errors}")
                print("[Feed]",self.state["feed"],"throttles",history.throttles)
            for key in self.books:
                gm.month(self.state[key],day)
            self.state["history_requests"] = history.report()
            self.store.save(self.state,now.minute%10==0)
        if 0<=minute(now)<375:
            for key,s,p in self.open():
                try:
                    self.monitor(key,s,p,ist_now())
                except (ConnectionError,ValueError,TimeoutError,RuntimeError) as exc:
                    self.notify("quote"+day+s,f"{s} · quote rejected {type(exc).__name__}")
        if 0<minute(now)<=375:
            self.process(now)
            if minute(now)<375:
                try:
                    self.enter(ist_now())
                except (ValueError,TimeoutError,ConnectionError,RuntimeError) as exc:
                    self.notify("buy"+day,"Waiting for valid depth · "+type(exc).__name__)

        if tape and self.probe_due(now):
            self.probe = self.worker.submit(self.feed.prepare,now,[p["token"] for _,_,p in self.open()])

    def probe_due(self,now):
        if (not 0<=minute(now)<375 or self.jobs or self.offers or not 15<=now.second<=35
                or not now.minute%5 or (hasattr(self,"probe") and not self.probe.done())):
            return False
        clock = time.monotonic()
        # Keep optional history off the shared lane before 15:00 and
        # the late Bank decisions. Held exits never use this probe gate.
        if self.unified:
            from src.data.session_feed import entry_due
            if (minute(now) in self.signals or minute(now) in range(14,285,30)
                    or minute(now)==343 or any(entry_due(s,now+MIN) for s in ("p1","p2","p3","p4"))):
                return False
        if 331<=minute(now)<=358 and self.feed.chains.get(False):
            # Clock the Bank warmup separately from the optional volume probe.
            # Observe the shared cooldown, even on a retry after an earlier 429.
            return clock >= max(history.next_at, self.feed.next_bank_probe)
        if self.unified:
            # No speculative reads. A prefix is needed only before its first
            # decision. Do not wake the worker for a loaded prefix.
            if self.feed.tape.next_probe>clock or history.next_at>clock:
                return False
            opening=now.replace(hour=9,minute=15,second=0,microsecond=0)
            return any(not self.feed.prefix.get((token,opening-timedelta(days=days)))
                       for token,days,needed in (("99926000",25,minute(now)<=285),
                                                ("99926009",8,13<=now.hour and minute(now)<360))
                       if needed)
        return not history.streak and self.feed.tape.next_probe<=clock

    def summaries(self,day):
        nxt = get_next_trading_day(day)
        start = datetime.combine(day,datetime.min.time())+555*MIN
        expected = [stamp(start+i*MIN) for i in (*range(14,285,30),*self.signals)]
        reasons = [self.state["audit"].get(t,"missed") for t in expected]
        gaps = [t[-5:] for t,r in zip(expected,reasons) if r in ("missed","data error","awaiting quote","paused or timed out")]
        fills = [p for p in self.state["growth"]["history"]+list(self.state["growth"]["positions"].values())
                 if p["entry"][:10]==str(day) and "open_slip" in p]
        if self.unified:
            coverage = f"Options checks · {len(expected)-len(gaps)}/{len(expected)}"
            if gaps:
                coverage += "\n⚠️ Unresolved · "+", ".join(gaps)+" IST"
            self.notify("coverage"+str(day),report(self.state,"/today",day)+"\n"+coverage)
            if nxt.isocalendar()[:2]!=day.isocalendar()[:2]:
                self.notify(str(day)+"/weekly",report(self.state,"/weekly",day))
            if nxt.month!=day.month:
                self.notify(str(day)+"/monthly",report(self.state,"/monthly",day))
            return
        if fills:
            self.notify("slip"+str(day),f"Entry cost vs minute open · {len(fills)} observed · "
                        f"{sum(p['open_slip'] for p in fills)/len(fills):+.2%} · model +0.50%")
        self.notify("coverage"+str(day),f"Decision coverage {len(expected)-len(gaps)}/{len(expected)} · "
                    f"gaps {', '.join(gaps) or 'none'} · WS {self.depth.minutes.summary()['reconnects']} reconnects this shift")
        commands = ["/today","/strategies","/shadow"]
        if nxt.isocalendar()[:2]!=day.isocalendar()[:2]:
            commands.append("/weekly")
        if nxt.month!=day.month:
            commands.append("/monthly")
        for cmd in commands:
            self.notify(str(day)+cmd,report(self.state,cmd,day))
