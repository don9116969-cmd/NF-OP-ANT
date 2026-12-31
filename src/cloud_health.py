"""Daily monitoring of NF-OP-ANT. No broker or trading imports."""
from collections import Counter
import csv
from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
import math
import os
from pathlib import Path
import threading
from zipfile import ZipFile

import requests
import queue
from src.utils.market_calendar import is_trading_day
from src.scan_report import DETAIL_DAY, chunks, expected, report

IST = timezone(timedelta(hours=5, minutes=30))
DATA = Path("data")
SLOTS = ("p1", "p2", "p3", "p4")


def now_ist():
    return datetime.now(IST).replace(tzinfo=None)


DAY = str(now_ist().date())

def telegram(message=None):
    if isinstance(message, list):
        failures = 0
        for report_text in message:
            try:
                telegram(report_text)
            except RuntimeError:
                failures += 1
        if any("Audit incomplete (" in part for part in message):
            raise RuntimeError("Incomplete account report. Retry the closing audit.")
        if failures:
            raise RuntimeError(f"Telegram failed to confirm {failures} portfolio reports")
        return
    if message and len(message) > 3600:
        title = message.split("\n",1)[0]
        for number,part in enumerate(chunks(message,limit=3400),1):
            telegram(f"{title[:120]} · continued {number}\n{part}" if number > 1 else part)
        return
    # Never print Telegram URLs, responses or exception strings containing credentials.
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        raise RuntimeError("Missing Telegram configuration")
    method = "getChat" if message is None else "sendMessage"
    payload = {"chat_id": chat}
    if message is not None:
        payload["text"] = message[:4000]
    try:
        response = requests.post(f"https://api.telegram.org/bot{token}/{method}", json=payload, timeout=12)
        body = response.json()
        if response.ok and body.get("ok") and body.get("result", {}).get("id" if message is None else "message_id"):
            return
    except (requests.RequestException, ValueError):
        pass
    raise RuntimeError("Telegram did not confirm " + method)


from src.paper_books import LABEL, filename, risk_card


def accounts():
    return "E"


def journal(account="A"):
    with (DATA/filename("trade_journal.csv",account)).open(encoding="utf-8-sig", newline="") as f:
        rows = [r for r in csv.DictReader(f) if r.get("date") == DAY
                and r.get("record_type") == "forward_paper" and r["strategy"].startswith("Portfolio P")]
    active = json.loads((DATA/filename("active_positions.json",account)).read_text(encoding="utf-8-sig"))
    positions = [active[k] for k in SLOTS if active.get(k)]
    alerts = json.loads((DATA/"sent_alerts.json").read_text(encoding="utf-8-sig"))
    today = [v for k,v in alerts.items() if DAY in k and isinstance(v,dict) and k.startswith("B:") == (account == "B")]
    return rows, positions, today


def orders(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf8").splitlines() if line.strip()]


def reconcile(events, account="A"):
    rows, positions, alerts = journal(account)
    issues = []
    submitted = Counter()
    terminal = Counter()
    filled = []
    rejected = []
    for e in events:
        if e.get("book","A") != account:
            issues.append("Unexpected paper account")
        if not e["submitted"].startswith(DAY):
            continue
        if e.get("paper") is not True:
            issues.append("Unexpected non-paper record")
        oid = e["order_id"]
        if e["status"] == "SUBMITTED":
            submitted[oid] += 1
            continue
        terminal[oid] += 1
        if e["status"] == "REJECTED":
            rejected.append(e)
            continue
        if e["status"] != "FILLED":
            issues.append("Unknown order state")
            continue
        filled.append(e)
        buy = e["side"] == "BUY"
        start = datetime.fromisoformat(e["submitted"])
        quote = datetime.fromisoformat(e["exchange_time"])
        end = datetime.fromisoformat(e["filled_at"])
        price = e["price"]
        qty = e["quantity"]
        if not (0 < e["bid"] < e["ask"] and start < quote <= end
                and 0 <= e["quote_age_ms"] <= 2000 and 200 <= e["latency_ms"] <= 4000
                and qty == e["filled_qty"] == sum(n for _,n in e["levels"])
                and math.isclose(price*qty,sum(p*n for p,n in e["levels"]),abs_tol=.01)
                and (price >= e["ask"]-1e-8 if buy else price <= e["bid"]+1e-8)):
            issues.append("Check fill depth or timing")
        field = "order_id" if buy else "exit_order_id"
        matches = [r for r in rows if r.get(field) == oid]
        if buy:
            matches += [p for p in positions if (p.get("entry_order") or {}).get("order_id") == oid]
        if len(matches) != 1:
            issues.append("Unmatched or duplicate fill")
        else:
            record = matches[0]
            side = "entry" if buy else "exit"
            if e.get("lots") is not None:
                units = int(float(record.get("lot_size") or 0))
                lots = int(float(record.get("lots") or 1))
                if lots != e["lots"] or units != e["lot_size"] or qty != units*lots:
                    issues.append("Journal lot count or quantity mismatch")
            if abs(float(record[side+"_p"])-price) > .011 or record["symbol"] != e["symbol"]:
                issues.append("Journal price or contract mismatch")
            if str(record.get(side+"_alert_accepted")).lower() != "true":
                issues.append("Trade alert initially unconfirmed")
    if submitted != terminal or any(n != 1 for n in terminal.values()):
        issues.append("Unresolved or duplicate order")
    if any(p.get("pending_exit") for p in positions):
        issues.append("Pending paper exit")
    for r in rows:
        if not r.get("order_id") or not r.get("exit_order_id") or not math.isclose(
                float(r["gross_pnl"])-float(r["charges"]),float(r["net_pnl"]),abs_tol=.02):
            issues.append("Journal ID or net P&L discrepancy")
    pending = sum(bool(a.get("pending")) for a in alerts)
    accepted = sum(bool(a.get("message_id")) for a in alerts)
    if pending or (not accepted and (account in ("A","E") or filled)):
        issues.append("Check Telegram acknowledgements")
    counts = Counter(e["side"] for e in filled)
    lines = [f"🧾 Paper orders {sum(submitted.values())} · buys {counts['BUY']} · sells {counts['SELL']} · rejected {len(rejected)}"]
    if filled:
        lines.append(f"Max fill delay from submission {max(e['latency_ms'] for e in filled)} ms")
    else:
        lines.append("No fills observed. Execution unverified.")
    if rejected:
        lines.append("Latest rejection: " + rejected[-1]["reason"][:100])
    net = sum(float(r["net_pnl"]) for r in rows)
    lines += [f"📒 Journal {len(rows)} closed · {len(positions)} open · net ₹{net:,.2f}",
              f"Telegram API acknowledgements {accepted} · pending {pending}"]
    if issues:
        lines.append("⚠️ Review: " + ", ".join(dict.fromkeys(issues)))
    return lines


def scan_counts(account):
    """Only count unique scheduled windows with a clean decision in this account."""
    records = orders(DATA / filename("paper_scans.jsonl",account))
    windows = set(expected(DAY))
    totals = Counter()
    clean = set()
    for event in records:
        if event["time"][:10] != DAY:
            continue
        key = (event["slot"],event["time"][11:16])
        totals[key] += 1
        if (key in windows and event.get("book","A") == account
                and not event.get("warning") and event.get("reason")):
            clean.add(key)
    counts = Counter(slot for slot,minute in clean if totals[slot,minute] == 1)
    return "/".join(str(counts[slot]) for slot in SLOTS)


def compact_status(lines,minute,stats,scans,book,stale):
    """Keep the full audit trail in the runner and surface exceptions immediately."""
    issues = [line for line in lines if line.startswith(("⚠","🚨","Latest rejection","🧾","📒","🛡"))
              or "MISSING" in line]
    ok = not stale and book.startswith("Fresh")
    summary = [f"📊 Final E · PAPER · {minute} IST",
               ("🟢 Live quotes" if ok else "⚠️ Check quotes")+
               f" · {len(scans)} scans · {sum(bool(e.get('warning')) for e in scans)} flagged"]
    for key,record in stats["held_books"].items():
        summary.append(f"📡 {key} · {record['fresh']}/{record['samples']} fresh")
    for e in scans:
        if e.get("warning") or e["slot"] in ("p2","p3"):
            summary.append(f"{e['time'][11:16]} {e['slot'].upper()} · {e.get('reason','unverified')}")
    if {e["slot"] for e in scans if e.get("reason")=="Filled"} >= {"p2","p3"}:
        summary.append("🅱️ P2 + P3 both filled · /nifty for exposure")
    return summary + issues


class FeedMonitor:
    """Sample the existing reader without blocking it or making a second connection."""
    def __init__(self, depth):
        self.depth = depth
        self.stop = threading.Event()
        self.sent = set()
        self.delivered = set()
        self.messages = queue.Queue()
        self.start_time = now_ist()
        self.next_attempt = 0
        self.empty_samples = 0
        self.warned = False
        self.stats = dict(day=DAY, session=os.environ["NFOP_SESSION"], samples=0, fresh=0,
                          first=None, last=None, guard=False, report_errors=0)
        self.thread = threading.Thread(target=self.run, daemon=True, name="paper-health")
        self.stats["held_books"] = {}
        self.stale = set()
        self.gaps = {}
        self.alerted = set()
        self.recovering = {}
        self.first_books = set()
        self.runner = None
        self.last_sent = None
        self.last_issue = None

    def heartbeat(self, now):
        """Only the strategy loop advances completed_poll. This worker only reports it."""
        import time
        trader = self.runner
        if not trader or not trader.shift:
            return
        listener = getattr(trader,"tg_thread",None)
        stop = getattr(trader,"tg_stop",None)
        if trader.shift.transferred or (stop and stop.is_set()):
            return
        if not listener or not listener.is_alive():
            from src.notifications.telegram_interactive_bot import start_interactive_bot_daemon
            trader.tg_thread,trader.tg_stop = start_interactive_bot_daemon(api=self.depth if getattr(trader,"parallel",False) else trader.smart_api)
            self.warn("Restarted the Telegram command listener. Awaiting a successful poll.")
            return
        last = getattr(stop,"last_poll_ok",None)
        poll = trader.completed_poll
        if (now-self.start_time).total_seconds() < 40 and (not poll or not last):
            return
        issues = []
        if not poll or not 0 <= (now-poll).total_seconds() < 145:
            issues.append("scanner stale")
        if not last or time.monotonic()-last > 45:
            issues.append("Telegram polling stale")
        if not self.depth.connected.is_set() or self.empty_samples >= 6:
            issues.append("quotes unconfirmed")
        extra=""
        if os.getenv("NFOP_NINE")=="1" and getattr(trader,"nine",None):
            extra,flags=trader.nine.coverage(now)
            issues.extend(flags)
            if trader.receipt.get("previous") and not getattr(trader,"handoff_verified",False):
                issues.append("handover unverified")
        issue = ", ".join(issues)
        # The F1 worker owns its incident notification. Keep every failure
        # in the machine heartbeat without paging twice for the same delay.
        # A wedged job cannot report its own failure. Keep the independent
        # alarm when the worker has not already raised the incident.
        alerted = "F1 stale" in issues and trader.nine.futures.lagging
        visible = ", ".join(s for s in issues if s!="F1 stale" or not alerted)
        if visible != self.last_issue:
            if visible or self.last_issue:
                self.warn(visible or f"✅ Scanner & Telegram online · {now:%H:%M:%S}")
            self.last_issue = visible
        if self.stale:
            issue = (issue+", " if issue else "")+"held quote stale"
        key = (poll,issue,extra)
        if self.last_sent == key:
            return
        good = scan_counts("E")
        if getattr(trader,"shadow",None):
            good += "|" + scan_counts("B")
        good+=extra
        desc = f"{poll.isoformat() if poll else '-'} {good} {issue or 'ok'}"
        trader.shift.api("statuses/"+os.environ["GITHUB_SHA"],dict(
            state="failure" if issue else "success",
            context="paper/scanner/"+trader.shift.identity,description=desc[:140]))
        self.last_sent = key
        self.stats["last_heartbeat"] = desc

    def check_positions(self, now):
        path = DATA/"active_positions.json"
        if not path.exists():
            return
        positions = json.loads(path.read_text(encoding="utf-8-sig"))
        with self.depth.condition:
            books = self.depth.latest.copy()
        missing = set()
        held = set()
        live = getattr(self.depth,"live",False) is True
        tracked=list(SLOTS)
        if os.getenv("NFOP_NINE")=="1":
            futures=DATA/"hybrid_position.json"
            if futures.exists():
                positions["f1"]=json.loads(futures.read_bytes()).get("f1")
                tracked.append("f1")
            state=json.loads((DATA/"growth.json").read_bytes())
            for key in ("growth","shadow"):
                for slot,p in state[key]["positions"].items():
                    tag=key+" "+slot
                    positions[tag]=dict(contract=dict(token=p["token"]),symbol=p["symbol"],entry_time=p["entry"])
                    tracked.append(tag)
        # Shared strikes need enough simultaneous bid quantity for both exits.
        required = Counter()
        for slot in SLOTS:
            position = positions.get(slot)
            if position and not position.get("closed_record") and position.get("entry_order"):
                token = str(position["contract"]["token"])
                required[token] += int(position["entry_order"]["filled_qty"])
        for slot in tracked:
            pos = positions.get(slot)
            if not pos or pos.get("closed_record"):
                continue
            token = str((pos.get("contract") or {}).get("token",""))
            key = slot.upper()+" "+str(pos.get("symbol",token))
            held.add(key)
            counts = self.stats["held_books"].setdefault(key,dict(samples=0,fresh=0))
            counts["samples"] += 1
            try:
                q = books[token]
                q.validate(now)
                if q.token != token or q.source != "WS" or not self.depth.connected.is_set():
                    raise ValueError("No current WebSocket book")
                if slot=="f1":
                    levels=q.asks if pos["direction"]=="SHORT" else q.bids
                    if sum(size for _,size in levels)<int(pos["lots"])*int(pos["lot_size"]):
                        raise ValueError("Insufficient F1 exit depth")
                if slot in SLOTS and required[token] > sum(size for _,size in q.bids):
                    raise ValueError("Insufficient shared exit depth")
                counts["fresh"] += 1
                self.stats.setdefault("first_books_seen",{}).setdefault(key,now.isoformat())
            except (KeyError,ValueError):
                missing.add(key)
                if live:
                    self.recovering.pop(key,None)
                    since = self.gaps.setdefault(key,now)
                    age = (now-since).total_seconds()
                    if age >= 10 and key not in self.alerted:
                        self.warn(f"🚨 {key} · no fresh quote for {int(age)}s or insufficient exit depth · exits at risk")
                        self.alerted.add(key)
                elif key not in self.stale:
                    self.warn(f"{key} · missing fresh bid/ask at {now:%H:%M:%S} IST. Check position coverage.")
            else:
                if live:
                    self.gaps.pop(key,None)
                    if key in self.alerted:
                        first = self.recovering.setdefault(key,now)
                        if (now-first).total_seconds() >= 6:
                            self.warn(f"✅ {key} · quotes restored · {now:%H:%M:%S}")
                            self.alerted.remove(key)
                            self.recovering.pop(key,None)
                            self.first_books.add(key)
                    elif key not in self.first_books:
                        self.first_books.add(key)
                        if self.stats["session"]=="morning" and str(pos.get("entry_time",""))[:10] < DAY:
                            self.warn(f"🟢 {key} · WS bid ₹{q.bids[0][0]:.2f} / ask ₹{q.asks[0][0]:.2f} · {now:%H:%M:%S}")
                elif key in self.stale:
                    self.warn(f"{key} · fresh bid/ask restored at {now:%H:%M:%S} IST.")
        self.alerted.intersection_update(held)
        for d in (self.gaps,self.recovering):
            for key in set(d)-held:
                d.pop(key)
        self.stale = self.alerted.copy() if live else missing

    def warn(self, message):
        icon = "" if message.startswith(("🏁","🔄","✅","🟢","⚠","🚨")) else "⚠️ "
        self.messages.put(f"{icon}{message} · PAPER")

    def flush(self):
        while not self.messages.empty():
            message = self.messages.get_nowait()
            try:
                telegram(message)
            except Exception:
                self.messages.put(message)
                raise

    def sample(self, now):
        from src.paper_execution import paper_only
        paper_only()
        self.stats["guard"] = True
        with self.depth.condition:
            quotes = list(self.depth.latest.values())
        valid = []
        for q in quotes:
            try:
                q.validate(now)
                valid.append(q)
            except ValueError:
                continue
        self.stats["samples"] += 1
        if not valid:
            return "No fresh two-sided NFO quotes at this check"
        q = max(valid,key=lambda x:x.timestamp)
        stamp = q.timestamp.strftime("%H:%M:%S")
        self.stats["first"] = self.stats["first"] or stamp
        self.stats["last"] = stamp
        self.stats["fresh"] += 1
        bid, bsize = q.bids[0]
        ask, asize = q.asks[0]
        return (f"Fresh NFO books {len(valid)} · token {q.token} at {stamp} IST\n"
                f"Bid ₹{bid:.2f} × {bsize} · ask ₹{ask:.2f} × {asize} · spread ₹{ask-bid:.2f}")

    def tick(self, now):
        if str(now.date()) != DAY or not "09:15" <= now.strftime("%H:%M") < "15:30":
            return
        book = self.sample(now)
        s = self.stats
        self.empty_samples = self.empty_samples + 1 if book.startswith("No fresh") else 0
        if self.empty_samples >= 6 and not self.warned and not getattr(self.depth,"live",False):
            telegram("NF-OP-ANT · No fresh two-sided WebSocket quotes in six consecutive checks. "
                     "Check feed and subscriptions. Paper fills still require valid depth.")
            self.warned = True
        try:
            self.heartbeat(now)
        except Exception as exc:
            self.stats["report_errors"] += 1
            print("[HEALTH] Heartbeat failed",type(exc).__name__)
        minute = now.strftime("%H:%M")
        # End of the afternoon runner can precede 15:20.
        milestones = ("09:20","12:20") if s["session"] == "morning" else ("15:15",)
        if DAY >= DETAIL_DAY:
            milestones = ("09:20","12:20","13:01") if s["session"] == "morning" else ("15:05","15:15")
        if os.getenv("NFOP_NINE")=="1":
            milestones = ("09:20","12:20") if s["session"]=="morning" else ("15:05",)
        due = [m for m in milestones if m <= minute and m not in self.sent]
        if not due:
            return
        failures = []
        for account in accounts():
            if all((account,m) in self.delivered for m in due):
                continue
            try:
                lines = [f"📡 {LABEL[account]} · NF-OP-ANT · {DAY} {minute} IST · {s['session']}",
                         "PAPER guard passed · real orders disabled", book,
                         f"Checks with fresh quotes {s['fresh']}/{s['samples']}"]
                from src.data.stream_minutes import StreamMinutes
                stream = getattr(self.depth,"minutes",None)
                if isinstance(stream,StreamMinutes):
                    summary = stream.summary()
                    self.stats["stream_minutes"] = summary
                    if stream.live:
                        lines.append(f"📶 WS only · readers {len(self.depth.readers)} · "
                                     f"subscriptions {len(self.depth.tokens)+(2 if os.getenv('NFOP_NINE')=='1' else 1)} · token switches {self.depth.switches}")
                    last = summary["last"]
                    lines.append(f"Latest WS spot {last.get('spot','—')} · options {last.get('option','—')} IST "
                                 + (("· WS only" if summary["spot_ready"] else "· WS waiting for spot") if stream.live else
                                    ("· spot calibrated" if summary["spot_ready"] else "· spot REST fallback")))
                    lines.append(f"🕯 WS minutes · spot {summary.get('spot',0)} · options {summary.get('option',0)} "
                                 f"· ready tokens {summary['calibrated']} · mismatches {summary.get('mismatch',0)} "
                                 f"· OHL drift {summary.get('ohl_drift',0)} · discarded {summary.get('discarded',0)} · reconnects {summary['reconnects']}")
                if account == "E":
                    lines.append(risk_card(DATA))
                lines += reconcile(orders(DATA/filename("paper_orders.jsonl",account)),account)
                scans = orders(DATA/filename("paper_scans.jsonl",account))
                if isinstance(stream,StreamMinutes):
                    lines.append(f"Signal data · {sum(e.get('spot_status','').startswith('WS') for e in scans)} WS spot checks "
                                 f"· {sum(e.get('ws_rows',0) for e in scans)} WS option rows "
                                 f"· {sum(e.get('throttles',0) for e in scans)} strike throttles")
                lines.append(f"Session checks {len(scans)} · warnings {sum(bool(e.get('warning')) for e in scans)}")
                if DAY >= DETAIL_DAY and minute >= "10:05":
                    lower = self.start_time.strftime("%H:%M") if s["session"] == "afternoon" else "09:15"
                    if self.sent:
                        lower = max(lower, (datetime.strptime(max(self.sent),"%H:%M")+timedelta(minutes=1)).strftime("%H:%M"))
                    if any(lower <= event["time"][11:16] <= minute for event in scans) or "15:05" in due or "13:01" in due or "12:20" in due:
                        lines.extend(report(DAY,scans,lower,minute))
                if account=="E" and getattr(self.depth,"live",False) is True:
                    lines = compact_status(lines,minute,s,scans,book,self.stale or self.gaps)
                    nine=getattr(getattr(self,"runner",None),"nine",None)
                    if os.getenv("NFOP_NINE")=="1" and nine:
                        lines[0]=lines[0].replace("Final E","NIFTY P1–P4")
                        detail,flags=nine.coverage(now)
                        if "09:20" in due:
                            lines.extend(opening_evidence(s,nine.futures.trader.first_boundary))
                        if getattr(nine,"primary",None):
                            lines.append(f"🛰 Upstox primary · {nine.primary.books} books · {nine.primary.reconnects} reconnects")
                            if "09:20" in due and getattr(nine.primary,"preopen",""):
                                lines.append("🛰 "+nine.primary.preopen)
                            standby=getattr(nine.primary,"reserve",None)
                            if standby:
                                mode="active" if standby.active else "authenticated" if standby.ready.is_set() else "unconfirmed"
                                lines.append(f"Angel One {mode} · {standby.reads} history reads")
                        if getattr(nine,"backup",None):
                            lines.append(nine.backup.status())
                        lines.append("📡 "+detail[1:].replace("_"," "))
                        if flags:lines.append("⚠️ "+", ".join(flags))
                if os.getenv("NFOP_NINE")=="1":
                    print("[monitor]", "\n".join(lines))
                    lines=[line for line in lines if line.startswith(("📊","🟢 Live","⚠","🚨","📡 Growth","📡 P2","📡 P3","📡 F1","⚡ F1","🛰","Angel One","Latest rejection"))]
                    if not lines or not lines[0].startswith("📊"):
                        lines.insert(0,f"📡 PAPER · {minute} IST")
                if os.getenv("NFOP_NINE")!="1":
                    telegram("\n".join(lines))
                self.delivered.update((account,m) for m in due)
            except Exception as exc:
                failures.append(exc)
        if failures:
            raise failures[0]
        self.sent.update(due)

    def run(self):
        if self.start_time.strftime("%H:%M") > ("09:17" if self.stats["session"] == "morning" else "13:05"):
            self.warn(f"Late start at {self.start_time:%H:%M:%S} IST. Earlier windows may be missing.")
        while not self.stop.wait(2):
            try:
                self.check_positions(now_ist())
                self.flush()
                import time
                if time.monotonic() >= self.next_attempt:
                    self.next_attempt = time.monotonic()+20
                    self.tick(now_ist())
            except Exception as exc:
                self.stats["report_errors"] += 1
                print("[HEALTH] Sample or report failed",type(exc).__name__)
                self.stop.wait(5)

    def finish(self, outcome="ended"):
        self.stop.set()
        self.thread.join(timeout=16)
        try:
            if not self.thread.is_alive():
                self.flush()
        except Exception:
            self.stats["report_errors"] += 1
        self.stats["start"] = self.start_time.isoformat()
        self.stats["end"] = now_ist().isoformat()
        self.stats["outcome"] = outcome
        nine=getattr(self.runner,"nine",None)
        if nine and os.getenv("NFOP_NINE")=="1":
            self.stats["f1_first"]=nine.futures.trader.first_boundary
            self.stats["f1_entries"]=list(nine.futures.trader.entry_observations)
            if getattr(nine,"primary",None):
                self.stats["upstox"]=dict(nine.primary.feed.evidence(),primary=True,
                                            books=nine.primary.books,reconnects=nine.primary.reconnects,
                                            preopen=getattr(nine.primary,"preopen",""))
                reserve=getattr(nine.primary,"reserve",None)
                if reserve:
                    self.stats["upstox"]["angel"]=dict(auth=reserve.ready.is_set(),
                        active=reserve.active,reads=reserve.reads,
                        throttles=reserve.throttles,errors=reserve.history_errors)
            else:
                self.stats["upstox"]=nine.backup.evidence() if nine.backup else None
        from src.data.stream_minutes import StreamMinutes
        stream = getattr(self.depth,"minutes",None)
        if isinstance(stream,StreamMinutes):
            self.stats["stream_minutes"] = stream.summary()
        try:
            for account in accounts():
                rows,positions,_ = journal(account)
                if os.getenv("NFOP_NINE")=="1" and outcome=="ended":
                    continue  # Unified owner sends the combined closing P&L.
                self.warn(f"🏁 {LABEL[account]} · " f"{self.stats['session'].title()} session {outcome} at {now_ist():%H:%M:%S} IST. "
                          f"Journal today · {len(rows)} closed · {len(positions)} open · "
                          f"realized net ₹{sum(float(r['net_pnl']) for r in rows):,.2f}. Real orders disabled.")
            if not self.thread.is_alive():
                self.flush()
        except Exception:
            self.stats["report_errors"] += 1
        self.stats["unsent"] = self.messages.qsize()
        self.stats["reports"] = len(self.sent)
        (DATA/"paper_health.json").write_text(json.dumps(self.stats),encoding="utf8")


def start_monitor(depth,runner=None):
    if (os.getenv("NFOP_SESSION") in ("morning","afternoon") and str(now_ist().date()) == DAY
            and os.getenv("GITHUB_EVENT_NAME") in ("schedule","workflow_dispatch")):
        monitor = FeedMonitor(depth)
        monitor.runner = runner
        monitor.thread.start()
        return monitor


def github(path, binary=False):
    url = "https://api.github.com/repos/" + os.environ["GITHUB_REPOSITORY"] + "/" + path
    r = requests.get(url,headers={"Authorization":"Bearer "+os.environ["GH_TOKEN"]},timeout=25)
    if not r.ok:
        raise RuntimeError(f"GitHub Actions request failed ({r.status_code})")
    return r.content if binary else r.json()


def day_runs():
    result = github("actions/workflows/trading_bot.yml/runs?per_page=100&branch=main&created="+DAY)
    return [r for r in result["workflow_runs"]
            if r["event"] in ("schedule","workflow_dispatch") and r.get("conclusion") != "cancelled"
            and r.get("display_title") != "Verify paper runner"
            and str(datetime.fromisoformat(r["created_at"].replace("Z","+00:00")).astimezone(IST).date()) == DAY]


def opening_evidence(stats,first):
    lines=[]
    for key,book in stats.get("held_books",{}).items():
        if key.startswith(("P2 ","P3 ","F1 ")):
            seen=stats.get("first_books_seen",{}).get(key)
            lines.append(f"📡 {key} · first fresh book observed {seen[11:19]} IST"
                         if seen else f"⚠️ {key} · no fresh book observed")
    if first and first[0][:16]==stats["day"]+"T09:15":
        lines.append(f"⚡ F1 09:15 boundary recorded at {first[1][11:19]} IST")
    else:
        lines.append("⚠️ F1 09:15 processing time unverified")
    return lines


def backup_report(shifts,day):
    if any(s and s.get("primary") for _,s in shifts):
        lines=["🛰 Upstox primary · nine strategies"]
        for session,s in shifts:
            if not s or s.get("day")!=day or not s.get("primary") or not s.get("minutes"):
                lines.append(f"⚠️ {session} · Upstox ticks unverified")
            else:
                lines.append(f"📡 {session} · {len(s['minutes'])} live minutes · {s['books']} books · {s['reconnects']} reconnects")
            if s and s.get("preopen"):
                lines.append("🛰 "+s["preopen"])
            if s and s.get("angel"):
                a=s["angel"]
                status="switched" if a["active"] else "authenticated" if a["auth"] else "unavailable"
                lines.append(f"🛟 {session} · Angel One {status} · {a['reads']} history reads")
                if "throttles" in a:
                    lines.append(f"Angel history · {a['errors']} failed attempts incl. {a['throttles']} throttles")
        if len(shifts)<2:
            lines.append("⚠️ Incomplete session evidence")
        return lines
    lines=["🛰 Upstox backup · shared across nine strategies"]
    seen=set()
    gaps=set()
    supplied={}
    minutes=set()
    for session,s in shifts:
        if not s or s.get("day")!=day:
            lines.append(f"⚠️ {session} · backup evidence unavailable")
            continue
        seen.add(session)
        ticks=s["minutes"]
        minutes.update(ticks)
        gaps.update(s["gaps"])
        supplied.update(s["supplied"])
        span=f"{ticks[0]}–{ticks[-1]}" if ticks else "no live ticks verified"
        flag="⚠️ access denied" if s["denied"] else "📡" if ticks else "⚠️"
        lines.append(f"{flag} {session} · {span} · matches {s['matches']} · drift {s['drift']} · blocked checks {s['blocked']}")
    if seen!={"morning","afternoon"}:
        lines.append("⚠️ Incomplete backup coverage. Totals reflect available evidence only.")
    if not seen:
        return lines
    lines.append(f"Live ticks in {len(minutes)}/375 market minutes (any tracked instrument)")
    index=sum(v=="NSE" for v in supplied.values())
    lines.append(f"Unique requested gaps {len(gaps)} · supplied {len(supplied)} "
                 f"(index {index}, derivatives {len(supplied)-index}) · not supplied by Upstox {len(gaps-set(supplied))}")
    if not gaps:
        lines.append("No eligible missing candles requested. Failover untested.")
    elif not supplied:
        lines.append("⚠️ No confirmed candle recoveries. Check scan coverage.")
    else:
        lines.append("Validated candles returned, counted once per instrument and minute.")
    return lines


def previous_delays(state,positions,day):
    # Compare like with like. Do not compare an F1 model clock with option fills.
    previous={}
    def add(label,at,value,scale=1):
        try:
            delay=float(value)/scale
            stamp=str(at)[:10]
            datetime.strptime(stamp,"%Y-%m-%d")
            if stamp<day and 0<delay<=60 and stamp>previous.get(label,("",0))[0]:
                previous[label]=(stamp,delay)
        except (ValueError,TypeError):
            pass
    file=DATA/"trade_journal.csv"
    if file.exists():
        with file.open(encoding="utf-8-sig",newline="") as f:
            for r in csv.DictReader(f):
                if r.get("record_type")=="forward_paper":
                    for slot in SLOTS:
                        if r.get("strategy","").startswith("Portfolio "+slot.upper()+":"):
                            add(slot.upper(),r.get("entry_date"),r.get("entry_signal_to_fill_ms"),1000)
    for p in positions:
        e=p.get("entry_order") or {}
        add(str(e.get("slot")).upper(),e.get("submitted"),e.get("signal_to_fill_ms"),1000)
    for p in state.get("growth",{}).get("history",[]):
        add(p.get("strategy"),p.get("entry"),p.get("delay"))
    return previous


def entry_timing(events,state,entries,day,previous=None):
    lines=["⏱ Paper entry delays · IST · Configuration B"]
    measured=set()
    def comparison(label,delay):
        measured.add(label)
        if not previous or label not in previous:
            return " · no prior baseline"
        date,baseline=previous[label]
        diff=round(delay-baseline,3)
        result="unchanged" if not diff else f"{abs(diff):.3f}s "+("faster" if diff<0 else "slower")
        return f" · {result} vs {date} ({baseline:.3f}s)"
    for e in events:
        if (e.get("side")!="BUY" or e.get("status")=="SUBMITTED" or
                str(e.get("submitted",""))[:10]!=day):
            continue
        label=str(e.get("slot","?")).upper()
        if e.get("status")!="FILLED":
            lines.append(f"⚠️ {label} · {e.get('status')} · no verified fill")
            continue
        try:
            total=e["signal_to_fill_ms"]/1000
            submit=e["signal_to_submit_ms"]/1000
            fill=e["latency_ms"]/1000
            if not (0<=submit<=total<=60 and 0<=fill and abs(total-submit-fill)<.003):
                raise ValueError
            lines.append(f"{label} · {total:.3f}s total · {submit:.3f}s to submit + {fill:.3f}s to fill"+comparison(label,total))
        except (KeyError,ValueError,TypeError):
            lines.append(f"⚠️ {label} · timing missing or inconsistent")
    book=state.get("growth",{})
    for p in [*book.get("history",[]),*book.get("positions",{}).values()]:
        if str(p.get("entry",""))[:10]!=day:
            continue
        delay=p.get("delay")
        slot=p.get("strategy","?")
        lines.append(f"{slot} · {delay:.3f}s signal to paper fill"+comparison(slot,delay)
                     if isinstance(delay,(float,int)) and 0<=delay<=60
                     else f"⚠️ {slot} · fill delay unverified")
    for at,observed in entries:
        try:
            lag=(datetime.fromisoformat(observed)-datetime.fromisoformat(at)).total_seconds()
            if lag<0 or at[:10]!=day:
                raise ValueError
            lines.append(f"F1 {at[11:19]} · {lag:.3f}s to record modeled entry (no broker fill)")
        except (TypeError,ValueError):
            lines.append("⚠️ F1 entry timing unverified")
    if len(lines)==1:
        lines.append("No entry timing records available.")
    if previous is not None:
        absent=[s for s in ("P1","P2","P3","P4","NIFTY","E4","BN1","Buffer") if s not in measured]
        if absent:
            lines.append("No measured option fill · "+", ".join(absent))
        if not entries:
            lines.append("F1 · no modeled entry timing recorded")
        if not measured.intersection(previous):
            lines.append("No same-strategy delay comparison available.")
        if "P3" in previous and "P3" not in measured:
            lines.append(f"P3 prior fill {previous['P3'][0]} · {previous['P3'][1]:.3f}s")
    return lines


def unified_coverage(state, day):
    """Independent audit, with no trading dependencies on the health runner."""
    expected = {m:"Cond60" for m in range(14,285,30)}
    expected.update({339:"E4",354:"BN1",359:"Buffer"})
    audit = state.get("audit",{})
    missing = []
    if state.get("mode") != "unified":
        return ["⚠️ Unified checkpoint missing. Cond60, BANKNIFTY and F1 unverified."]
    for minute,name in expected.items():
        h,m = divmod(555+minute,60)
        at = f"{h:02}:{m:02}"
        reason = audit.get(f"{day} {at}") or "missing"
        if not (reason=="no qualified setup" or reason.startswith(("filled ","blocked · "))):
            missing.append(f"{at} {name} · {reason}")
    lines = [f"🔍 Cond60 + BANKNIFTY · {len(expected)-len(missing)}/{len(expected)} decisions"]
    lines.extend("⚠️ "+detail for detail in missing)
    for minute,name in expected.items():
        h,m=divmod(555+minute,60)
        key=f"{day} {h:02}:{m:02}"
        result=audit.get(key,"")
        if result=="no qualified setup" or result.startswith(("filled ","blocked · ")):
            lines.append(f"{key[-5:]} {name} · {result}")
    cursor = str(state.get("f1",{}).get("cursor") or "")[:16].replace("T"," ")
    if cursor != f"{day} 15:25":
        lines.append("⚠️ F1 closing cursor unconfirmed · "+(cursor or "missing"))
    else:
        lines.append("⚡ F1 processed through 15:25 IST")
    if "f1_observed" in state:
        observed=state["f1_observed"]
        start=datetime.fromisoformat(f"{day}T09:15:00")
        delays=[]
        for i in range(75):
            boundary=start+timedelta(minutes=5*i)
            value=observed.get(boundary.isoformat())
            if value:
                lag=(datetime.fromisoformat(value)-boundary).total_seconds()
                if lag>=0:delays.append(lag)
        late=sum(t>=60 for t in delays)
        missing_times=[]
        late_times=[]
        for i in range(75):
            boundary=start+timedelta(minutes=5*i)
            value=observed.get(boundary.isoformat())
            seconds=(datetime.fromisoformat(value)-boundary).total_seconds() if value else -1
            if seconds<0:missing_times.append(boundary.strftime("%H:%M"))
            if seconds>=60:late_times.append(f"{boundary:%H:%M} (+{int(seconds)}s)")
        if delays:
            lines.append(f"⚡ F1 processing delay · avg {sum(delays)/len(delays):.1f}s · max {max(delays):.1f}s")
        if late_times:lines.append("F1 late · "+", ".join(late_times))
        if missing_times:lines.append("F1 unverified · "+", ".join(missing_times))
        badge="⚠️" if late or len(delays)!=75 else "✅"
        lines.append(f"{badge} F1 updates {len(delays)}/75 · ≥60s {late} · unverified {75-len(delays)}")
    if state.get("entry_pause"):
        lines.append("⚠️ Last Growth checkpoint had entries paused")
    return lines


def closing_message(report):
    if (not isinstance(report,str) or "P1/P2/P3/P4" not in report
            or "Paper guard coverage incomplete" in report or "No scan archive" in report):
        return report
    print(report)
    keep=("⚠","🚨","❓","📋 Decision","🔍 Cond60","✅ F1 updates","⚡ F1 processed","Real orders","Missing evaluation","No order")
    important=list(dict.fromkeys(s for s in report.splitlines() if s.startswith(keep)))
    if not important:
        return report
    return "🩺 PAPER · "+DAY+" · closing checks\n"+"\n".join(important)[:1900]


def final_report(runs, *, strict=False):
    cache = {}
    reports = []
    for account in accounts():
        try:
            reports.append(account_report(runs,account,cache))
        except Exception as exc:
            if strict or len(accounts()) == 1:
                raise
            reports.append(f"🚨 {LABEL[account]} · {DAY} · Audit incomplete ({type(exc).__name__}). "
                           "Scan coverage and fills unverified. Check GitHub Actions.")
    return reports if len(reports)>1 else reports[0]


def stream_evidence(scans):
    """Count decision records, never infer data sources from a healthy socket."""
    ws = rest = unknown = 0
    for event in scans:
        status = event.get("spot_status") or ""
        if status.startswith("WS confirmed"):
            ws += 1
        elif status.startswith("confirmed on attempt"):
            rest += 1
        else:
            unknown += 1
    grids = [e for e in scans if "grid_requests" in e]
    lines = [f"📡 Spot records · WebSocket {ws} · REST {rest} · unconfirmed/other {unknown}"]
    if not grids:
        lines.append("No option grid evidence. Check the decisions below.")
    for e in grids:
        shared = " · shared" if e.get("shared_grid") else ""
        lines.append(f"{e['time'][11:16]} {e['slot'].upper()} grid{shared} · WS rows {e.get('ws_rows',0)} "
                     f"· screened {e.get('screened',0)} · REST requests {e['grid_requests']} "
                     f"· missing {e.get('missing',0)}")
    return lines


def account_report(runs,account,cache):
    def fetch(path, binary=False):
        if path not in cache:
            cache[path] = github(path,True) if binary else github(path)
        return cache[path]

    lines = [f"🏁 {LABEL[account]} · NF-OP-ANT · {DAY} · closing audit (IST)"]
    sessions = set()
    events = []
    verified = []
    transfers = []
    f1_entries = []
    backup_shifts = []
    scans = []
    for r in runs:
        lines.append(f"Run {r['id']} · {r['conclusion'] or r['status']}")
        name = f"paper-orders-{r['id']}-{r['run_attempt']}"
        items = fetch(f"actions/runs/{r['id']}/artifacts")["artifacts"]
        item = next((a for a in items if a["name"] == name and not a["expired"]),None)
        if not item:
            lines.append("No archive (inactive backup or missing evidence).")
            continue
        with ZipFile(BytesIO(fetch(f"actions/artifacts/{item['id']}/zip",True))) as z:
            if filename("paper_orders.jsonl",account) in z.namelist():
                events.extend(json.loads(line) for line in z.read(filename("paper_orders.jsonl",account)).splitlines() if line.strip())
            if filename("paper_scans.jsonl",account) in z.namelist():
                scans.extend(json.loads(line) for line in z.read(filename("paper_scans.jsonl",account)).splitlines() if line.strip())
            if "paper_health.json" not in z.namelist():
                lines.append("Feed evidence missing")
                continue
            s = json.loads(z.read("paper_health.json"))
            if s["day"] != DAY:
                lines.append("Wrong session date")
                continue
            sessions.add(s["session"])
            backup_shifts.append((s["session"],s.get("upstox")))
            if account=="E" and "f1_entries" in s:
                f1_entries.extend(s["f1_entries"])
                if s["session"]=="morning":
                    lines.extend(opening_evidence(s,s.get("f1_first")))
                elif s.get("f1_first"):
                    at,observed=s["f1_first"]
                    lines.append(f"⚡ F1 after transfer · {at[11:16]} processed at {observed[11:19]}")
            if s["session"] == "afternoon":
                transfers.append(s.get("handoff_verified") is True and bool(s.get("handoff")))
            if s.get("handoff"):
                lines.append(s["handoff"])
            elif s["session"] == "afternoon":
                lines.append("No verified takeover receipt. Review session continuity.")
            stream = s.get("stream_minutes")
            if stream:
                lines.append(f"🕯 {s['session']} WS minutes · spot {stream.get('spot',0)} · options {stream.get('option',0)} "
                             f"· mismatches {stream.get('mismatch',0)} · OHL drift {stream.get('ohl_drift',0)} "
                             f"· discarded {stream.get('discarded',0)} · reconnects {stream.get('reconnects',0)}")
                if not stream.get("spot_ready") or not stream.get("option"):
                    lines.append("⚠️ WebSocket calibration or option coverage unconfirmed at session end.")
            if s.get("ws_audit"):
                check = s["ws_audit"]
                opt = check.get("options",{})
                lines.append(f"🔎 Spot WS vs history · gaps {check.get('intraday_missing',check['missing'])} · OHLC differences {check['drift']}")
                if check.get("last_unsealed"):
                    lines.append("15:29 unsealed at close · historical close used for next session.")
                if opt.get("unavailable"):
                    lines.append(f"⚠️ Option history unavailable for {opt['unavailable']} audit requests.")
                if opt.get("samples"):
                    lines.append(f"Option minutes checked {opt['samples']} · close differences {opt['close_drift']} "
                                 f"· volume differences {opt['volume_drift']}")
                else:
                    lines.append("Option candle parity unverified.")
            if s.get("last_heartbeat"):
                lines.append("Scanner poll · P1/P2/P3/P4 · "+s["last_heartbeat"])
            if s.get("end"):
                lines.append(f"{s['session']} · {s['outcome']} at {s['end'][11:19]} IST")
            for key,book in s.get("held_books",{}).items():
                if key.startswith("B ") != (account == "B"):
                    continue
                lines.append(f"{key} · fresh open-position books {book['fresh']}/{book['samples']} samples")
            verified.append(s.get("guard") is True and s["samples"] > 0)
            lines.append(f"{s['session']} · fresh bid/ask {s['fresh']}/{s['samples']} samples · "
                         f"{s['first'] or 'none'} to {s['last'] or 'none'} · monitor errors {s['report_errors']}")
            if not s["fresh"] or not s.get("reports"):
                lines.append("Check missing quotes or intraday Telegram reports")
            if s.get("start"):
                lines.append(f"Monitoring started {s['start'][11:19]} IST")
            if s.get("unsent"):
                lines.append("Undelivered monitoring warnings")
    wrong = [e for e in scans if e.get("book","A") != account]
    if wrong:
        lines.append(f"🚨 {len(wrong)} wrong-account records excluded")
        scans = [e for e in scans if e.get("book","A") == account]
    if scans:
        lines.extend(stream_evidence(sorted(scans,key=lambda e:e["time"])))
    counts = Counter(e["slot"] for e in scans)
    lines.append("Window records (including failures) " + " · ".join(f"{slot.upper()} {counts[slot]}" for slot in SLOTS))
    if any(counts[s] < n for s,n in {"p1":10, "p4":14, "p2":1, "p3":1}.items()):
        lines.append("Missing evaluation windows. Expected P1/P2/P3/P4 counts 10/1/1/14.")
    for event in [e for e in scans if e.get("warning")][-5:]:
        lines.append(f"{event['time'][11:16]} {event['slot'].upper()} {event['reason']}")
    if not scans:
        lines.append("No scan archive. Strategy coverage unverified.")
    missing = {"morning","afternoon"} - sessions
    if missing:
        lines.append("Missing coverage: " + ", ".join(sorted(missing)))
    lines.append("Real orders disabled · both paper guards verified" if not missing and all(verified)
                 else "Paper guard coverage incomplete. Review runner logs.")
    if account == "E":
        lines.append(risk_card(DATA))
    lines += reconcile(events,account)
    rows,positions,alerts = journal(account)
    windows = set(expected(DAY))
    actual = [(e["slot"],e["time"][11:16]) for e in scans if e["time"][:10] == DAY]
    continuity = bool(transfers) and all(transfers)
    if not continuity:
        lines.append("⚠️ Handover incomplete, interrupted or unverified. Check position coverage.")
    clean = (continuity and all(verified) and not wrong and set(actual) == windows and len(actual) == len(windows)
             and not any(e.get("warning") or not e.get("reason") for e in scans) and not missing)
    fills = [e for e in events if e.get("status") == "FILLED"]
    if not fills:
        lines.insert(1,"Final E · No paper fills recorded · "+("all 26 decisions logged without warnings."
                     if clean else "coverage incomplete or flagged. Review missing and warning records."))
    for row in rows:
        lines.append(f"{row.get('symbol','?')} · {row.get('entry_date','')} {row.get('entry_time','')} "
                     f"₹{row['entry_p']} → {row.get('exit_time','')} ₹{row['exit_p']} · {row.get('exit_reason','')} "
                     f"· charges ₹{row.get('charges','?')} · net ₹{row['net_pnl']}")
    for pos in positions:
        lines.append(f"Open · {pos.get('symbol','?')} · entry ₹{pos.get('entry_p','?')} "
                     f"· stop ₹{pos.get('sl_p','?')} · target ₹{pos.get('tp_p','?')}")
    ids = [a["message_id"] for a in alerts if a.get("message_id")]
    if len(ids) != len(set(ids)):
        lines.append("Repeated Telegram message IDs in alert ledger")
    if not events:
        lines.append("No order events archived. No live fill test possible.")
    saved = [r.get("exit_order_id") for r in rows]
    saved += [r.get("order_id") for r in rows if r.get("entry_date")==DAY]
    saved += [p["entry_order"]["order_id"] for p in positions if p.get("entry_order",{}).get("filled_at","").startswith(DAY)]
    if Counter(saved) != Counter(e["order_id"] for e in events if e["status"] == "FILLED"):
        lines.append("Check archived fills against saved positions and journal")
    if account=="E" and (DATA/"nine_import.json").exists():
        try:
            state=json.loads((DATA/"growth.json").read_bytes())
            lines.extend(unified_coverage(state,DAY))
            lines.extend(entry_timing(events,state,f1_entries,DAY,previous_delays(state,positions,DAY)))
        except (OSError,ValueError,TypeError,AttributeError):
            lines.append("⚠️ Unreadable unified checkpoint. Additional strategies unverified.")
        try:
            lines.extend(backup_report(backup_shifts,DAY))
        except (KeyError,TypeError,ValueError,AttributeError):
            lines.append("⚠️ Upstox evidence unreadable. Recovery totals unverified.")
    if DAY >= DETAIL_DAY:
        details = report(DAY,scans)
        if account=="E":
            # Preserve every reason and time, grouping identical outcomes.
            grouped = {}
            for line in details[1:]:
                when,reason = line.split(" ",1)
                grouped.setdefault(reason,[]).append(when)
            lines += ["📋 "+details[0]] + [f"{', '.join(times)} {reason}" for reason,times in grouped.items()]
        else:
            lines.extend(details)
    return "\n".join(lines)


def report_delivered():
    previous = github("actions/workflows/paper_health.yml/runs?branch=main&created="+DAY)
    for r in previous["workflow_runs"]:
        if r.get("display_title") != "Paper closing audit" or r.get("conclusion") != "success":
            continue
        started = datetime.fromisoformat(r["run_started_at"].replace("Z","+00:00")).astimezone(IST)
        if str(started.date()) == DAY and started.hour >= 16:
            return True
    return False


def watch():
    closing = os.getenv("CLOSING_REPORT") == "true"
    verify = os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch" and not closing
    if verify:
        telegram()  # getChat only by default
        day_runs()
        final_report([],strict=True)
        if os.getenv("SEND_CONFIRMATION") == "true":
            telegram("NF-OP-ANT · GitHub monitoring test. Telegram, journal and Actions access verified. "
                     "Paper trading only. No trade signal or order.")
            print("Telegram accepted the monitoring confirmation")
        print("Telegram chat, Actions access and journal checks passed")
        return
    if (not closing and os.environ.get("GITHUB_EVENT_NAME") != "schedule") or str(now_ist().date()) != DAY:
        return
    if not is_trading_day(now_ist().date()):
        return
    slot = "50 10 * * 1-5" if closing else os.environ["CHECK_TIME"]
    if slot == "50 10 * * 1-5" and now_ist().hour < 16:
        print("Ignoring early closing trigger. The regular audit remains due.")
        return
    try:
        runs = day_runs()
        if slot == "50 10 * * 1-5":
            if os.getenv("GITHUB_RUN_ID") and report_delivered():
                print("Closing audit already delivered")
                return
            message = closing_message(final_report(runs))
        elif not "09:15" <= now_ist().strftime("%H:%M") < "15:30":
            return
        elif not any(r["status"] == "in_progress" for r in runs):
            message = (f"NF-OP-ANT · {now_ist():%H:%M} IST · No active scheduled or manual runner observed. "
                       "Check Actions for a delayed or failed job. Coverage unverified.")
        else:
            return
    except Exception:
        telegram("NF-OP-ANT · Cloud audit incomplete. Review the monitoring workflow on GitHub.")
        raise
    telegram(message)


if __name__ == "__main__":
    watch()
