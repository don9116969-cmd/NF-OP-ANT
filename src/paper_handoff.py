"""Two data readers, one journal owner. Only for the paper Actions workflow."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, time, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time as clock

import requests

from src.data.live_feed import LiveFeed, CHECKPOINT
from src.data.paper_depth import ist_now
from src.paper_execution import paper_only
from src.utils.git_sync import LIVE_STATE_FILES

MARKER = Path("data/paper_shift.json")
WINDOW = time(13, 2)


def git(*args):
    return subprocess.run(["git", *args], capture_output=True, text=True,
                          check=True, timeout=15).stdout.strip()


def refresh():
    git("fetch", "--quiet", "--no-tags", "origin", "main")
    # Never override unsaved state or automatically merge a competing owner.
    git("merge", "--ff-only", "FETCH_HEAD")
    if git("rev-parse", "HEAD") != git("rev-parse", "FETCH_HEAD"):
        raise RuntimeError("Unpublished paper state. Cannot change owners")
    return json.loads(MARKER.read_text(encoding="utf8")) if MARKER.exists() else {}


def publish(record, checkpoint=False):
    """Non-forced fast-forward. Never rebase or retry a contested transfer."""
    paper_only()
    paths = [str(MARKER)]
    if checkpoint and record.get("minutes_sha256"):
        paths.append(str(CHECKPOINT))
    if checkpoint:
        paths += [p for p in LIVE_STATE_FILES + ["data/nifty_1min_real.csv"] if Path(p).exists()]
    MARKER.write_text(json.dumps(record, indent=2)+"\n", encoding="utf8")
    git("add", "--", *paths)
    git("commit", "-m", "Paper session ownership [skip ci]", "--", *paths)
    git("push", "origin", "HEAD:refs/heads/main")


def instruments(positions):
    return {str(p["contract"]["token"]) for k,p in positions.items()
            if k in ("p1","p2","p3","p4") and p and p.get("entry_order")}


def account_tokens(trader):
    tokens = instruments(trader.active_positions)
    if getattr(trader,"nine",None):
        from src.nine import f1_tokens
        tokens.update(str(p["token"]) for _,_,p in trader.nine.engine.open())
        tokens.update(f1_tokens(trader.nine.futures.trader.active_positions.get("f1")))
    if getattr(trader,"shadow",None):
        tokens.update(instruments(trader.shadow.active_positions))
    return tokens


def order_ids(engine):
    return sorted(p["entry_order"]["order_id"] for p in engine.active_positions.values()
                  if p and p.get("entry_order"))


def fingerprint(tokens):
    return hashlib.sha256(",".join(sorted(tokens)).encode()).hexdigest()[:24]


def fresh(depth, tokens, now):
    if not depth.connected.is_set():
        return False
    with depth.condition:
        latest = depth.latest.copy()
    valid = set()
    for token,q in latest.items():
        try:
            q.validate(now)
        except ValueError:
            continue
        if q.source == "WS" and q.token == token:
            valid.add(token)
    return bool(valid) and tokens <= valid


def matched(status, owner, tokens, now):
    if status.get("state") != "success" or status.get("context") != "paper/ready/"+owner:
        return None
    parts = status.get("description","").split()
    if (len(parts) != 3 or parts[0].count("-") != 1 or parts[0] == owner
            or not all(x.isdigit() for x in parts[0].split("-"))):
        return None
    try:
        age = (now-datetime.fromisoformat(parts[1])).total_seconds()
    except (ValueError, TypeError):
        return None
    if 0 <= age <= 20 and parts[2] == fingerprint(tokens):
        return parts[0]


class Shift:
    def __init__(self, slot):
        paper_only()
        self.slot = slot
        self.day = str(ist_now().date())
        self.identity = os.environ["GITHUB_RUN_ID"]+"-"+os.environ["GITHUB_RUN_ATTEMPT"]
        self.base = "https://api.github.com/repos/"+os.environ["GITHUB_REPOSITORY"]
        self.headers = {"Authorization":"Bearer "+os.environ["GITHUB_TOKEN"],
                        "Cache-Control":"no-cache"}
        self.warned = False
        self.transferred = False

    def api(self, path, body=None):
        r = requests.request("GET" if body is None else "POST", self.base+"/"+path,
                             headers=self.headers, json=body, timeout=4)
        r.raise_for_status()
        return r.json()

    def record(self, who, slot):
        return dict(day=self.day, owner=who, slot=slot)

    def admit(self):
        state = refresh()
        if state.get("day") == self.day:
            if state["slot"] == "afternoon" and self.slot == "morning":
                return "skip"
            if self.alive(state):
                return "standby" if state["slot"] != self.slot else "skip"
            # The finished owner may have published its final snapshot during the API call.
            latest = refresh()
            if latest != state:
                return self.admit()
        publish(self.record(self.identity,self.slot))
        if state.get("day")==self.day and ist_now().time()>=time(9,15):
            return "recovery"
        return "primary"

    def alive(self, state):
        run, attempt = state["owner"].split("-")
        if not run.isdigit() or not attempt.isdigit():
            raise ValueError("Invalid paper owner")
        result = self.api(f"actions/runs/{run}/attempts/{attempt}")
        if result["path"] != ".github/workflows/trading_bot.yml" or result["head_branch"] != "main":
            raise RuntimeError("Unexpected paper workflow identity")
        return result["status"] != "completed"

    def standby(self, trader):
        """Prepare before 13:02. No orders, Telegram polling or journal writes here."""
        trader.standby_only = True
        last_ready = last_check = 0.
        failures = 0
        depth = standby = None
        while ist_now().time() < time(15,16) and str(ist_now().date()) == self.day:
            try:
                state = refresh()
            except subprocess.SubprocessError as exc:
                failures += 1
                cmd = getattr(exc, "cmd", [])
                step = cmd[1] if len(cmd) > 1 and cmd[1] in ("merge","fetch","rev-parse") else "sync"
                print(f"[HANDOFF] {step} failed, attempt {failures}/4")
                if failures >= 4:
                    raise RuntimeError("Standby cannot synchronize. Releasing lane for clean backup.") from exc
                clock.sleep(2)
                continue
            failures = 0
            now = ist_now()
            if state.get("day") != self.day:
                raise RuntimeError("Session changed during standby")
            if state["owner"] == self.identity:
                if state.get("slot") != "afternoon" or not state.get("previous"):
                    raise RuntimeError("Invalid transfer receipt")
                trader.standby_only = False
                print("[HANDOFF] Afternoon received the checkpoint")
                return state
            if clock.monotonic()-last_check > 25 or not last_check:
                last_check = clock.monotonic()
                if not self.alive(state):
                    if state != refresh():
                        continue
                    publish(self.record(self.identity,self.slot))
                    trader.standby_only = False
                    return {"recovery": True}
            if state["slot"] != "morning":
                raise RuntimeError("Another afternoon owner")
            if now.time() < time(12,30):
                clock.sleep(25)
                continue
            if depth is None:
                if not trader.connect_angel_one() or not trader.broker:
                    raise RuntimeError("Standby login failed")
                depth = trader.broker.depth
                trader._warm_depth(now.date())
                if os.getenv("NFOP_NINE")=="1" and isinstance(trader.feed,LiveFeed):
                    from src.standby import Standby
                    standby = trader.standby = Standby(trader)
            positions = json.loads(Path("data/active_positions.json").read_text(encoding="utf8"))
            tokens = instruments(positions)
            if getattr(trader,"shadow",None):
                tokens.update(instruments(json.loads(Path(trader.shadow.position_path).read_text(encoding="utf8"))))
            if os.getenv("NFOP_NINE")=="1":
                from src.nine import tokens as growth_tokens
                tokens.update(growth_tokens())
            depth.watch_transfer(tokens)
            now = ist_now()
            if isinstance(getattr(trader,"feed",None),LiveFeed):
                price = trader.feed.index_price()
                if price:
                    # Grid discovery must never interrupt held-token readiness checks.
                    from src.data.real_option_feed import DiscoveryPending
                    try:
                        trader.feed.warm(now.date(),price,now,depth)
                    except (DiscoveryPending, ValueError, ConnectionError, TimeoutError):
                        pass
            if standby:
                try:
                    ready = standby.prepare(now)
                except (OSError, ValueError, KeyError) as exc:
                    print("[STANDBY] Waiting for contract state",type(exc).__name__)
                    ready = False
                current = ist_now()
                if not ready or current.replace(second=0,microsecond=0)!=now.replace(second=0,microsecond=0):
                    clock.sleep(2 if current.time()>=WINDOW else 6)
                    continue
                now = current
                from src.standby import executable
                if not executable(depth,positions,
                        json.loads(Path("data/growth.json").read_bytes())["growth"]["positions"],
                        json.loads(Path("data/hybrid_position.json").read_bytes()).get("f1"),now):
                    clock.sleep(2)
                    continue
            if (now.time() >= time(13,1,45) and clock.monotonic()-last_ready >= 8
                    and fresh(depth,tokens,now)
                    and (not isinstance(getattr(trader,"feed",None),LiveFeed)
                         or depth.minutes.signal("99926000",now.replace(second=0,microsecond=0)-timedelta(minutes=1)))):
                body = dict(state="success", context="paper/ready/"+state["owner"],
                            description=f"{self.identity} {now.isoformat()} {fingerprint(tokens)}")
                try:
                    self.api("statuses/"+git("rev-parse","HEAD"),body)
                except requests.RequestException:
                    print("[HANDOFF] Cannot publish readiness. Retrying.")
                    clock.sleep(3)
                    continue
                last_ready = clock.monotonic()
                print("[HANDOFF] Standby has fresh depth for",len(tokens),"open contracts")
            clock.sleep(1 if now.time() >= time(13,1,45) else 6)
        raise RuntimeError("No afternoon transfer before close")

    def candidate(self, head, tokens):
        statuses = self.api("commits/"+head+"/statuses?per_page=10")
        latest = next((s for s in statuses if s["context"] == "paper/ready/"+self.identity), {})
        target = matched(latest,self.identity,tokens,ist_now())
        if target and self.alive({"owner":target}):
            return latest

    def release(self, trader, now):
        from src.standby import guarded
        if now.time()<WINDOW or not guarded(trader,now):
            return False
        # Stay outside P1 decision minutes and leave at least four minutes to the next.
        if not 2 <= now.minute % 15 <= 10:
            return False
        try:
            head = git("rev-parse","HEAD")
            tokens = account_tokens(trader)
            with ThreadPoolExecutor(max_workers=1) as pool:
                check = pool.submit(self.candidate,head,tokens)
                while not check.done():
                    trader._paper_wait(.1)
                status = check.result()
            if status:
                # The owner still services exits during a slow remote fetch.
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pending = pool.submit(refresh)
                    while not pending.done():
                        trader._paper_wait(.1)
                    state = pending.result()
                since = ist_now()
                if state.get("owner") != self.identity:
                    raise RuntimeError("Lost paper ownership")
                target = matched(status,self.identity,account_tokens(trader),ist_now())
                if (target and head == git("rev-parse","HEAD") and 2 <= ist_now().minute % 15 <= 10
                        and guarded(trader,ist_now())
                        and (not trader.nine or status["description"].split()[1][:16]==ist_now().isoformat()[:16])):
                    return self.transfer(trader,target,since)
        except (requests.RequestException, subprocess.SubprocessError) as exc:
            if self.transferred:
                raise
            print("[HANDOFF] Readiness check unavailable", type(exc).__name__)
        if not self.warned and trader.health_monitor and (not trader.nine or ist_now().time()>=time(13,3)):
            trader.health_monitor.warn("Afternoon reader unconfirmed. Morning remains responsible and will retry.")
            self.warned = True
        return False

    def transfer(self, trader, target, since):
        # From this point an ambiguous push must fail closed, never resume two writers.
        if getattr(trader,"nine",None):
            trader.nine.close()
            counts = dict(growth=sum(1 for _ in trader.nine.engine.open()),
                          f1=int(bool(trader.nine.futures.trader.active_positions.get("f1"))))
        self.transferred = True
        if hasattr(trader,"tg_stop"):
            trader.tg_stop.set()
        if getattr(trader,"book",None) == "E":
            trader.latch_transfer_exits()
        trader.save_active_positions()
        state = self.record(target,"afternoon")
        state.update(previous=self.identity, since=since.isoformat(),
                     last_poll=trader.last_poll.isoformat() if trader.last_poll else None,
                     last_scan={s:v.isoformat() for s,v in trader.last_scan.items()},
                     orders=sorted(p["entry_order"]["order_id"] for p in trader.active_positions.values()
                                   if p and p.get("entry_order")))
        if getattr(trader,"book",None) == "E":
            state["risk_sha256"] = hashlib.sha256(Path("data/final_e.json").read_bytes()).hexdigest()
        if getattr(trader,"shadow",None):
            other = trader.shadow
            other.save_active_positions()
            state.update(shadow_orders=order_ids(other),
                         shadow_last_scan={s:v.isoformat() for s,v in other.last_scan.items()})
        if isinstance(getattr(trader,"feed",None),LiveFeed):
            state["minutes_sha256"] = trader.feed.export(since.date())
        if getattr(trader,"nine",None):
            from src.nine import FILES
            state["other_positions"]=counts
            state["nine_hashes"]={f:hashlib.sha256(Path(f).read_bytes()).hexdigest() for f in FILES}
        publish(state, checkpoint=True)
        print("[HANDOFF] Published positions and journal to",target)
        return True


def resume(trader, state):
    if state.get("previous") and os.getenv("NFOP_NINE")=="1":
        from src.nine import FILES
        if state.get("nine_hashes")!={f:hashlib.sha256(Path(f).read_bytes()).hexdigest() for f in FILES}:
            raise RuntimeError("Unified handoff mismatch")
    other = getattr(trader,"shadow",None)
    if state.get("previous") and not state.get("recovery"):
        if getattr(trader,"book",None) == "E":
            if isinstance(getattr(trader,"feed",None),LiveFeed):
                try:
                    reader = getattr(trader,"standby",None)
                    verified = reader.verified(ist_now()) if reader else None
                    trader.feed.restore(ist_now().date(),state["minutes_sha256"],verified=verified)
                except (ValueError,KeyError,OSError,TypeError,EOFError) as exc:
                    # Keep managing positions. Incomplete history must block entries.
                    trader.feed.history_error = type(exc).__name__
                    print("[HANDOFF] Invalid market history", type(exc).__name__, "rebuild scheduled" if getattr(trader.feed,"pending_history",None) else "checkpoint rejected")
            digest = hashlib.sha256(Path("data/final_e.json").read_bytes()).hexdigest()
            if digest != state.get("risk_sha256"):
                raise RuntimeError("Final E handoff risk checkpoint mismatch")
        if (bool(other) != ("shadow_orders" in state) or order_ids(trader) != state["orders"]
                or (other and order_ids(other) != state["shadow_orders"])):
            raise RuntimeError("Handoff order IDs do not match")
        if other:
            b_state = dict(state,orders=state["shadow_orders"],last_scan=state["shadow_last_scan"])
            return "🔄 🅰️ " + _resume(trader,state) + "\n🅱️ " + _resume(other,b_state)
    return _resume(trader,state)


def _resume(trader, state):
    """Recheck every recorded bid, including a short-lived stop crossing during Git sync."""
    paper_only()
    if state.get("recovery"):
        return "Previous runner ended unexpectedly. Review monitoring coverage."
    if not state.get("previous"):
        return None
    since = datetime.fromisoformat(state["since"])
    trader.last_scan = {k:datetime.fromisoformat(v) for k,v in state["last_scan"].items()}
    if state.get("last_poll"):
        trader.last_poll = datetime.fromisoformat(state["last_poll"])
    held = {k:p for k,p in trader.active_positions.items() if p and p.get("entry_order")}
    if sorted(p["entry_order"]["order_id"] for p in held.values()) != state["orders"]:
        raise RuntimeError("Handoff order IDs do not match")
    depth = trader.broker.depth
    gaps = set()
    for slot,p in held.items():
        token = str(p["contract"]["token"])
        ticks = depth.transfer_ticks(token)
        before = [stamp for stamp,_ in ticks if stamp <= since]
        last = before[-1] if before else since
        if not before:
            gaps.add(slot)
        for stamp,bid in ticks:
            if stamp < since:
                continue
            if (stamp-last).total_seconds() > 2:
                gaps.add(slot)
            last = stamp
            if not p.get("pending_exit") and not p.get("closed_record"):
                trader.note_bid(p, stamp, bid)
        if (ist_now()-last).total_seconds() > 2:
            gaps.add(slot)
        trader.buffered_from[slot] = last
    # Persist all crossings before the first sell can block on a fresh book
    # or Telegram. Shared strikes still need separate post-submission fills.
    if any(p.get("pending_exit") for p in held.values()):
        trader.save_active_positions()
    for slot,p in held.items():
        trader._check_depth_exit(slot,p,ist_now())
    history_problem = getattr(getattr(trader,"feed",None),"history_error",None)
    trader.handoff_quotes_verified = not gaps
    trader.handoff_verified = not gaps and not history_problem
    detail = "quote gaps in "+",".join(sorted(gaps)) if gaps else "no detected quote gaps"
    if history_problem:
        detail += " · market history unverified, P1–P4 entries blocked"
    if "other_positions" in state:
        counts=state["other_positions"]
        return (f"Transfer · P1–4 {len(held)} · Growth {counts['growth']} · F1 {counts['f1']} "
                f"· {ist_now():%H:%M:%S} IST · P1–4 {detail}")
    return f"Afternoon took over {len(held)} open positions at {ist_now():%H:%M:%S} IST · {detail}."


def scanner_ack(statuses, state, now):
    """A receipt is insufficient. Require the successor's post-transfer poll."""
    context = "paper/scanner/"+state["owner"]
    latest = next((s for s in statuses if s.get("context")==context),None)
    if not latest:
        return False
    try:
        stamp,counts,health = latest["description"].split(" ",2)
        poll=datetime.fromisoformat(stamp)
        since=datetime.fromisoformat(state["since"]).replace(second=0,microsecond=0)
        # Only the prior owner's expired scans may coexist with transfer confirmation.
        # The daily failure status and audit remain visible to the watchdog.
        confirmed = ((latest.get("state")=="success" and health=="ok") or
                     (latest.get("state")=="failure" and health=="inherited growth scans"))
        return (confirmed and "~Growth_" in counts and "_F1_" in counts
                and since<=poll<=now and (now-poll).total_seconds()<120)
    except (ValueError,KeyError,TypeError):
        return False


def confirm_transfer():
    """Read only. Never reclaim the journal after a slow or ambiguous transfer."""
    shift=Shift("morning")
    state=json.loads(MARKER.read_bytes())
    if state.get("previous")!=shift.identity or state.get("slot")!="afternoon":
        raise RuntimeError("Unrecognized transfer")
    run,attempt=state["owner"].split("-")
    for i in range(18):
        try:
            target=shift.api(f"actions/runs/{run}/attempts/{attempt}")
            if target["status"]=="completed":
                break
            rows=shift.api("commits/"+target["head_sha"]+"/statuses?per_page=100")
            if scanner_ack(rows,state,ist_now()):
                print("[HANDOFF] Confirmed successor scanner, F1, growth and Telegram heartbeat")
                return
        except requests.RequestException as exc:
            print("[HANDOFF] Heartbeat read deferred",type(exc).__name__)
        clock.sleep(7)
    raise RuntimeError("Successor health unconfirmed. Inspect the afternoon session.")
