"""Read-only afternoon preparation. No engines, polling, journals or orders."""
from datetime import datetime, time, timedelta
import json
from pathlib import Path
from time import monotonic

from src.data.history_gate import purpose
from src.data.stream_minutes import SPOT
from src.growth.feed import Feed
from src.nine import GrowthDepth
from src.utils.market_calendar import get_next_trading_day

MIN = timedelta(minutes=1)
BANK = "99926009"


def future_token(day):
    held = json.loads(Path("data/hybrid_position.json").read_bytes()).get("f1")
    state = json.loads(Path("data/futures_state.json").read_bytes())
    contract = (held or {}).get("contract") or {}
    token = str(contract.get("token") if held else state.get("active_token"))
    expiry = contract.get("expiry_date") if held else state.get("expiry_date")
    if not token.isdigit() or str(expiry or "")[:10] < str(day):
        raise ValueError("F1 contract not verified")
    return token


def executable(depth, positions, growth, held, now):
    """Aggregate required exit quantity when two slots hold one contract."""
    from collections import Counter
    required = Counter()
    for p in positions.values():
        if p and p.get("entry_order") and not p.get("closed_record"):
            required[str(p["contract"]["token"]),"bid"] += int(p["entry_order"]["filled_qty"])
    for p in growth.values():
        required[str(p["token"]),"bid"] += int(p["lot"])*int(p["lots"])
    if held:
        side = "ask" if held["direction"]=="SHORT" else "bid"
        required[str(held["contract"]["token"]),side] += int(held["lot_size"])*int(held["lots"])
    with depth.condition:
        books = depth.latest.copy()
    for (token,side),qty in required.items():
        q = books.get(token)
        if not q or q.source!="WS" or q.token!=token or qty<=0:
            return False
        try:
            q.validate(now)
        except ValueError:
            return False
        if sum(n for _,n in (q.asks if side=="ask" else q.bids)) < qty:
            return False
    return True


def window(now):
    # Never freeze a runner on a five-minute boundary, during P1 scans
    # or in the final minute before a decision.
    return now.minute % 15 in (2, 3, 7, 8) and now.second < 48


def guarded(trader, now):
    nine = getattr(trader, "nine", None)
    if not nine:
        return True
    fut = nine.futures
    cursor = nine.state["f1"].get("cursor")
    boundary = now.replace(minute=now.minute//5*5, second=0, microsecond=0)
    return bool(window(now) and cursor and datetime.fromisoformat(cursor) == boundary
                and not fut.job and not fut.lagging and not nine.transferring()
                and nine.thread.is_alive() and not nine.store.failed
                and not nine.engine.jobs and not nine.engine.offers)


class Standby:
    def __init__(self, trader):
        self.depth = trader.broker.depth
        self.live = trader.feed
        self.feed = Feed(trader.smart_api, GrowthDepth(self.depth))
        self.checked = self.generation = None
        self.retry = 0.
        self.issue = None

    @purpose("standby", 2)
    def prepare(self, now):
        minute = now.replace(second=0, microsecond=0)
        token = future_token(now.date())
        self.depth.watch_priority(token)
        generation = self.depth.growth_minutes.generation
        key = (minute, token, generation)
        if generation != self.generation:
            self.feed.prefix.clear()
            self.checked = None
            self.generation = generation
        if self.checked == key:
            return True
        if monotonic() < self.retry or not self.depth.connected.is_set():
            return False
        # Reserve the opening seconds of each boundary for the active owner.
        if now.second < 6 or now.second > 49:
            return False
        self.retry = monotonic()+8
        try:
            opening = minute.replace(hour=9, minute=15)
            prior = self.live.seed(now.date())
            if (prior.empty or prior.timestamp.iloc[-1].time() != time(15,29)
                    or get_next_trading_day(prior.timestamp.iloc[-1].date()) != now.date()):
                raise ValueError("prior session")
            end = minute-MIN
            for index, days in ((SPOT,25),(BANK,8)):
                start = opening-timedelta(days=days)
                self.feed.deadline = monotonic()+8
                rows = self.feed.candles(index,start,end,"NSE")
                if any(opening+i*MIN not in rows for i in range((minute-opening)//MIN)):
                    raise ValueError("index gap")
            # Verify the last completed futures interval independently of LTP.
            bars = self.feed.download(token,minute-5*MIN,end,"NFO",monotonic()+5)
            if any(minute-i*MIN not in bars for i in range(1,6)):
                raise ValueError("F1 gap")
            if generation != self.depth.growth_minutes.generation:
                return False
            self.checked = key
            self.issue = None
            return True
        except Exception as exc:
            reason = str(exc) if str(exc) in ("prior session","index gap","F1 gap",
                "incomplete spot interval","incomplete prior history","incomplete prior session") else type(exc).__name__
            if self.issue != reason:
                self.issue = reason
                print("[STANDBY] History check deferred", self.issue)
            return False
        finally:
            self.feed.deadline = None

    def verified(self, now):
        minute = now.replace(second=0,microsecond=0)
        if not self.checked or self.checked != (minute, future_token(now.date()),
                                                self.depth.growth_minutes.generation):
            return None
        opening = minute.replace(hour=9, minute=15)
        prefix = self.feed.prefix[(SPOT,opening-timedelta(days=25))]
        return {t:(*r,None,0) for t,r in prefix.items() if opening<=t<minute}
