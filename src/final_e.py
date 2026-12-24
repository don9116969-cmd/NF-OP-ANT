"""Final E. Single writer, IST sessions, INR net liquidation values."""
import csv
import json
import math
import os
from datetime import date, datetime
from pathlib import Path

from config import option_charges
from src.paper_execution import sweep, position_lots
from src.utils.market_calendar import get_next_trading_day

STATE = Path("data/final_e.json")
SLOTS = ("p1", "p2", "p3", "p4")


def initial():
    return dict(version=1, day="", last=0., month_base=0., week_base=0.,
                week_low=0., armed="", trigger="", restart="", seen=[], realized=0.,
                daily=0., updated="")


def liquidation_bid(pos, depth, now, quantity):
    token = str(pos["contract"]["token"])
    with depth.condition:
        quote = depth.latest.get(token)
    if not depth.connected.is_set() or not quote or quote.source != "WS" or quote.token != token:
        raise ValueError("Missing live book")
    quote.validate(now)
    return sweep(quote.bids, quantity)[0]


def bid_value(pos, depth, now, *, bid=None):
    lots = position_lots(pos)
    qty = int(pos["lot_size"]) * lots
    if bid is None:
        bid = liquidation_bid(pos, depth, now, qty)
    # Price the full exit, then normalize the protection mark to one lot.
    sell = bid * qty / lots
    buy = float(pos["cost"]) / lots
    return sell - buy - option_charges(buy, sell, str(now.date()))


class FinalE:
    def __init__(self, path=STATE):
        self.path = Path(path)
        self.state = json.loads(self.path.read_text(encoding="utf8"))
        s = self.state
        if set(s) != set(initial()) or s["version"] != 1:
            raise ValueError("Unknown Final E checkpoint")
        for key in ("last", "month_base", "week_base", "week_low", "realized", "daily"):
            if not math.isfinite(s[key]):
                raise ValueError("Invalid risk checkpoint")
        for key in ("day", "trigger", "restart"):
            if s[key]:
                date.fromisoformat(s[key])
        if s["armed"]:
            datetime.fromisoformat(s["armed"])
        if not isinstance(s["seen"], list) or bool(s["trigger"]) != bool(s["restart"]):
            raise ValueError("Inconsistent Final E checkpoint")
        self.booked_pnl = None
        self.error = "Risk mark pending"

    def checkpoint(self):
        s = self.state
        return (s["armed"], s["trigger"], s["week_low"] <= -900, s["week_low"] <= -6500)

    def roll(self, day):
        s = self.state
        prev = date.fromisoformat(s["day"]) if s["day"] else None
        if prev and day < prev:
            raise ValueError("Risk clock moved backwards")
        if prev == day:
            return
        if not prev or prev.replace(day=1) != day.replace(day=1):
            s.update(month_base=s["last"], armed="", trigger="", restart="")
        if not prev or prev.isocalendar()[:2] != day.isocalendar()[:2]:
            s.update(week_base=s["last"], week_low=0.)
        s.update(day=str(day), daily=0., seen=[])

    def observe(self, now, realized, floating, exits):
        """Apply a loss only if protection was armed in an earlier minute."""
        s = self.state
        self.roll(now.date())
        if not math.isfinite(realized + floating):
            raise ValueError("Invalid portfolio mark")
        for oid, at, net in sorted(exits, key=lambda x: x[1]):
            if oid in s["seen"]:
                continue
            if not oid or not math.isfinite(net) or at.date() != now.date():
                raise ValueError("Invalid journal exit")
            if net < 0 and s["armed"] and s["armed"] < at.isoformat(timespec="minutes") and not s["trigger"]:
                restart = at.date()
                for _ in range(12):
                    restart = get_next_trading_day(restart)
                s.update(trigger=str(at.date()), restart=str(restart))
            s["seen"].append(oid)
            s["daily"] = round(s["daily"] + net, 2)
        s.update(realized=realized, last=round(realized + floating, 2), updated=now.isoformat())
        s["week_low"] = min(s["week_low"], round(s["last"] - s["week_base"], 2))
        if not s["armed"] and round(s["last"] - s["month_base"], 2) >= 9000:
            s["armed"] = now.isoformat(timespec="minutes")
        self.save()
        self.error = ""

    def save(self):
        s = self.state
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(s, indent=2, allow_nan=False) + "\n", encoding="utf8")
        os.replace(tmp, self.path)

    def refresh(self, trader, now):
        self.error = "Final E risk mark unavailable"
        try:
            exits = []
            ids = set()
            self.booked_pnl = None
            booked = realized = 0.
            boundary = now.isoformat(timespec="minutes")
            with open(trader.journal_path, encoding="utf-8-sig", newline="") as f:
                reader = csv.DictReader(f)
                if not {"strategy", "net_pnl", "date", "record_type"} <= set(reader.fieldnames or []):
                    raise ValueError("Journal schema")
                for row in reader:
                    if row["record_type"] != "forward_paper" or not row["strategy"].startswith("Portfolio P"):
                        continue
                    oid, val = row["exit_order_id"], float(row["net_pnl"])
                    if not oid or oid in ids or row["date"] > str(now.date()):
                        raise ValueError("Invalid exit")
                    ids.add(oid)
                    # Just-closed positions do not increase this minute's size.
                    if row["date"] < str(now.date()) or (row["date"]+"T"+row["exit_time"][:5]) < boundary:
                        booked += val
                    # A blank count is a pre-compounding single-lot exit.
                    val /= position_lots(row) if row.get("lots") else 1
                    realized += val
                    if row["date"] == str(now.date()):
                        exits.append((oid, datetime.fromisoformat(row["date"]+"T"+row["exit_time"]), val))
            if self.state["day"] == str(now.date()) and not set(self.state["seen"]) <= ids:
                raise ValueError("Missing journal exit")
            floating = 0.
            grouped = {}
            for slot in SLOTS:
                pos = trader.active_positions.get(slot)
                if not pos:
                    continue
                if pos.get("closed_record") or pos.get("pending_exit"):
                    raise ValueError("Unsettled exit")
                grouped.setdefault(str(pos["contract"]["token"]), []).append(pos)
            for legs in grouped.values():
                # One executable depth ladder per contract. Allocate the sweep
                # VWAP to both slots before normalizing each to one lot.
                quantity = sum(int(p["lot_size"]) * position_lots(p) for p in legs)
                price = liquidation_bid(legs[0], trader.broker.depth, now, quantity)
                floating += sum(bid_value(p, trader.broker.depth, now, bid=price) for p in legs)
            self.observe(now, round(realized, 2), floating, exits)
            self.booked_pnl = round(booked, 2)
        except Exception as exc:
            safe = {"Missing live book","stale or future quote","empty or crossed book",
                    "Unsettled exit","insufficient displayed quantity","invalid depth","duplicate price levels","Missing journal exit"}
            self.error += " · " + (str(exc) if str(exc) in safe else type(exc).__name__)
        return self.reason()

    def reason(self):
        s = self.state
        if self.error:
            return self.error
        if s["restart"] > s["day"]:
            return "Monthly protection until " + min(s["restart"], next_month(s["day"]))
        if s["week_low"] <= -6500:
            return "Weekly loss limit reached"
        if s["daily"] >= 3500:
            return "Daily profit protection"
        if s["week_low"] <= -900 and s["last"] >= s["week_base"]:
            return "Weekly recovery protection"
        return ""


def next_month(day):
    d = date.fromisoformat(day)
    return str(date(d.year + (d.month == 12), d.month % 12 + 1, 1))
