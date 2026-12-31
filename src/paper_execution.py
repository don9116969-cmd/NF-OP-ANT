"""Whole-lot paper orders. Only a market data reader is injected here."""
from datetime import datetime, timedelta, time
import json
import math
import os
from pathlib import Path
import time as clock
from uuid import uuid4

from config import config, option_charges
from src.data.paper_depth import ist_now
from src.utils.market_calendar import get_next_trading_day


def paper_only():
    if (config.TRADING_MODE != "PAPER" or config.ALLOW_REAL_ORDERS
            or os.getenv("TRADING_MODE", "PAPER").upper() != "PAPER"
            or os.getenv("ALLOW_REAL_ORDERS", "0").lower() not in ("0", "false", "no", "")):
        raise RuntimeError("Real orders are disabled. This runtime supports PAPER only.")


def paused():
    return Path("data/STOP_PAPER").exists() or os.getenv("STOP_PAPER","").strip().lower() in ("1","true","yes","on")


FINAL_E_MAX_LOTS = 10
FINAL_E_STEP = 75000


def final_e_lots(equity):
    if not math.isfinite(equity):
        raise ValueError("Invalid Final E sizing equity")
    return max(1, min(FINAL_E_MAX_LOTS, math.floor(round(equity, 2) / FINAL_E_STEP)))


def position_lots(pos):
    n = float(pos.get("lots", 1))
    if not n.is_integer() or not 1 <= n <= FINAL_E_MAX_LOTS:
        raise ValueError("Invalid option lot count")
    return int(n)


def validate_open_fill(pos):
    """Reconcile saved units before relying on a restored reservation or exit."""
    order = pos["entry_order"]
    lot = int(pos["lot_size"])
    lots = position_lots(pos)
    qty = lot * lots
    price = float(order["price"])
    if (lot <= 0 or int(pos["contract"]["lotsize"]) != lot
            or order.get("lots", 1) != lots or order.get("lot_size", lot) != lot
            or order["filled_qty"] != qty or order.get("quantity", qty) != qty
            or order.get("side") != "BUY" or order.get("status") != "FILLED"
            or order.get("symbol") != pos["symbol"] or str(pos["contract"]["token"]) != order.get("token")
            or not math.isfinite(price) or price <= 0 or price != float(pos["entry_p"])
            or abs(round(price * qty, 2) - float(pos["cost"])) > .001
            or not math.isfinite(float(pos["cost"]))):
        raise ValueError("Invalid paper entry fill")
    expected = round(pos["cost"] + option_fees(pos["cost"], 0, order["filled_at"][:10], lots), 2)
    if not math.isclose(float(pos["reserve"]),expected,abs_tol=.001):
        raise ValueError("Invalid paper reservation")


def option_fees(buy, sell, day, lots):
    """Match the replay's conservative per-lot charge model."""
    return round(lots * option_charges(buy/lots, sell/lots, day), 2)


def opening_wait(now, reason, quote, price, stop, target):
    """Only defer routine time exits. Never block protective or target fills."""
    if reason not in ("Time/Expiry Exit", "time", "expiry"):
        return False
    if not time(9,15) <= now.time() < time(9,15,5):
        return False
    if price <= stop or (target and quote.bids[0][0] >= target):
        return False
    return price < .97 * quote.asks[0][0]


def sweep(levels, quantity):
    """A single exchange lot cannot be split into smaller orders."""
    remaining = quantity
    value = 0.
    fills = []
    for price, size in levels:
        used = min(size, remaining)
        fills.append((price, used))
        value += price * used
        remaining -= used
        if not remaining:
            return value / quantity, fills
    raise ValueError("insufficient displayed quantity")


def audit(order):
    from src.paper_books import filename
    path = Path("data") / filename("paper_orders.jsonl", order.get("book","A"))
    path.parent.mkdir(exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(order, allow_nan=False) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


class PaperBroker:
    def __init__(self, depth, now=ist_now, sleep=clock.sleep):
        paper_only()
        self.depth = depth
        self.now = now
        self.sleep = sleep
        self.used = {}
        self.last_rejection = None

    def execute(self, pos, side, reference, *, free_cash=None):
        paper_only()
        contract = pos.get("contract") or {}
        token = str(contract.get("token", ""))
        start = self.now()
        slot = pos["slot_key"]
        buying = side == "BUY"
        order = dict(book=pos.get("book","A"), order_id=uuid4().hex, slot=slot, side=side, symbol=pos["symbol"],
                     token=token, submitted=start.isoformat(), status="SUBMITTED",
                     reference=reference, filled_qty=0, paper=True)
        if not isinstance(reference, (int, float)) or not math.isfinite(reference):
            reference = order["reference"] = None
        if not buying:
            pending = pos.get("pending_exit") or {}
            order.update(triggered_at=pending.get("triggered_at"), trigger_reason=pending.get("reason"))
            if pending.get("candle"):
                order["trigger_candle"]=pending["candle"]
        audit(order)
        try:
            if side not in ("BUY", "SELL") or not token.isdigit() or contract.get("exch_seg","NFO") != "NFO":
                raise ValueError("invalid instrument")
            if (buying and reference is None) or (reference is not None and reference <= 0):
                raise ValueError("invalid reference")
            lots = position_lots(pos)
            if buying and lots > 1 and (order["book"] != "E" or os.getenv("NFOP_NINE") != "1"
                    or lots != final_e_lots(pos.get("sizing_equity", 0))):
                raise ValueError("Invalid compounding request")
            lot = int(contract["lotsize"] if buying else pos["lot_size"])
            qty = lot * lots
            if not buying and (pos.get("entry_order") or {}).get("filled_qty", qty) != qty:
                raise ValueError("Position quantity disagrees with entry fill")
            order.update(lots=lots, lot_size=lot)
            if qty <= 0 or contract.get("symbol") != pos["symbol"] or pos["expiry_date"] < str(start.date()):
                raise ValueError("invalid lot, symbol or expiry")
            order["quantity"] = qty
            if buying and paused():
                raise ValueError("entry kill switch")
            if buying:
                decision = datetime.fromisoformat(str(pos["entry_time"]))
                lag = (start-decision).total_seconds()
                order["signal_to_submit_ms"] = round(lag*1000)
                if not 0 <= lag < config.PAPER_MAX_ENTRY_SECONDS:
                    raise ValueError("entry deadline exceeded before submission")
            arrival = start + timedelta(milliseconds=config.PAPER_LATENCY_MS)
            # Audit and validation already consume part of the simulated
            # transit interval. The post-arrival quote check remains mandatory.
            remaining = (arrival-self.now()).total_seconds()
            if remaining>0:
                self.sleep(remaining)
            quote = self.depth.snapshot(token, arrival)
            now = self.now()
            if not quote or quote.token != token or quote.timestamp < arrival:
                raise ValueError("missing post-submission depth")
            quote.validate(now)
            if not time(9,15) <= now.time() < time(15,30) or (buying and now.time() >= time(15,15)):
                raise ValueError("outside execution window")
            if (now-start).total_seconds() > config.PAPER_TIMEOUT_SECONDS:
                raise ValueError("order timeout")
            if self.used.get((token,side), datetime.min) >= quote.timestamp:
                raise ValueError("depth already consumed")
            order.update(exchange_time=quote.timestamp.isoformat(), source=quote.source,
                         quote_age_ms=round((now-quote.timestamp).total_seconds()*1000),
                         bid=quote.bids[0][0], ask=quote.asks[0][0])
            price, levels = sweep(quote.asks if buying else quote.bids, qty)
            if buying:
                decision = datetime.fromisoformat(str(pos["entry_time"]))
                lag = (now-decision).total_seconds()
                order["signal_to_fill_ms"] = round(lag*1000)
                order["signal_to_submit_ms"] = round((start-decision).total_seconds()*1000)
                if not 0 <= lag <= config.PAPER_MAX_ENTRY_SECONDS:
                    raise ValueError("entry deadline exceeded at fill")
                if paused():
                    raise ValueError("entry kill switch")
                cost = price*qty
                reserve = round(cost+option_fees(cost,0,str(now.date()),lots),2)
                if price < config.DYNAMIC_MIN_PREMIUM or (reserve if order["book"] in ("B","E") else cost) > lots * getattr(config, slot.upper()+"_MAX_BUDGET"):
                    raise ValueError("premium outside budget")
                if free_cash is None or not math.isfinite(free_cash) or reserve > free_cash:
                    raise ValueError("insufficient cash")
            elif opening_wait(now, order.get("trigger_reason"), quote, price,
                              pos.get("sl_p",0), pos.get("tp_p")) and not pos.get("trail_armed"):
                raise ValueError("wide scheduled opening spread")
            elif order.get("triggered_at"):
                trigger = datetime.fromisoformat(order["triggered_at"])
                order["signal_to_submit_ms"] = round((start-trigger).total_seconds()*1000)
                order["signal_to_fill_ms"] = round((now-trigger).total_seconds()*1000)
            self.used[token,side] = quote.timestamp
            order.update(status="FILLED", filled_qty=qty, price=price, levels=levels,
                         filled_at=now.isoformat(), latency_ms=round((now-start).total_seconds()*1000),
                         adverse_bps=round((price/reference-1)*10000*(1 if buying else -1),2) if reference else None)
        except Exception as exc:
            reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            self.last_rejection = reason
            order.update(status="REJECTED", reason=reason, ended=self.now().isoformat())
            print(f"[PAPER] {slot} {side} rejected: {reason}")
        audit(order)
        return order if order["status"] == "FILLED" else None


def snapshot(order):
    return {"observed_at": order["filled_at"], "side": "ask" if order["side"]=="BUY" else "bid",
            "quotes": {order["token"]: order["price"]}, "execution": order}


def apply_entry(pos, order):
    price = order["price"]
    slot = pos["slot_key"].upper()
    moment = datetime.fromisoformat(order["filled_at"])
    qty = order["filled_qty"]
    lots = order.get("lots",1)
    cost = round(price*qty,2)
    pos.update(entry_order=order, entry_depth=snapshot(order), model_time=pos["entry_time"],
               entry_time=moment.isoformat(sep=" "), last_checked_ts=moment.isoformat(sep=" "),
               entry_bar_evaluated=True, lot_size=qty//lots, lots=lots, entry_p=price, cost=cost, peak_p=price,
               reserve=round(cost+option_fees(cost,0,str(moment.date()),lots),2),
               sl_p=round(price*(1-getattr(config,slot+"_SL_PCT")),2),
               tp_p=round(price*(1+getattr(config,slot+"_TARGET_PCT")),2),
               feed=("PAPER Upstox NFO depth " if os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX" else "PAPER NFO depth ")+order["source"])
    final = moment.date()
    for _ in range(pos.get("max_hold_days",0)):
        final = get_next_trading_day(final)
    deadline = datetime.combine(min(final,datetime.fromisoformat(pos["expiry_date"]).date()),time(15,15))
    if pos.get("book") in ("B","E") and slot == "P2":
        deadline = min(deadline, datetime.combine(get_next_trading_day(moment.date()), time(9,15)))
    if pos.get("max_hold_mins"):
        deadline = min(deadline,moment+timedelta(minutes=pos["max_hold_mins"]))
    pos["deadline"] = deadline.isoformat()


def close_record(pos, order):
    entry = pos["entry_order"]
    buy = pos["cost"]
    lots = position_lots(pos)
    qty = pos["lot_size"] * lots
    if entry["filled_qty"] != qty or order["filled_qty"] != qty:
        raise ValueError("Mismatched paper fill quantity")
    sell = order["price"]*qty
    date = order["filled_at"][:10]
    fees = option_fees(buy,sell,date,lots)
    def net(b,s):
        return round(s-b-option_fees(b,s,date,lots),2)
    slip = config.SLIPPAGE_PCT
    model_buy = entry["reference"]*qty*(1+slip)
    model_sell = order["reference"]*qty*(1-slip) if order["reference"] else None
    return dict(date=date, entry_date=entry["filled_at"][:10], strategy=pos["strategy_name"],
                leg=pos["opt_type"], strike=str(pos["strike"]), entry_time=entry["filled_at"][11:19],
                exit_time=order["filled_at"][11:19], entry_p=entry["price"], exit_p=order["price"],
                capital_used=buy, gross_pnl=round(sell-buy,2), charges=fees, net_pnl=net(buy,sell),
                quoted_net_pnl=net(buy,sell), model_net_pnl=net(model_buy,model_sell) if model_sell else None,
                pessimistic_net_pnl=net(buy*1.01,sell*.99), entry_depth=pos["entry_depth"],
                exit_depth=snapshot(order), exit_reason=pos["pending_exit"]["reason"],
                data_feed=pos["feed"], order_id=entry["order_id"], exit_order_id=order["order_id"],
                lot_size=pos["lot_size"], lots=lots, symbol=pos["symbol"], signal_time=pos["signal_time"])
