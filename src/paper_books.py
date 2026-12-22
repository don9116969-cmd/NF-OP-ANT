"""Independent paper accounts. A retains all legacy paths."""
import csv
import json
from pathlib import Path

LABEL = {"E":"🟢 Final E", "A":"🅰️ Original", "B":"🅱️ Pause"}


def filename(name, book):
    if book not in LABEL:
        raise ValueError("Unknown paper portfolio")
    path = Path(name)
    return name if book in ("A","E") else path.stem + "_b" + path.suffix


def bid_mark(pos, depth, now):
    """Read the existing feed without placing an order or consuming depth."""
    from config import option_charges
    from src.paper_execution import sweep
    if pos.get("closed_record"):
        return "Exit filled · journal pending"
    try:
        token = str(pos["contract"]["token"])
        if not depth or not depth.connected.is_set():
            raise ValueError("Disconnected")
        with depth.condition:
            quote = depth.latest.get(token)
        if not quote or quote.source != "WS" or quote.token != token:
            raise ValueError("No matching bid")
        quote.validate(now)
        qty = int(pos["lot_size"]) * int(pos.get("lots",1))
        if qty <= 0:
            raise ValueError("Invalid quantity")
        bid,_ = sweep(quote.bids,qty)
        buy = float(pos["cost"])
        sell = bid*qty
        lots = int(pos.get("fee_lots",pos.get("lots",1)))
        if lots < 1:
            raise ValueError("Invalid fee quantity")
        net = sell-buy-lots*option_charges(buy/lots,sell/lots,str(now.date()))
        return f"Bid ₹{bid:.2f} × {qty} at {quote.timestamp:%H:%M:%S} IST · Est. net ₹{net:+,.2f}"
    except (ValueError,KeyError,TypeError,AttributeError):
        return "⚠️ No fresh full-lot bid · P&L unavailable"


def card(book, day, root=Path("data"), *, depth=None, now=None):
    with (root / filename("trade_journal.csv", book)).open(encoding="utf-8-sig", newline="") as stream:
        rows = [r for r in csv.DictReader(stream) if r["date"] == str(day)
                and r.get("record_type") == "forward_paper" and r["strategy"].startswith("Portfolio P")]
    held = json.loads((root / filename("active_positions.json", book)).read_text(encoding="utf-8-sig"))
    legs = [f"{k.upper()} {p['symbol']}" for k,p in held.items() if k in ("p1","p2","p3","p4") and p]
    net = sum(float(r["net_pnl"]) for r in rows)
    lines = [f"📊 {LABEL[book]} · PAPER · {day}",
             f"{'🟢' if net>0 else '🔴' if net<0 else '⚪'} Realized ₹{net:+,.2f} · {len(rows)} closed",
             f"📌 Open {len(legs)} · {', '.join(legs) or 'Flat'}"]
    if book == "E":
        lines.append(risk_card(root))
    if now is not None:
        for key,pos in held.items():
            if key in ("p1","p2","p3","p4") and pos:
                lines.append(f"{key.upper()} · {bid_mark(pos,depth,now)}")
    for r in rows:
        lines.append(f"{r['strategy'].split()[1]} {r['strike']} {r['leg']} · ₹{float(r['net_pnl']):+,.2f}")
    return "\n".join(lines)


def risk_card(root=Path("data")):
    try:
        state = json.loads((root / "final_e.json").read_text(encoding="utf8"))
        if not state["updated"]:
            return "🛡 Final E · waiting for first risk mark"
        marked = state["last"]
        monthly = marked - state["month_base"]
        weekly = marked - state["week_base"]
        lines = [f"🛡 Last mark {state['updated'][:16]} IST · P1–P4 one-lot risk P&L ₹{marked:+,.2f}",
                 f"Week ₹{weekly:+,.2f} · low ₹{state['week_low']:+,.2f} · month ₹{monthly:+,.2f}"]
        if state["restart"] > state["day"]:
            lines.append(f"⏸ Monthly pause until {state['restart']} or month reset")
        elif state["armed"] and not state["trigger"]:
            lines.append("🔒 Monthly protection armed")
        if state["week_low"] <= -6500:
            lines.append("⏸ Weekly loss protection")
        elif state["week_low"] <= -900 and weekly >= 0:
            lines.append("⏸ Weekly recovery protection")
        if state["daily"] >= 3500:
            lines.append("⏸ Daily profit protection")
        return "\n".join(lines)
    except (OSError, ValueError, KeyError, TypeError):
        return "⚠️ Final E risk checkpoint unavailable"
