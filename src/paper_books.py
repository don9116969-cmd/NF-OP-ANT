"""Independent paper accounts. A retains all legacy paths."""
import csv
import json
from pathlib import Path

LABEL = {"A":"🅰️ Original", "B":"🅱️ Pause"}


def filename(name, book):
    if book not in LABEL:
        raise ValueError("Unknown paper portfolio")
    path = Path(name)
    return name if book == "A" else path.stem + "_b" + path.suffix


def card(book, day, root=Path("data")):
    with (root / filename("trade_journal.csv", book)).open(encoding="utf-8-sig", newline="") as stream:
        rows = [r for r in csv.DictReader(stream) if r["date"] == str(day)
                and r.get("record_type") == "forward_paper" and r["strategy"].startswith("Portfolio P")]
    held = json.loads((root / filename("active_positions.json", book)).read_text(encoding="utf-8-sig"))
    legs = [f"{k.upper()} {p['symbol']}" for k,p in held.items() if k in ("p1","p2","p3","p4") and p]
    net = sum(float(r["net_pnl"]) for r in rows)
    lines = [f"📊 {LABEL[book]} · PAPER · {day}",
             f"{'🟢' if net>0 else '🔴' if net<0 else '⚪'} Realized ₹{net:+,.2f} · {len(rows)} closed",
             f"📌 Open {len(legs)} · {', '.join(legs) or 'Flat'}"]
    for r in rows:
        lines.append(f"{r['strategy'].split()[1]} {r['strike']} {r['leg']} · ₹{float(r['net_pnl']):+,.2f}")
    return "\n".join(lines)
