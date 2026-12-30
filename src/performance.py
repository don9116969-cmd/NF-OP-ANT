"""Read-only Configuration B paper comparison. Reference provenance in docs/NINE.md."""
from datetime import date, time, timedelta
from math import fsum, isfinite

from src.portfolios import CAPITAL, LABEL, SLOTS, paper_exits
from src.utils.market_calendar import is_trading_day

START = date(2026, 12, 28)  # First session after the Dec 24 post-close B deployment
SESSIONS = 153
# Archived B / Compound / Base, 14 Nov 2025 – 30 Jun 2026. Net INR, trades, wins.
REFERENCE = {
    "P1": (15261.935670, 16, 7),
    "P2": (16791.008750, 13, 9),
    "P3": (113932.181972, 22, 16),
    "P4": (-4034.747750, 9, 5),
    "NIFTY": (18137.440000, 33, 18),
    "BN1": (-498.030000, 6, 3),
    "E4": (9342.260000, 9, 5),
    "Buffer": (3510.030000, 2, 2),
    "F1": (128031.040000, 78, 32),
}


def comparison(state, rows, day, now):
    """Count completed scheduled sessions, including flat days. Callers supply IST."""
    end = min(day, now.date() - timedelta(days=int(now.time() < time(15, 30))))
    dates = {START + timedelta(days=i) for i in range((end - START).days + 1)}
    sessions = {d for d in dates if is_trading_day(d)}
    if not sessions:
        return "🎯 PAPER · Configuration B · No completed sessions since 28 Dec 2026."
    actual = {slot: [] for slot in REFERENCE}
    for trade in paper_exits(state, rows):
        if date.fromisoformat(trade["date"]) in sessions:
            if not isfinite(trade["net_pnl"]):
                raise ValueError("Invalid booked net")
            actual[trade["slot"]].append(trade["net_pnl"])

    def stats(slots):
        net, counts, wins = zip(*(REFERENCE[s] for s in slots))
        closed = [amount for s in slots for amount in actual[s]]
        booked = round(fsum(closed), 2)
        pace = fsum(net) * len(sessions) / SESSIONS
        win = f"{sum(v > 0 for v in closed)/len(closed):.0%}" if closed else "—"
        return booked, pace, (
            f"₹{booked:+,.2f} / ₹{pace:+,.2f}\n"
            f"   Win rate {win} / {sum(wins)/sum(counts):.0%} · Count {len(closed)} / {sum(counts)}"
        )

    booked, pace, total = stats(REFERENCE)
    lines = [
        "🎯 PAPER · B · Actual / backtest pace",
        f"{START:%d %b %Y} – {max(sessions):%d %b %Y} · Sessions {len(sessions)}",
        f"📊 All nine · {total}",
        f"Gap ₹{booked - pace:+,.2f} · Actual {booked / sum(CAPITAL.values()):+.2%} of starting capital",
    ]
    for key, slots in SLOTS.items():
        lines.append(f"\n{LABEL[key]} · {stats(slots)[2]}")
        if len(slots) > 1:
            for slot in slots:
                label = "Cond60" if slot == "NIFTY" else slot
                lines.append(f"  {label} · {stats([slot])[2]}")
    lines.extend([
        "\nClosed net only, including carry-in exits. Open P&L excluded.",
        "Reference · 14 Nov 2025 – 30 Jun 2026 · B compounded",
        "Only net is scaled to elapsed sessions. Backtest counts cover 153 sessions.",
        "Small samples can mislead. Historical pace is no forecast.",
    ])
    return "\n".join(lines)
