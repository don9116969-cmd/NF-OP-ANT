"""Closed trades only. Reference differences are benchmarks, never booked fills."""
import json
from math import isfinite


def number(value):
    try:
        v = float(value)
        return v if isfinite(v) else None
    except (TypeError, ValueError):
        return None


def execution_review(day, options, futures):
    lines = []
    net = fees = entry_delta = depth_delta = 0.
    hits = fills = quotes = count = 0
    for slot, symbol, _, exit_at, row in options:
        if exit_at is None or str(exit_at)[:10] != day:
            continue
        count += 1
        net += float(row.get("net_pnl",row.get("net")))
        fees += float(row.get("charges",row.get("fees")))
        if "entry_p" in row:
            price = float(row["entry_p"])
            qty = int(float(row["lot_size"]))*int(float(row.get("lots") or 1))
            ref = number((json.loads(row.get("entry_depth") or "{}") or {}).get("execution",{}).get("reference"))
            ms = number(row.get("entry_signal_to_fill_ms"))
            delay = ms/1000 if ms is not None else None
            execution = (json.loads(row.get("exit_depth") or "{}") or {}).get("execution",{})
            ask = number(execution.get("ask"))
            bid = number(row.get("exit_p"))
        else:
            price = float(row["ep"])
            qty = int(row["lot"])*int(row["lots"])
            ref = number(row.get("reference"))
            delay = number(row.get("delay"))
            ask, bid = number(row.get("exit_ask")),number(row.get("xp"))
        if ask and bid and bid < .97*ask:
            lines.append(f"⚠️ {slot.upper()} wide exit · ₹{bid:.2f} fill / ₹{ask:.2f} ask")
        lag = f"{delay:.2f}s" if delay is not None else "unknown"
        delta = "unverified"
        if ref and ref>0 and qty>0:
            hits += 1
            entry_delta += (ref-price)*qty
            delta = f"₹{(ref-price)*qty:+,.2f}"
        lines.append(f"{slot.upper()} {symbol} · entry delay {lag} · vs reference {delta}")
    for row in futures:
        if row["exit_date"] != day:
            continue
        fills += 1
        booked = float(row["net_pnl"])
        net += booked
        fees += float(row["charges"])
        quoted = number(row.get("quoted_net_pnl"))
        if quoted is None:
            lines.append(f"❓ F1 {row['exit_time']} · paired depth unavailable")
        else:
            quotes += 1
            depth_delta += quoted-booked
            lines.append(f"F1 {row['exit_time']} · model ₹{booked:+,.2f} · depth ₹{quoted:+,.2f}")
    options_move = f"₹{entry_delta:+,.2f}" if hits else "—"
    futures_move = f"₹{depth_delta:+,.2f}" if quotes else "—"
    return [f"💰 {count+fills} exits · paper net ₹{net:+,.2f} · fees ₹{fees:,.2f}",
            f"📐 Options entry vs reference {options_move} ({hits}/{count}) · F1 depth vs model {futures_move} ({quotes}/{fills})",
            "Options price difference before fees includes spread and movement. F1 compares paired full-size quotes after fees. Missing observations excluded.",
            *lines]
