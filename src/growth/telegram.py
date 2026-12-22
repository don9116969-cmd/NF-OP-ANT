"""Pure Growth reporting. The ANT listener owns Telegram polling."""
import csv
from pathlib import Path
from datetime import date
from . import model as gm
from src.data.paper_depth import ist_now

MENU = ("/status /portfolio /positions /today /weekly /monthly /strategies "
        "/equity /risk /trades /stats /shadow /futures /health /help")
HEADER = "📝 NF-OP · PAPER\n"
BUTTONS = {
    "📊 Status":"/status", "📍 Positions":"/positions",
    "💰 Today":"/today", "💼 Balance":"/portfolio",
    "📈 Equity":"/equity", "📋 Trades":"/trades",
}
ALIASES = {
    "📊 Live Status & PnL":"/status", "📜 Today's Trades":"/today",
    "💼 Portfolio Balance":"/portfolio", "📖 Trade Journal":"/trades",
    "📑 All Trade Logs":"/trades", "📥 Download Journal Files":"/files",
}


def stats(rows):
    if not rows:
        return "No exits yet"
    wins = [r["net"] for r in rows if r["net"]>0]
    net = sum(r["net"] for r in rows)
    loss = sum(wins)-net
    pf = f"{sum(wins)/loss:.2f}" if loss>.001 else "—"
    return f"{len(rows)} trades · ₹{net:+,.2f} · WR {len(wins)/max(1,len(rows)):.1%} · PF {pf}"


def describe(p):
    mark = p.get("mark")
    line = f"{p['strategy']} · {p['symbol']} ×{p['lots']}\n₹{p['ep']:.2f} · Stop ₹{p['stop']:.2f}"
    if mark is not None and p.get("asof"):
        pnl = (mark-p["ep"])*p["lot"]*p["lots"]
        line += f"\nBid ₹{mark:.2f} · gross ₹{pnl:+,.2f} · {p['asof']} IST"
    if p.get("pending"):
        line += "\n⏳ Exit pending · "+p["pending"]
    return line


def report(state,cmd,day):
    if state.get("mode")!="unified":
        return options_report(state,cmd,day)
    help_text = ("📊 /status   📍 /positions   💼 /portfolio\n"
                 "💰 /today   /weekly   /monthly\n"
                 "📈 /equity   /stats   /risk\n"
                 "📋 /trades   /strategies   /futures   /health")
    if cmd=="/files":
        return "File download unavailable. Use /trades for recent exits."
    if cmd=="/shadow":
        return "Shadow book inactive. Use /strategies."
    if cmd in ("/start","/help"):
        return help_text
    f = state.get("f1")
    if not f:
        return "⏳ Loading F1 and options…"
    b = state["growth"]
    pos = f["position"]
    options = list(b["positions"].values())
    label = "Options · NIFTY / BN-1 / E4 / Buffer"
    total = b["balance"]+f["balance"]
    equity = f"💼 Closed equity ₹{total:,.2f}"
    future = "⚪ F1 · Flat"
    if pos:
        future = (f"🔵 F1 · {pos['direction']} {pos['symbol']} ×{pos['lots']}\n"
                  f"Entry ₹{pos['entry_p']:,.2f} · Spot stop ₹{pos['sl_p']:,.2f}")
        if pos.get("mark") is not None and pos.get("lot_size"):
            gross = (pos["mark"]-pos["entry_p"])*pos["lots"]*pos["lot_size"]
            if pos["direction"]=="SHORT":
                gross = -gross
            future += f"\nGross ₹{gross:+,.2f} at ₹{pos['mark']:,.2f} · {pos['asof']} IST"
    cursor = str(f.get("cursor") or "pending").replace("T"," ")[:16]
    if cmd=="/futures":
        return f"{future}\nChecked through {cursor} IST\nClosed ₹{f['balance']:,.2f}"
    if pos and "mark" not in pos:
        future += f"\nLast check · {cursor} IST"
    if cmd=="/positions":
        return future+"\n\n"+label+"\n"+("\n\n".join(map(describe,options)) or "⚪ Flat")
    if cmd=="/portfolio":
        return (f"{equity}\n\n{label}\n₹{b['balance']:,.2f} · {len(options)} open\n"
                f"F1 · ₹{f['balance']:,.2f} · {int(bool(pos))} open\nSeparate pools")
    audit = state.get("audit",{})
    health = state.get("health","Starting").split(" · ")
    if cmd=="/health":
        return (f"📡 {' · '.join(health[:2])}\nF1 through {cursor} IST\n"
                f"Rate limits this shift · {state.get('history_requests',{}).get('throttles',0)}\n"+
                "\n".join(t[-5:]+"  "+r+(" · "+state.get("scan_errors",{}).get(t,"unknown") if r=="data error" else "") for t,r in sorted(audit.items())))
    rows = sorted(b["history"]+[dict(r,strategy="F1") for r in f["history"]],key=lambda r:r["exit"])
    if cmd in ("/trades","/journal"):
        return "📋 Recent exits\n"+("\n".join(
            f"{r['exit'][:10]} · {r['strategy']} · {r['symbol']} ₹{r['net']:+,.2f}" for r in rows[-8:]) or "None yet")
    if cmd=="/strategies":
        lines = ["📋 Closed results"]
        for name in (*gm.SLOTS,"F1"):
            sub = [r for r in rows if r["strategy"]==name]
            name = "BN-1" if name=="BN1" else name
            lines.append(f"{name} · {len(sub)} exits · ₹{sum(r['net'] for r in sub):+,.2f}")
        return "\n".join(lines)
    if cmd=="/risk":
        used = sum(p["premium"] for p in options)
        return (f"🛡 Options premium ₹{used:,.0f} / ₹{gm.capacity(b):,.0f}\n"
                f"F1 margin ₹{pos['cost'] if pos else 0:,.0f}\n"+future+
                ("\n⏸ NIFTY paused" if b["paused"] else "")+
                (f"\n⏸ BN-1 until {b['until']}" if b["until"]>str(day) else ""))
    if cmd in ("/stats","/equity"):
        return equity+"\nOptions · "+stats(b["history"])+"\nF1 · "+stats(f["history"])
    def group(d):
        return d.isocalendar()[:2] if cmd=="/weekly" else (d.year,d.month) if cmd=="/monthly" else d
    closed = [r for r in rows if group(date.fromisoformat(r["exit"][:10]))==group(day)]
    net = sum(r["net"] for r in closed)
    title = {"/weekly":"Week","/monthly":"Month"}.get(cmd,"Today")
    line = f"💰 {title} · ₹{net:+,.2f} closed · {len(closed)} exits"
    if cmd in ("/today","/weekly","/monthly"):
        opt = sum(r["net"] for r in closed if r["strategy"]!="F1")
        return (f"{line}\n{label}\n₹{opt:+,.2f} · {len(options)} open\n"
                f"F1 · ₹{net-opt:+,.2f} · {int(bool(pos))} open")
    if cmd in ("/status","/summary","/pnl"):
        note = "⏸ Entries paused" if state.get("entry_pause") else " · ".join(health[:2])
        return f"{line}\n{equity}\n\n{future}\n{label} · {len(options)} open\n📡 {note}"
    return help_text


def options_report(state,cmd,day):
    b = state["growth"]
    rows = b["history"]
    pos = list(b["positions"].values())
    value = sum(p["premium"] for p in pos)
    free = b["balance"]-sum(p["reserved"] for p in pos)
    mtm = sum((p.get("mark",p["ep"])-p["ep"])*p["lot"]*p["lots"] for p in pos)
    overview = (f"Closed ₹{b['balance']:,.2f} · return {b['balance']/gm.BASE-1:+.2%}\n"
                f"Free ₹{free:,.0f} · premium ₹{value:,.0f} / ₹{gm.capacity(b):,.0f}\n"
                f"{len(pos)} open · last gross MTM ₹{mtm:+,.2f}")
    if cmd in ("/status","/portfolio","/pnl","/summary"):
        counts = state.get("history_requests",{})
        recent = sorted(state.get("audit",{}).items())[-1:]
        last = "".join(f"\nLast scan {t} · {result}" for t,result in recent)
        return (overview+"\n"+stats(rows)+"\n"+state.get("health","Starting")+
                f"\nHistory · {counts.get('reads',0)} reads · {counts.get('throttles',0)} throttles"
                +last+"\n/help")
    if cmd=="/positions":
        return "\n\n".join(map(describe,pos)) or "Flat"
    if cmd in ("/weekly","/monthly","/today"):
        def period(d):
            return d.isocalendar()[:2] if cmd=="/weekly" else (d.year,d.month) if cmd=="/monthly" else d
        subset = [p for p in rows if period(date.fromisoformat(p["exit"][:10]))==period(day)]
        return f"{cmd[1:]} · through {day} IST\n"+stats(subset)+"\n"+overview
    if cmd=="/strategies":
        return "\n".join(s+" · "+stats([r for r in rows if r["strategy"]==s]) for s in gm.SLOTS)
    if cmd=="/shadow":
        other = state["shadow"]
        return ("Growth "+stats(rows)+f"\nRisk-managed ₹{other['balance']:,.2f} · "+
                stats(other["history"])+"\n"+"\n".join(map(describe,other["positions"].values())))
    if cmd in ("/trades","/journal"):
        return "\n".join(f"{r['exit']} {r['strategy']} {r['symbol']} ×{r['lots']} "
                         f"{r['reason']} ₹{r['net']:+,.2f}" for r in rows[-10:]) or "No exits yet"
    if cmd in ("/risk","/stats","/equity"):
        top = gm.BASE
        worst = 0
        for r in rows:
            top = max(top,r["balance"])
            worst = max(worst,1-r["balance"]/top)
        ex = sum(sorted(r["net"] for r in rows)[:len(rows)-(len(rows)+19)//20])
        return (overview+"\n"+stats(rows)+f"\nClosed DD now {1-b['balance']/top:.2%} · max {worst:.2%}"
                f"\nEx best 5% ₹{ex:+,.2f} · premium at risk ₹{value:,.2f}"
                f"\nNIFTY paused {b['paused']} · BN1 resume {b['until'] or 'unrestricted'}")
    if cmd=="/futures" and state.get("mode")!="unified":
        path = Path("data/futures_journal.csv")
        if path.exists():
            with path.open(encoding="utf-8-sig") as f:
                journal = list(csv.DictReader(f))
            return "F1 at checkout · separate\n"+stats([{"net":float(r["net_pnl"])} for r in journal])
        return "F1 journal unavailable"
    return MENU
