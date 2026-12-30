"""Account boundaries for the unified paper runner."""
from math import fsum, isfinite

CAPITAL = {"NIFTY": 100000, "BANKNIFTY": 75000, "FUTURES": 350000}
SLOTS = {"NIFTY": ("P1","P2","P3","P4","NIFTY"), "BANKNIFTY": ("BN1","E4","Buffer"), "FUTURES": ("F1",)}
LABEL = {"NIFTY":"🟢 NIFTY Options", "BANKNIFTY":"🔵 BANKNIFTY Options", "FUTURES":"⚡ Futures F1"}


def account(slot):
    for key, slots in SLOTS.items():
        if slot == key or slot in slots:
            return key
    raise ValueError(f"Unknown strategy {slot}")


def booked(book, key):
    net = fsum(float(r["net"]) for r in book["history"] if account(r["strategy"]) == key)
    if not isfinite(net) or not isfinite(book["balance"]):
        raise ValueError("Invalid options balance")
    return round(net, 2)


def reserved(state, key):
    amounts = [float(p["reserved"]) for lane in ("growth","shadow")
               for slot,p in state[lane]["positions"].items() if account(slot) == key]
    if any(not isfinite(x) or x < 0 for x in amounts):
        raise ValueError("Invalid reservation")
    return fsum(amounts)


BUTTONS = (
    ("📊 Live Dashboard", "/status"), ("💰 Today's P&L", "/today"),
    (LABEL["NIFTY"], "/nifty"), (LABEL["BANKNIFTY"], "/banknifty"),
    (LABEL["FUTURES"], "/futures"), ("📈 All Strategies", "/strategies"),
    ("📖 Trade Journal", "/journal"), ("📥 Download Reports", "/download"),
    ("🎯 Expected vs Actual", "/performance"), ("🧾 Recent Exits", "/trades"),
    ("🔍 Strategy Scans", "/scans"), ("❤️ System Health", "/health"),
)
COMMANDS = {title.lower():cmd for title,cmd in BUTTONS}


def ledger(rows, growth, futures):
    """One row per forward exit, assigned by strategy and booked on exit day."""
    for row in rows:
        if row.get("record_type")=="forward_paper" and row["strategy"].startswith("Portfolio P"):
            slot=row["strategy"].split(":")[0].split()[1]
            from src.paper_execution import position_lots
            yield dict(row, portfolio=account(slot), slot=slot, net_pnl=float(row["net_pnl"]),
                       lots=position_lots(row) if row.get("lots") else 1)
    for r in growth["history"]:
        slot=r["strategy"]
        yield dict(portfolio=account(slot),slot=slot,strategy="Cond60" if slot=="NIFTY" else slot,
                   date=r["exit"][:10],exit_time=r["exit"][11:19],entry_date=r["entry"][:10],
                   entry_time=r["entry"][11:19],entry_p=r["ep"],exit_p=r["xp"],symbol=r.get("symbol",""),
                   leg=r["side"],strike=r["strike"],lots=r["lots"],lot_size=r["lot"],capital_used=r["premium"],
                   net_pnl=float(r["net"]),charges=r["fees"],gross_pnl=round(r["net"]+r["fees"],2),
                   exit_reason=r["reason"],record_type="forward_paper")
    for r in futures:
        if r.get("record_type","forward_paper")=="forward_paper":
            yield dict(r,portfolio="FUTURES",slot="F1",strategy="F1",date=r.get("exit_date") or r["date"],
                       leg=r.get("direction",""),strike=r.get("symbol",""),net_pnl=float(r["net_pnl"]))


def mark(slot,p,depth,now):
    from datetime import datetime
    from src.paper_books import bid_mark
    if slot=="F1":
        try:
            age=(now.replace(tzinfo=None)-datetime.fromisoformat(p["asof"])).total_seconds()
            if 0<=age<=420:
                gross=(p["mark"]-p["entry_p"])*p["lot_size"]*p["lots"]*(1 if p["direction"]=="LONG" else -1)
                return f"Candle {p['asof'][-5:]} IST · gross ₹{gross:+,.2f}"
        except (KeyError, TypeError, ValueError):
            pass
        return "⚠️ Fresh futures mark unavailable"
    if "ep" in p:
        p=dict(contract={"token":p["token"]},cost=p["premium"],lot_size=p["lots"]*p["lot"],fee_lots=p["lots"])
    return bid_mark(p,depth,now)


def paper_exits(state, rows):
    yield from ledger(rows, state["growth"], ())
    for r in state["f1"]["history"]:
        yield dict(slot="F1", portfolio="FUTURES", date=r["exit"][:10], net_pnl=float(r["net"]))


def dashboard(state,rows,positions,day,command,depth,now):
    b,f=state["growth"],state["f1"]
    trades=list(paper_exits(state, rows))
    active={s.upper():p for s,p in positions.items() if s.upper() in SLOTS["NIFTY"][:4] and p}
    final_reserve=sum(p.get("reserve",p.get("cost",0)) for p in active.values())
    active.update(b["positions"])
    if f["position"]:
        active["F1"]=f["position"]
    detail=command.lstrip("/").upper()
    keys=[detail] if detail in CAPITAL else list(CAPITAL)
    lines=[f"📊 PAPER · {day} · {now:%H:%M} IST"]
    total=realized=0
    for key in keys:
        exits=[r for r in trades if r["portfolio"]==key]
        today=[r for r in exits if r["date"]==str(day)]
        pnl=sum(r["net_pnl"] for r in today)
        equity=f["balance"] if key=="FUTURES" else CAPITAL[key]+sum(r["net_pnl"] for r in exits)
        used=(float((f["position"] or {}).get("cost") or 0) if key=="FUTURES"
              else reserved(state,key)+(final_reserve if key=="NIFTY" else 0))
        count=sum(s in active for s in SLOTS[key])
        total+=equity
        realized+=pnl
        lines.extend(["",f"{LABEL[key]} · {count} open",
                      f"Today ₹{pnl:+,.2f} · {len(today)} closed"])
        if command not in ("/today","/pnl","/strategies"):
            lines.append(f"Booked ₹{equity:,.2f} · net ₹{equity-CAPITAL[key]:+,.2f}")
            if key=="FUTURES" and count and not used:
                lines.append("Margin unavailable")
            else:
                lines.append(f"Held ₹{used:,.2f} · free ₹{max(0,equity-used):,.2f}")
        paired=False
        if key=="NIFTY":
            lines.append("🅱️ P2 + P3 · independent entries · full size each")
            a,b=active.get("P2"),active.get("P3")
            if a and b and a.get("symbol") and a["symbol"]==b.get("symbol"):
                paired=True
                lots=int(a.get("lots",1))+int(b.get("lots",1))
                premium=float(a["cost"])+float(b["cost"])
                lines.append(f"⚠️ Same contract · {lots} lots total · entry premium ₹{premium:,.2f}")
                from src.final_e import liquidation_bid, bid_value
                try:
                    qty=sum(int(p["lot_size"])*int(p.get("lots",1)) for p in (a,b))
                    bid=liquidation_bid(a,depth,now,qty)
                    net=sum(bid_value(p,depth,now,bid=bid)*int(p.get("lots",1)) for p in (a,b))
                    lines.append(f"📡 Combined bid ₹{bid:.2f} × {qty} · est. net ₹{net:+,.2f}")
                except (ValueError,AttributeError,KeyError,TypeError):
                    lines.append("⚠️ Combined bid unavailable · check depth")
        if key=="NIFTY" and detail==key:
            from src.paper_execution import final_e_lots
            prior=sum(r["net_pnl"] for r in exits if r["slot"]!="NIFTY" and
                      (r["date"],r.get("exit_time","")[:5])<(str(day),now.strftime("%H:%M")))
            lines.append(f"📈 P1–P4 target · {final_e_lots(CAPITAL[key]+prior)} lot(s) before cash and depth checks")
        for slot in SLOTS[key]:
            name="Cond60" if slot=="NIFTY" else slot
            p=active.get(slot)
            if detail==key or command=="/strategies":
                done=[r for r in exits if r["slot"]==slot]
                lines.append(f"{name} · {'open' if p else 'flat'} · {len(done)} exits · ₹{sum(r['net_pnl'] for r in done):+,.2f}")
            if p:
                lines.append(f"📍 {name} {p.get('symbol','')} × {p.get('lots',1)} lot(s) · ₹{p.get('ep',p.get('entry_p'))}")
                if not paired or slot not in ("P2","P3"):
                    lines.append(mark(slot,p,depth,now))
    if len(keys)>1:
        lines.append(f"\n💼 Booked ₹{total:,.2f} · today ₹{realized:+,.2f}")
    lines.append("🔒 Real orders disabled · marks excluded from totals")
    return "\n".join(lines)
