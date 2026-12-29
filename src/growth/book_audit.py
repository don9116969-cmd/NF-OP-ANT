"""F1 paper evidence. Keep model equity and observed full-size quotes separate."""
from config import futures_charges
from src.paper_execution import sweep


def capture(depth, event, opening, now):
    token = str(event["contract"]["token"])
    qty = int(event["lot_size"])*int(event["lots"])
    buy = (event["direction"]=="LONG") == opening
    result = dict(token=token, quantity=qty, observed=now.isoformat(),
                  side="BUY" if buy else "SELL", status="unverified")
    try:
        if not depth.connected.is_set() or qty<=0:
            return result
        with depth.condition:
            quote = depth.latest.get(token)
        if not quote or quote.source!="WS" or quote.token!=token:
            return result
        quote.validate(now)
        price, levels = sweep(quote.asks if buy else quote.bids,qty)
        result.update(status="observed", price=price, levels=levels, stamp=quote.timestamp.isoformat())
    except ValueError:
        pass
    return result


def attach(depth, event, opening, now, *, book=None):
    if book is None:
        book = capture(depth,event,opening,now)
    event["entry_depth" if opening else "exit_depth"] = book
    if opening:
        return
    entry = event.get("entry_depth")
    if (not isinstance(entry,dict) or entry.get("status")!="observed" or book["status"]!="observed"
            or entry.get("token")!=book["token"] or entry.get("quantity")!=book["quantity"]
            or entry.get("side")==book["side"]):
        return
    buy,sell = (entry,book) if entry["side"]=="BUY" else (book,entry)
    cost, proceeds = [item["price"]*book["quantity"] for item in (buy,sell)]
    fees = futures_charges(cost,proceeds,sell["stamp"][:10],lots=event["lots"])
    event["quoted_net_pnl"] = round(proceeds-cost-fees,2)
