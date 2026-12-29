"""Read-only forced failover probe for the GitHub verification job."""
from datetime import datetime, timedelta
from src.data.real_option_feed import ensure_scrip_master, ensure_futures_scrip_master
from src.paper_execution import paper_only


def verify_angel(reader, day):
    paper_only()
    today = reader.now().date()
    params = dict(interval="ONE_MINUTE", fromdate=f"{day} 09:15", todate=f"{day} 15:29")
    spot = {}
    for name, token, days, minimum in (("NIFTY","99926000",25,3000), ("BANKNIFTY","99926009",8,750)):
        request = dict(params, exchange="NSE", symboltoken=token, fromdate=f"{day-timedelta(days=days)} 09:15")
        bars = reader.getCandleData(request)["data"]
        print("Angel indicator history", name, len(bars))
        assert len(bars) >= minimum and sum(b[0][:10] == str(day) for b in bars) == 375
        spot[name] = bars[-1][4]

    def expiry(row):
        return datetime.strptime(row["expiry"], "%d%b%Y").date()

    contracts = []
    for name, ranks in (("NIFTY",2), ("BANKNIFTY",1)):
        chain = [c for c in ensure_scrip_master(name=name) if expiry(c) >= today]
        dates = sorted(set(map(expiry, chain)))
        assert len(dates) >= ranks
        for date in dates[:ranks]:
            for side in ("CE","PE"):
                contracts.append(min((c for c in chain if expiry(c)==date and c["symbol"].endswith(side)),
                                     key=lambda c: abs(float(c["strike"])/100 - spot[name])))
    contracts.extend(sorted((c for c in ensure_futures_scrip_master() if expiry(c)>=today),key=expiry)[:2])
    assert len(contracts) == 8
    for c in contracts:
        request = dict(params, exchange="NFO", symboltoken=str(c["token"]))
        print("Angel probing", c["symbol"])
        bars = reader.getCandleData(request)["data"]
        oi = reader.getOIData(request)["data"]
        overlap = {b[0] for b in bars} & {r["time"] for r in oi if r["oi"]>0}
        print("Angel derivative", c["symbol"], "bars",len(bars),"OI",len(oi),"matched",len(overlap))
        assert overlap, "No independently confirmed derivative history"
