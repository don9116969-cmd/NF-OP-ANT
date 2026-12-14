"""Read-only same-day historical check of the full P3 strike grid. No order methods."""
from datetime import timedelta
import time

import pandas as pd

from src.data.paper_depth import ist_now
from src.data.real_option_feed import get_option_contract_by_rank
from src.data.session_feed import CandleFeed
from src.strategies.portfolio_p3_ibs_swing import evaluate_p3_entry


def verify_scan(api):
    now = ist_now()
    decision = now.replace(hour=15,minute=0,second=0,microsecond=0)
    if now < decision + timedelta(minutes=30):
        raise RuntimeError("Same-day verification requires a closed market")
    # Warm the contract index before measuring historical reads, as in live start-up.
    get_option_contract_by_rank(now.date(),25000,"PE",expiry_rank=2)
    start = time.monotonic()
    def clock():
        return decision + timedelta(seconds=5+time.monotonic()-start)
    feed = CandleFeed(api,now=clock)
    end = decision-timedelta(minutes=1)
    opening = end.replace(hour=9,minute=15)
    response = feed.spot(dict(exchange="NSE",symboltoken="99926000",interval="ONE_MINUTE",
                              fromdate=opening.strftime("%Y-%m-%d %H:%M"),todate=end.strftime("%Y-%m-%d %H:%M")))
    if not response:
        raise RuntimeError("NIFTY candle request unavailable")
    frame = pd.DataFrame(response["data"], columns=["timestamp","open","high","low","close","volume"])
    frame["timestamp"] = pd.to_datetime(frame["timestamp"]).dt.tz_localize(None)
    frame = frame[frame.timestamp <= end].sort_values("timestamp")
    if not pd.DatetimeIndex(frame.timestamp).equals(pd.date_range(opening,end,freq="min")):
        raise RuntimeError("Incomplete historical spot session")
    result = evaluate_p3_entry(feed,frame,now.date(),clock(),signal_only=True,max_entry_lag_mins=1)
    if feed.scan is None:
        # Exercise identical data reads even on a day with no P3 setup.
        atm = round(frame.close.iloc[-1]/50)*50
        feed.chain(now.date(),[atm-i*50 for i in range(-2,11)],"PE",2,opening,end)
    count = feed.scan["received"]
    print(f"Historical P3 diagnostic: 345 spot bars, {count}/13 option signal bars, "
          f"{feed.requests} requests, {feed.throttles} throttles, {time.monotonic()-start:.2f}s elapsed, "
          f"candidate={result is not None}. No execution attempted.")
    if not count or "missing" in feed.scan:
        raise RuntimeError("Incomplete option scan or deadline exceeded")
