"""Read-only same-day historical check of the actual swing strike grid. No order methods."""
from datetime import timedelta
import time

import pandas as pd

from src.data.paper_depth import ist_now
from src.data.real_option_feed import get_option_contract_by_rank
from src.data.session_feed import CandleFeed
from src.strategies.portfolio_p3_ibs_swing import evaluate_p3_entry
from src.strategies.portfolio_p1_st_pm import evaluate_p1_entry
from src.strategies.portfolio_p4_ampb_am import evaluate_p4_entry
from src.strategies.portfolio_p2_ema_swing import evaluate_p2_entry
from config import config


def describe(candidate):
    # signal_only returns the confirmed close in entry_p. It is never a fill price.
    return (f"eligible candidate {candidate['symbol']} · expiry {candidate['expiry_date']} "
            f"· signal close INR {candidate['entry_p']:.2f} · fill unverified")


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
    feed.parallel_books = True
    feed.book = "E"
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
    low, high, close = frame.low.min(), frame.high.max(), frame.close.iloc[-1]
    ibs = (close-low)/max(1e-6,high-low)
    print(f"P3 spot range={(high-low)/close:.3%} IBS={ibs:.6f} "
          f"thresholds={config.P3_IBS_LOW}/{config.P3_IBS_HIGH} "
          f"spot_trigger={feed.scan is not None}")
    if result:
        print("Recheck evaluate_p3_entry 15:00 result="+describe(result))
    history = pd.read_csv("data/nifty_1min_real.csv",parse_dates=["timestamp"])
    history = history[(history.timestamp < pd.Timestamp(opening).normalize()) &
                      (history.timestamp > opening-timedelta(days=111))]
    complete = pd.concat([history,frame],ignore_index=True)
    pillar = "P3"
    if feed.scan is None:
        pillar = "P2"
        result = evaluate_p2_entry(feed,complete,now.date(),clock(),signal_only=True,max_entry_lag_mins=1)
        print("Recheck evaluate_p2_entry 15:00 result="+(describe(result) if result else
              feed.scan["reason"] if feed.scan else "no spot setup"))
    if feed.scan is None:
        pillar = "fallback"
        # Only probe a non-signal grid when neither swing setup triggered.
        atm = round(frame.close.iloc[-1]/50)*50
        feed.chain(now.date(),[atm-i*50 for i in range(-2,11)],"PE",2,opening,end,
                   target=config.P3_TARGET_PREMIUM, floor=config.DYNAMIC_MIN_PREMIUM,
                   budget=config.P3_MAX_BUDGET)
    count = feed.scan["received"]
    print(f"Historical {pillar} diagnostic: 345 spot bars, {count}/13 option signal bars, "
          f"{feed.requests} requests, {feed.throttles} throttles, {time.monotonic()-start:.2f}s elapsed, "
          f"candidate={result is not None}. No execution attempted.")
    if not count or "missing" in feed.scan:
        raise RuntimeError("Incomplete option scan or deadline exceeded")
    # Recheck the disputed decision windows against finalized spot bars. No fills inferred.
    from src.scan_report import expected
    evaluators = {"p1":evaluate_p1_entry,"p4":evaluate_p4_entry}
    for slot,minute_str in expected(str(now.date())):
        if slot in ("p3","p2"):
            continue
        fn = evaluators[slot]
        hour,minute = map(int,minute_str.split(":"))
        boundary = decision.replace(hour=hour,minute=minute)
        started = time.monotonic()
        def replay_clock():
            return boundary+timedelta(seconds=5+time.monotonic()-started)
        feed.now = replay_clock
        feed.cache.clear()
        feed.scan = None
        candidate = fn(feed,complete[complete.timestamp < boundary],now.date(),replay_clock(),
                       signal_only=True,max_entry_lag_mins=1)
        reason = "no spot setup" if feed.scan is None else feed.scan["reason"]
        print(f"Recheck {fn.__name__} {boundary:%H:%M} "
              f"result={describe(candidate) if candidate else reason}")
        if feed.scan and "missing" in feed.scan:
            raise RuntimeError("Decision recheck incomplete")
