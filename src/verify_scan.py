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


def occupied(records, scans, slot, boundary):
    from src.reconcile import entry_guard
    at = pd.Timestamp(boundary)
    if entry_guard(records,slot,at)!="Managing existing position":
        return False
    # Live check timestamps include polling jitter. Only the decision
    # minute is compared here. Signal evidence stays exact in use_scan.
    matches = [r for r in scans if r.get("book")=="E" and r.get("slot")==slot
               and pd.Timestamp(r["time"]).floor("min")==at]
    return bool(matches) and all(not r.get("warning") and
                                r.get("reason")=="Managing existing position" for r in matches)


def verify_scan(api, scans=()):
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

    history = pd.read_csv("data/nifty_1min_real.csv",parse_dates=["timestamp"])
    history = history[(history.timestamp < pd.Timestamp(opening).normalize()) &
                      (history.timestamp > opening-timedelta(days=111))]
    complete = pd.concat([history,frame],ignore_index=True)
    pillar = "P3"
    if feed.scan is None:
        pillar = "P2"
        result = evaluate_p2_entry(feed,complete,now.date(),clock(),signal_only=True,max_entry_lag_mins=1)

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
          "latency probe only. No execution attempted.")
    if not count or "missing" in feed.scan:
        # No live setup requested this grid. Still require one full timed grid
        # on real data, and never combine partial sides or retry a real signal.
        if pillar != "fallback" or not count:
            raise RuntimeError("Incomplete option scan or deadline exceeded")
        print("::warning::No-signal PE latency probe incomplete",feed.scan.get("missing_strikes"))
        start = time.monotonic()
        feed.chain(now.date(),[atm+i*50 for i in range(-2,11)],"CE",2,opening,end,
                   target=config.P3_TARGET_PREMIUM, floor=config.DYNAMIC_MIN_PREMIUM,
                   budget=config.P3_MAX_BUDGET)
        print("Independent CE latency probe",feed.scan["received"],"/13",round(time.monotonic()-start,2),"s")
        if feed.scan["received"]!=13 or "missing" in feed.scan:
            raise RuntimeError("Neither independent diagnostic grid completed")
    # Recheck the disputed decision windows against finalized spot bars. No fills inferred.
    from src.scan_report import expected
    from src.reconcile import History
    # REST timing alone has no signal OI. Use the reconciler for actual
    # decisions, including strict, time-bound proof of inactive contracts.
    from src.reconcile import actual_options, read
    records = actual_options(str(now.date()),read("growth.json")["growth"]) if scans else []
    replay = History(api,str(now.date()))
    replay.book = "E"
    evaluators = {"p1":evaluate_p1_entry,"p4":evaluate_p4_entry,
                  "p2":evaluate_p2_entry,"p3":evaluate_p3_entry}
    for slot,minute_str in expected(str(now.date())):
        fn = evaluators[slot]
        hour,minute = map(int,minute_str.split(":"))
        boundary = decision.replace(hour=hour,minute=minute)
        if occupied(records,scans,slot,boundary):
            print("Verified occupied slot",slot,boundary)
            continue
        replay.use_scan(scans,slot,pd.Timestamp(boundary))
        replay.scan = None
        candidate = fn(replay,complete[complete.timestamp < boundary],now.date(),boundary,
                       signal_only=True,max_entry_lag_mins=1)
        reason = "no spot setup" if replay.scan is None else replay.scan["reason"]
        print(f"Recheck {fn.__name__} {boundary:%H:%M} "
              f"result={describe(candidate) if candidate else reason}")
        if replay.scan and "missing" in replay.scan:
            raise RuntimeError("Decision recheck incomplete")
