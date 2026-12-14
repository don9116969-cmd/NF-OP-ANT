"""Time gate for scheduled and manually dispatched paper-only GitHub sessions."""
from datetime import time
import os

from src.data.paper_depth import ist_now
from src.paper_execution import paper_only
from src.utils.market_calendar import is_trading_day


def session(now):
    if not is_trading_day(now.date()) or not time(8, 30) <= now.time() < time(15, 16):
        return None
    return "morning" if now.time() < time(12, 23) else "afternoon"


def main():
    paper_only()
    now = ist_now()
    slot = session(now)
    if not slot:
        print("No active market window. Skipping delayed or redundant dispatch.")
        with open(os.environ["GITHUB_OUTPUT"],"a",encoding="utf8") as stream:
            print("inactive=true",file=stream)
        return
    os.environ["NFOP_SESSION"] = slot
    from live_paper_trader import LivePaperTrader
    trader = LivePaperTrader("portfolio",handoff_time=time(13,2) if slot=="morning" else None,
                             max_runtime_mins=320)
    try:
        trader.run()
    finally:
        if trader.health_monitor:
            trader.health_monitor.finish()
        if trader.broker:
            trader.broker.depth.close()


if __name__ == "__main__":
    main()
