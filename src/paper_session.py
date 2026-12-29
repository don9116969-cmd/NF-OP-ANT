"""Time gate for scheduled and manually dispatched paper-only GitHub sessions."""
from datetime import time
import os

from src.data.paper_depth import ist_now
from src.paper_execution import paper_only
from src.utils.market_calendar import is_trading_day


def session(now):
    if not is_trading_day(now.date()) or not time(8, 30) <= now.time() < time(15, 30):
        return None
    return "morning" if now.time() < time(12, 23) else "afternoon"


def main():
    paper_only()
    if os.getenv("NFOP_NINE")=="1" and os.getenv("GITHUB_ACTIONS")=="true":
        from src.utils.git_sync import unified_destination
        if not unified_destination():
            raise RuntimeError("Unified paper sessions require the NF-OP-ANT main workflow")
    now = ist_now()
    slot = session(now)
    lane = os.getenv("PAPER_LANE")
    if not slot or (lane and lane != slot):
        print("No active market window. Skipping delayed or redundant dispatch.")
        with open(os.environ["GITHUB_OUTPUT"],"a",encoding="utf8") as stream:
            print("inactive=true",file=stream)
        return
    os.environ["NFOP_SESSION"] = slot
    from live_paper_trader import LivePaperTrader
    trader = LivePaperTrader("portfolio",max_runtime_mins=320)
    trader.enable_final_e()
    shift = None
    outcome = "failed"
    if lane:
        from src.paper_handoff import Shift
        shift = trader.shift = Shift(slot)
    try:
        if shift:
            mode = shift.admit()
            if mode == "skip":
                print("Paper session already covered")
                return
            if mode == "recovery":
                trader.receipt = {"recovery": True}
            if mode == "standby":
                trader.receipt = shift.standby(trader)
            if session(ist_now()) is None:
                return
            with open(os.environ["GITHUB_OUTPUT"],"a",encoding="utf8") as stream:
                print("owner=true",file=stream)
        else:
            trader.handoff_time = time(13,2) if slot=="morning" else None
        trader.run()
        outcome = "published the checkpoint, awaiting scanner confirmation" if shift and shift.transferred else "ended"
    finally:
        if shift and shift.transferred:
            with open(os.environ["GITHUB_OUTPUT"],"a",encoding="utf8") as stream:
                print("released=true",file=stream)
        try:
            if getattr(trader,"nine",None):
                trader.nine.close(closing=slot=="afternoon" and outcome=="ended")
        except Exception:
            outcome = "failed"
            raise
        finally:
            try:
                if trader.health_monitor:
                    trader.health_monitor.finish(outcome)
            finally:
                if trader.broker:
                    trader.broker.depth.close()


if __name__ == "__main__":
    main()
