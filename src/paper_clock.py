"""GitHub environment timers wake this workflow even when scheduled events are dropped."""
from datetime import datetime, date, timezone, timedelta
import json
import os
import sys
import time
from urllib.request import Request, urlopen

from src.utils.market_calendar import is_trading_day

IST = timezone(timedelta(hours=5, minutes=30))


def dispatch(workflow, **inputs):
    # Fixed main branch and fixed workflow names. No trading credentials here.
    url = f"https://api.github.com/repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/{workflow}/dispatches"
    request = Request(url, data=json.dumps({"ref":"main","inputs":inputs}).encode(),
                      headers={"Authorization":"Bearer "+os.environ["GH_TOKEN"],
                               "Content-Type":"application/json","Accept":"application/vnd.github+json"})
    with urlopen(request,timeout=20) as response:
        print("Dispatched",workflow,response.status)


def now():
    return datetime.now(IST)


def run(phase, day, mode):
    if mode == "verify":
        # An actual workflow dispatch tests the token, without starting the bot or sending alerts.
        dispatch("paper_health.yml",send_confirmation="false")
        return
    if phase == "start":
        target = datetime.combine(day,datetime.min.time(),IST).replace(hour=8,minute=50)
        delay = (target-now()).total_seconds()
        if delay > 5100:
            raise RuntimeError("Unexpected early timer. Check environment delay.")
        if delay > 0:
            time.sleep(delay)
        current = now()
        if current.date() != day:
            raise RuntimeError("Stale clock run")
        trading = is_trading_day(day)
        with open(os.environ["GITHUB_OUTPUT"],"a",encoding="utf8") as f:
            print("trading="+str(trading).lower(),file=f)
        # Exactly one successor per date, including weekends. No immediate retry loops.
        try:
            dispatch("paper_clock.yml",mode="next",day=str(day+timedelta(days=1)))
        finally:
            if trading and current.hour < 15:
                dispatch("trading_bot.yml",verify_only="false")
    elif day == now().date() and is_trading_day(day):
        if phase == "afternoon":
            dispatch("trading_bot.yml",verify_only="false")
        elif phase == "close":
            try:
                dispatch("paper_health.yml",closing_report="true")
            finally:
                dispatch("reconcile.yml")


if __name__ == "__main__":
    run(sys.argv[1],date.fromisoformat(os.environ["TARGET_DAY"]),os.getenv("CLOCK_MODE"))
