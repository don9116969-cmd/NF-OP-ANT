"""Independent, date-limited checks for the GitHub paper jobs. No broker credentials."""
from datetime import date, datetime
import json
import os
import time

from src import cloud_health as health
from src.paper_clock import dispatch
from src.utils.market_calendar import is_trading_day

TIMES = {"start":"09:03","standby":"12:48","handover":"13:07","report":"16:30"}


def executing(runs):
    # A queued backup or a job installing packages is not proof of a running bot.
    active = set()
    for run in runs:
        if run["status"] != "in_progress":
            continue
        jobs = health.github(f"actions/runs/{run['id']}/jobs")["jobs"]
        if any(step["name"] == "Run Nifty Trading Bot" and step["status"] == "in_progress"
               for j in jobs for step in j.get("steps",[])):
            active.add(str(run["id"])+"-"+str(run["run_attempt"]))
    return active


def inspect(phase, active, marker):
    today = marker.get("day") == health.DAY
    owner = marker.get("owner") if today else None
    slot = marker.get("slot") if owner in active else None
    if phase == "start":
        if slot == "morning":
            return "Morning paper process running. Check the opening feed report for live quotes.",False
        return "Morning startup unconfirmed.",True
    if phase == "standby" and slot == "morning":
        if active - {owner}:
            return "Morning process running. Afternoon process started, awaiting fresh depth.",False
        return "Morning process running. Afternoon standby missing.",True
    if slot == "afternoon":
        if marker.get("previous"):
            return (f"Afternoon process running. Transfer recorded for {len(marker.get('orders',[]))} "
                    "positions. Check the takeover message for quote coverage."),False
        return "Afternoon process running. Normal handover unconfirmed. Review coverage.",False
    if slot == "morning" and active - {owner}:
        return "Handover delayed. Morning still owns the journal, standby running.",False
    return "Afternoon coverage unconfirmed.",True


def check(phase):
    if phase == "report":
        if health.report_delivered():
            print("Closing audit workflow already succeeded")
            return
        # Use the current checkout and both archives, even if the normal clock failed.
        health.telegram(health.final_report(health.day_runs()))
        print("Backup closing audit accepted by Telegram")
        return
    path = health.DATA/"paper_shift.json"
    marker = json.loads(path.read_text(encoding="utf8")) if path.exists() else {}
    message, recover = inspect(phase,executing(health.day_runs()),marker)
    if recover:
        dispatch("trading_bot.yml",verify_only="false")
        message += " Requested a backup paper runner. Startup still needs confirmation."
    health.telegram(f"NF-OP-ANT · PAPER · {health.now_ist():%H:%M} IST · {message}")


def main():
    day = date.fromisoformat(os.environ["TARGET_DAY"])
    phase = os.environ["PHASE"]
    if not is_trading_day(day):
        raise RuntimeError("Not a trading day")
    if phase == "verify":
        health.telegram()
        health.report_delivered()
        health.final_report(health.day_runs())
        print("Telegram access, Actions archives and complete report generation verified without sending.")
        return
    now = health.now_ist()
    delay = (datetime.fromisoformat(f"{day} {TIMES[phase]}")-now).total_seconds()
    if delay > 720 or now.date() != day:
        raise RuntimeError("Check timer date or delay")
    if delay > 0:
        time.sleep(delay)
    current = health.now_ist()
    if current.date() != day or (phase != "report" and current.strftime("%H:%M") >=
                                {"start":"12:23","standby":"13:07","handover":"15:15"}[phase]):
        raise RuntimeError("Stale paper check")
    try:
        check(phase)
    except Exception:
        health.telegram(f"NF-OP-ANT · PAPER · {phase} audit failed. Check GitHub Actions. Coverage unverified.")
        raise


if __name__ == "__main__":
    main()
