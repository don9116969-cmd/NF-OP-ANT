"""Independent, date-limited checks for the GitHub paper jobs. No broker credentials."""
from datetime import date, datetime
import json
import base64
import os
import time

from src import cloud_health as health
from src.paper_clock import dispatch
from src.utils.market_calendar import is_trading_day

TIMES = {"opening":"09:19","bank":"15:19","start":"09:03","morning":"10:20","standby":"12:48","handover":"13:07",
         "afternoon":"13:20","swings":"15:06","report":"16:30"}


def progress(phase, marker, runs, now):
    owner = marker.get("owner")
    run = next((r for r in runs if f"{r['id']}-{r['run_attempt']}" == owner),None)
    if not run:
        return "No current scanner owner.",True
    statuses = health.github("commits/"+run["head_sha"]+"/statuses?per_page=30")
    row = next((s for s in statuses if s["context"]=="paper/scanner/"+owner),None)
    if not row:
        return "No scanner heartbeat from the recorded owner.",True
    stamp, counts, result = row["description"].split(" ",2)
    if stamp == "-" or not 0 <= (now-datetime.fromisoformat(stamp)).total_seconds() < 150:
        return "Scanner heartbeat is stale.",True
    counts,_,additional=counts.partition("~")
    books = counts.split("|")
    text = f"Last completed poll {stamp[11:19]} IST · clean checks P1/P2/P3/P4"
    deficient = []
    for label,values in zip(("🟢 Final E","🅱️ Pause"),books):
        text += f"\n{label} · {values}"
        p1,p2,p3,p4 = map(int,values.split("/"))
        if ((phase=="morning" and p4 < 2) or (phase=="afternoon" and p1 < 1)
                or (phase=="swings" and (p1 < 6 or not p2 or not p3))):
            deficient.append(label)
    if phase in ("opening","bank"):
        if "_F1_" not in additional or (phase=="bank" and not additional.startswith("Growth_13/13_")):
            deficient.append("F1 / Growth")
    if row["state"] != "success" or result != "ok":
        return text+"\n⚠️ Review "+result, "scanner stale" in result
    if deficient:
        return text+"\n⚠️ Expected decisions missing or flagged for "+", ".join(deficient)+". Review the scan archive.",False
    if len(books)==1:
        return (f"✅ Scanner · {stamp[11:16]} IST\n"
                f"🔎 P1 {p1}   P2 {p2}   P3 {p3}   P4 {p4}\n"
                "🟢 Feed & Telegram online"+("\n"+additional.replace("_"," ") if additional else "")),False
    return text+" Scanner, quotes and Telegram polling confirmed.",False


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
    if phase in ("start","opening","morning"):
        if slot == "morning":
            return "Morning paper process running. Check the opening feed report for live quotes.",False
        return "Morning startup unconfirmed.",True
    if phase == "standby" and slot == "morning":
        if active - {owner}:
            return "Morning process running. Afternoon process started, awaiting fresh depth.",False
        return "Morning process running. Afternoon standby missing.",True
    if slot == "afternoon":
        if marker.get("previous"):
            count_a = len(marker.get("orders",[]))
            if "other_positions" in marker:
                count=marker["other_positions"]
                return f"🔄 Transfer · P1–4 {count_a} · Growth {count['growth']} · F1 {count['f1']}.",False
            if "shadow_orders" not in marker:
                return f"🔄 Final E Transfer recorded · {count_a} open positions.",False
            count_b = len(marker["shadow_orders"]) if "shadow_orders" in marker else "unverified"
            return f"Transfer recorded · open positions 🅰️ {count_a} · 🅱️ {count_b}.",False
        return "Afternoon process running. Normal handover unconfirmed. Review coverage.",False
    if slot == "morning" and active - {owner}:
        return "Handover delayed. Morning still owns the journal, standby running.",False
    return "Afternoon coverage unconfirmed.",True


def notify(message):
    """Retry just the status notification, never the runner dispatch."""
    for attempt in range(3):
        try:
            return health.telegram(message)
        except RuntimeError:
            if attempt == 2:
                raise
            print("Telegram status unconfirmed. Retrying notification only.")
            time.sleep(3 * (attempt + 1))


def check(phase):
    if phase == "report":
        if os.getenv("FULL_WATCH")=="true":
            # Independent of the short scheduled digest, include every decision.
            full = health.final_report(health.day_runs(),strict=True)
            print(full)
            if not health.report_delivered():
                health.telegram(health.closing_message(full))
            return
        if health.report_delivered():
            print("Closing audit workflow already succeeded")
            return
        # Use the current checkout and both archives, even if the normal clock failed.
        health.telegram(health.closing_message(health.final_report(health.day_runs())))
        print("Backup closing audit accepted by Telegram")
        return
    # The workflow checkout may predate the transfer by several minutes.
    runs = health.day_runs()
    active = executing(runs)
    marker = {}
    if active:
        raw = health.github("contents/data/paper_shift.json?ref=main")
        marker = json.loads(base64.b64decode(raw["content"]))
    message, recover = inspect(phase,active,marker)
    if phase not in ("start","standby") and not recover:
        detail,recover = progress(phase,marker,runs,health.now_ist())
        transfer_issue = phase=="handover" and any(word in message for word in ("delayed","unconfirmed"))
        message = (message+" " if phase=="handover" else "")+detail
        if not recover and not transfer_issue and detail.startswith("✅ Scanner"):
            print("[watch]",message)
            return
    elif not recover:
        print("[watch]",message)
        return
    if recover:
        # A spare waits behind the current job in its serialized lane. It cannot
        # claim a still-running owner's positions. A clean checkout retries on failure.
        dispatch("trading_bot.yml",verify_only="false")
        message += " Requested a backup paper runner."
    badge = "⚠️" if recover else "🔄" if phase in ("handover","standby") else "📡"
    notify(f"{badge} NF-OP-ANT · PAPER · {health.now_ist():%H:%M} IST\n{message}")


def main():
    day = date.fromisoformat(os.environ["TARGET_DAY"])
    phase = os.environ["PHASE"]
    if not is_trading_day(day):
        raise RuntimeError("Not a trading day")
    if phase == "verify":
        health.telegram()
        health.github("commits/main/statuses?per_page=1")
        health.report_delivered()
        health.final_report(health.day_runs(),strict=True)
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
                                {"start":"09:19","opening":"10:20","bank":"15:30","morning":"12:23","standby":"13:07","handover":"13:20",
                                 "afternoon":"15:00","swings":"15:15"}[phase]):
        raise RuntimeError("Stale paper check")
    try:
        check(phase)
    except Exception:
        notify(f"🚨 NF-OP-ANT · PAPER · {phase} audit failed. Check GitHub Actions. Coverage unverified.")
        raise


if __name__ == "__main__":
    main()
