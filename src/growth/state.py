"""Validate both Growth ledgers before the shared paper owner starts."""
import math
import json
from pathlib import Path
from . import model as gm

PATH = Path("data/growth.json")


def initial():
    return dict(version=gm.VERSION,growth=gm.book(),shadow=gm.book(True),seen=[],alerts=[])


def load(path=PATH):
    state = json.loads(path.read_bytes())
    if state["version"]!=gm.VERSION:
        raise ValueError("unexpected ledger")
    for key in ("growth","shadow"):
        b = state[key]
        if not math.isfinite(b["balance"]) or any(not math.isfinite(r["net"]) for r in b["history"]) or b["shadow"]!=(key=="shadow") or abs(b["balance"]-gm.BASE-sum(r["net"] for r in b["history"]))>.001:
            raise ValueError("ledger reconciliation failed")
        if any(s not in gm.SLOTS or not math.isfinite(p["reserved"]) or p["reserved"]<=0 or p["strategy"]!=s or not p["token"].isdigit() for s,p in b["positions"].items()):
            raise ValueError("position reconciliation failed")
    return state
