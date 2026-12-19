"""Audit Final E entry gates independently against a local NF-OP minute archive.
Run from repo root with the trusted NF-OP scratch directory as argument.
Uses real previously prepared candidates. Never accesses broker or journals.
"""
from pathlib import Path
import sys
import datetime as dt
import numpy as np
import pandas as pd
from tempfile import TemporaryDirectory
import json

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from src.final_e import initial, FinalE

def check(folder):
    sys.path.append(str(folder))
    import period_engine as pe
    expected = pd.read_csv(folder/'E_final/trades.csv').query('rule==12265')
    for c in pe.cases:
        events = {}
        for x in pe.get("Pause",c):
            events.setdefault(x.a,[]).append(x)
        pnl = np.zeros(pe.N*375)
        losses = {}
        got = []
        live = {}
        seen = set()
        last = -1
        with TemporaryDirectory() as tmp:
            f = Path(tmp)/"risk.json"
            f.write_text(json.dumps(initial()))
            risk = FinalE(f)
            risk.save = lambda: None
            total = 0.
            for day,daystr in enumerate(pe.cal.day):
                now = dt.datetime.fromisoformat(daystr+"T09:15")
                risk.roll(now.date())
                for m in range(375):
                    k = day*375 + m
                    if k in events:
                        for r,x in list(live.items()):
                            if x.b < k:
                                del live[r]
                                if r in ("P2","P3"):
                                    last=max(last,x.b//375)
                        for x in events[k]:
                            if x.r in live or (day,x.r) in seen or risk.reason():
                                continue
                            if x.r=="P2" and (last==day or (day,"P3") in seen):
                                continue
                            live[x.r]=x
                            seen.add((day,x.r))
                            got.append((pe.stamp(k),x.r,x.contract))
                            pnl[x.keys]+=x.diff
                            losses.setdefault(x.b,[]).append(x)
                    if m==0 or pnl[k] or k in losses:
                        at = now+dt.timedelta(minutes=m)
                        total+=pnl[k]
                        risk.observe(at,0,total,[(str(x.id),at,x.net) for x in losses.get(k,[])])
        want = list(expected[expected.case==c][["entry","role","contract"]].itertuples(index=False,name=None))
        diff=set(want)^set(got)
        print(c,len(got),len(want),round(total,2),len(diff),sorted(diff)[:4])
        assert not diff and len(got)==len(want)
        assert abs(total-expected[expected.case==c].net.sum())<.01

if __name__=="__main__":
    check(Path(sys.argv[1]).resolve())
