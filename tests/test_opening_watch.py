import json
import os
import unittest
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch
from src import cloud_health as health
from src.data.paper_depth import MarketDepth, Depth


class OpeningWatch(unittest.TestCase):
    def test_shared_put_and_short_future(self):
        now=datetime(2026,12,31,9,15,1)
        root=Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(health,"DATA",root))
        self.enterContext(patch.dict(os.environ,NFOP_SESSION="morning",NFOP_NINE="1"))
        put=dict(symbol="PE",contract=dict(token="17"),entry_order=dict(filled_qty=65))
        (root/"active_positions.json").write_text(json.dumps(dict(p2=put,p3=put)))
        fut=dict(symbol="FUT",direction="SHORT",contract=dict(token="18"),lots=1,lot_size=65)
        (root/"hybrid_position.json").write_text(json.dumps(dict(f1=fut)))
        (root/"growth.json").write_text(json.dumps({k:dict(positions={}) for k in ("growth","shadow")}))
        d=MarketDepth(Mock(),live=True)
        d.connected.set()
        m=health.FeedMonitor(d)
        for qty in (65,130):
            d.latest["17"]=Depth("17",now,((80,qty),),((81,65),),"WS")
            d.latest["18"]=Depth("18",now,((100,130),),((101,65),),"WS")
            m.check_positions(now)
        for key in ("P2 PE","P3 PE"):
            self.assertEqual(m.stats["held_books"][key],dict(samples=2,fresh=1))
        self.assertEqual(m.stats["held_books"]["F1 FUT"]["fresh"],2)
        report=" ".join(health.opening_evidence(m.stats,None))
        for key in ("P2 PE","P3 PE","F1 FUT"):
            self.assertIn(key,report)

    def test_backup_throttle_reporting(self):
        s=dict(day="2026-12-31",primary=True,minutes=["09:15"],books=1,reconnects=0,
               angel=dict(active=False,auth=True,reads=2,errors=3,throttles=2))
        self.assertIn("3 failed attempts incl. 2 throttles"," ".join(health.backup_report([("morning",s)],s["day"])))
