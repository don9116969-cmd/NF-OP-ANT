"""Offline tests of the live paper-only path, including depth, timing and recovery."""
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import pandas as pd
import live_paper_trader as live
from config import config, option_charges
from src.data.paper_depth import Depth, IST, MarketDepth
from src.paper_execution import PaperBroker
from src.utils import journal_manager as journal


class PaperDepthTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(tmp.name)
        Path("data").mkdir()
        self.enterContext(patch.multiple(journal, DATA_DIR="data", TRADE_JOURNAL_CSV="data/trade_journal.csv",
                                         TRADE_JOURNAL_MD="data/trade_journal.md",
                                        ACTIVE_POSITIONS_JSON="data/active_positions.json",
                                        FUTURES_JOURNAL_CSV="data/futures_journal.csv",
                                        FUTURES_STATE_JSON="data/futures_state.json",
                                        LEDGER_CSV="data/ledger.csv"))
        self.enterContext(patch.dict(os.environ, {"STOP_PAPER":"0"}))
        self.now = datetime(2026, 12, 11, 15, 0, 2)
        self.api = Mock()
        self.depth = Mock()
        self.depth.snapshot.side_effect = self.quote
        self.broker = PaperBroker(self.depth, lambda: self.now, self.advance)
        self.pos = dict(slot_key="p3", entry_time="2026-12-11 15:00:00", entry_p=80.,
                        signal_time="14:59:00", expiry_date="2026-12-22", symbol="TEST",
                        opt_type="CE", strike=25000, strategy_name=config.P3_STRATEGY_NAME,
                        instrument_type="OPT_SWING", max_hold_days=3, trail_armed=False,
                        contract=dict(token="42", lotsize=65, symbol="TEST", exch_seg="NFO"))

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)

    def quote(self, token, after, fallback=True):
        return Depth(token, self.now, ((80,65),), ((80.1,65),), "WS")

    def buy(self, cash=38000):
        return self.broker.execute(self.pos, "BUY", 80., free_cash=cash)

    def test_ws_snap_and_rest_have_equivalent_price_units(self):
        packet = bytearray(379)
        packet[:4] = bytes([3,2])+b"42"
        struct.pack_into("<q", packet, 35, int(self.now.replace(tzinfo=IST).timestamp()*1000))
        struct.pack_into("<hqqh",packet,147,1,65,8000,1)
        struct.pack_into("<hqqh",packet,247,0,65,8010,1)
        q = Depth.packet(packet)
        q.validate(self.now)
        self.assertEqual((q.token,q.timestamp,q.asks,q.bids),("42",self.now,((80.1,65),),((80,65),)))
        row = dict(exchFeedTime="11-Dec-2026 15:00:02", symbolToken="42", exchange="NFO",
                   depth=dict(buy=[dict(price=80,quantity=65)],sell=[dict(price=80.1,quantity=65)]))
        self.api.getMarketData.return_value={"data":{"fetched":[row]}}
        with patch("threading.Condition.wait_for",return_value=False):
            fallback = MarketDepth(self.api).snapshot("42",self.now)
        self.assertEqual((fallback.bids,fallback.asks),(q.bids,q.asks))

    def test_fail_closed(self):
        for quote in [None,Depth("42",self.now-timedelta(seconds=5),((80,65),),((81,65),),"WS"),
                      Depth("41",self.now+timedelta(seconds=1),((80,65),),((81,65),),"WS")]:
            self.depth.snapshot.side_effect=None
            self.depth.snapshot.return_value=quote
            self.assertIsNone(self.buy())
        for ask,qty in [(79,65),(81,60),(100,65),(float("nan"),65)]:
            self.depth.snapshot.side_effect=lambda token,after:Depth(token,self.now,((80,65),),((ask,qty),),"WS")
            self.assertIsNone(self.buy())
        self.depth.snapshot.side_effect=self.quote
        self.assertIsNone(self.buy(5200))
        self.advance(70)
        self.assertIsNone(self.buy())
        with patch.object(config,"ALLOW_REAL_ORDERS",True):
            with self.assertRaises(RuntimeError):
                self.buy()
        with patch.object(config,"TRADING_MODE","LIVE"):
            with self.assertRaises(RuntimeError):
                live.LivePaperTrader()

    def test_one_lot_vwap_and_measured_delay(self):
        self.depth.snapshot.side_effect=lambda t,a:Depth(t,self.now,((80,65),),((80.1,20),(80.2,45)),"WS")
        result=self.buy()
        self.assertAlmostEqual(result["price"],(20*80.1+45*80.2)/65)
        self.assertEqual(result["filled_qty"],65)
        self.assertEqual(result["latency_ms"],200)
        self.assertEqual(result["signal_to_fill_ms"],2200)

    def test_live_signal_exit_restart_and_journal(self):
        self.enterContext(patch.object(live,"get_ist_now",side_effect=lambda:self.now))
        for name in ("send_trade_entry_alert","send_trade_exit_alert","refresh_markdown_journal","git_sync_push"):
            self.enterContext(patch.object(live,name,return_value=True))
        self.enterContext(patch.object(live,"evaluate_p3_entry",return_value=self.pos))
        trader=live.LivePaperTrader("portfolio")
        trader.smart_api=self.api
        trader.broker=self.broker
        trader.init_today_state(self.now.date())
        trader.process_live_portfolio_pillar("p3",pd.DataFrame({"close":[25000]}),self.now.date(),self.now,25000)
        self.assertTrue(live.evaluate_p3_entry.call_args.kwargs["signal_only"])
        self.assertEqual(trader.daily_trade_count["p3"],1)
        pos=trader.active_positions["p3"]
        self.assertEqual(pos["entry_p"],80.1)
        self.assertEqual(pos["sl_p"],round(80.1*.76,2))
        self.assertEqual(pos["entry_time"],"2026-12-11 15:00:02.200000")
        self.assertTrue(Path("data/active_positions.json").exists())
        self.advance(60)
        Path("data/STOP_PAPER").touch()
        self.assertIsNone(self.buy())
        self.depth.snapshot.side_effect=lambda token,after,fallback=True:None if fallback else Depth(token,self.now,((60,65),),((61,65),),"WS")
        trader._check_depth_exit("p3",pos,self.now)
        self.assertIn("pending_exit",pos)
        self.assertFalse(Path("data/trade_journal.csv").exists())
        self.advance(10)
        recovered=live.LivePaperTrader("portfolio")
        recovered.broker=self.broker
        recovered.init_today_state(self.now.date())
        self.assertEqual(recovered.p3_entered_today_date,self.now.date())
        self.depth.snapshot.side_effect=lambda token,after:Depth(token,self.now,((59,65),),((60,65),),"WS")
        restored=recovered.active_positions["p3"]
        recovered._check_depth_exit("p3",restored,self.now)
        self.assertIsNone(recovered.active_positions["p3"])
        record=restored["closed_record"]
        journal.log_trade_to_journal(record["date"],config.P3_STRATEGY_NAME,record)
        rows=pd.read_csv("data/trade_journal.csv")
        self.assertEqual(len(rows),1)
        self.assertEqual(rows.exit_p.item(),59)
        self.assertEqual(rows.net_pnl.item(),round((59-80.1)*65-option_charges(80.1*65,59*65,record["date"]),2))
        self.assertEqual(rows.quoted_net_pnl.item(),rows.net_pnl.item())
        self.assertLess(rows.pessimistic_net_pnl.item(),rows.net_pnl.item())
        self.assertEqual(json.loads(Path("data/active_positions.json").read_text()),{})
        self.api.placeOrder.assert_not_called()


    def test_signal_does_not_need_the_next_open(self):
        spot = pd.DataFrame(dict(timestamp=pd.date_range("2026-12-11 09:15", periods=345, freq="min"),
                                 open=24900., high=25005., low=24890., close=25000.))
        opt = pd.DataFrame([dict(timestamp=pd.Timestamp("2026-12-11 14:59"),open=80.,high=81.,
                                 low=79.,close=80.,volume=75,oi=11000)])
        contract = dict(self.pos["contract"], expiry_date=datetime(2026,12,22).date(), lotsize=75)
        with patch("src.data.real_option_feed.get_real_only_candle_feed",
                   return_value=(opt,"TEST","fixture",contract)):
            def signal(at):
                return live.evaluate_p3_entry(self.api,spot,self.now.date(),at,signal_only=True)
            self.assertIsNone(signal(self.now-timedelta(seconds=3)))
            self.assertEqual(signal(self.now)["entry_p"],80.)
            contract["lotsize"]=76
            self.assertIsNone(signal(self.now))
            contract["lotsize"]=75
            opt["volume"]=74
            self.assertIsNone(signal(self.now))

    def test_expiry_timeout_and_late_book_do_not_fill(self):
        self.pos["expiry_date"]="2026-12-10"
        self.assertIsNone(self.buy())
        self.pos["expiry_date"]="2026-12-22"
        def delayed(token,after):
            self.advance(5)
            return self.quote(token,after)
        self.depth.snapshot.side_effect=delayed
        self.assertIsNone(self.buy())
        self.assertEqual(json.loads(Path("data/paper_orders.jsonl").read_text().splitlines()[-1])["reason"],
                         "order timeout")
        self.assertIsNone(self.broker.execute(self.pos,"BUY",float("nan"),free_cash=38000))

    def test_time_exit_without_trigger_quote_has_no_invented_reference(self):
        entry=self.buy()
        live.apply_entry(self.pos,entry)
        self.pos["pending_exit"]=dict(reason="Time/Expiry Exit",reference=None,triggered_at=self.now.isoformat())
        self.advance(5)
        order=self.broker.execute(self.pos,"SELL",None)
        self.assertEqual(order["signal_to_fill_ms"],5200)
        self.assertEqual(order["price"],80)
        self.assertIsNone(order["adverse_bps"])
        record=live.close_record(self.pos,order)
        self.assertIsNone(record["model_net_pnl"])
        self.assertLess(record["net_pnl"],0)

    def test_cloud_login_failure_stops_before_alerts(self):
        trader = live.LivePaperTrader("portfolio")
        with patch.object(trader, "connect_angel_one", return_value=False), patch.object(live, "retry_pending_alerts") as alerts:
            with self.assertRaisesRegex(RuntimeError, "requires authenticated"):
                trader.run()
            alerts.assert_not_called()
        with patch.dict(os.environ, {"ALLOW_REAL_ORDERS": "1"}):
            with self.assertRaises(RuntimeError):
                live.LivePaperTrader("portfolio")

    def test_resubscribe_on_connection_loss(self):
        import websocket
        depth=MarketDepth(self.api)
        depth.subscribe(["42","not-a-token"])
        a,b=Mock(),Mock()
        a.recv.return_value=""
        def finish():
            self.assertTrue(depth.connected.is_set())
            depth.stop.set()
            return ""
        b.recv.side_effect=finish
        with patch.object(websocket,"create_connection",side_effect=[a,b]), patch.object(depth.stop,"wait"):
            depth._stream({})
        self.assertFalse(depth.connected.is_set())
        for socket in (a,b):
            socket.close.assert_called_once()
            request=json.loads(socket.send.call_args.args[0])
            self.assertEqual(request["params"]["tokenList"],[{"exchangeType":2,"tokens":["42"]}])
