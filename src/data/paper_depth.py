"""Read-only Snap Quote readers. Final E never requests REST depth."""
from contextlib import closing
import os
from collections import deque
import json
import math
import struct
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from config import config
from src.data.stream_minutes import SPOT, StreamMinutes

IST = timezone(timedelta(hours=5, minutes=30))


def ist_now():
    return datetime.now(IST).replace(tzinfo=None)


@dataclass(frozen=True)
class Depth:
    token: str
    timestamp: datetime
    bids: tuple
    asks: tuple
    source: str

    def validate(self, now):
        age = (now - self.timestamp).total_seconds()
        if not 0 <= age <= config.PAPER_QUOTE_MAX_SECONDS or self.timestamp.date() != now.date():
            raise ValueError("stale or future quote")
        if not self.bids or not self.asks or self.bids[0][0] >= self.asks[0][0]:
            raise ValueError("empty or crossed book")
        for levels in (self.bids, self.asks):
            if any(not math.isfinite(p) or p <= 0 or size <= 0 for p, size in levels):
                raise ValueError("invalid depth")
            if len({p for p, _ in levels}) != len(levels):
                raise ValueError("duplicate price levels")

    @classmethod
    def packet(cls, packet):
        # SmartAPI Streaming 2.0 NFO Snap Quote. Prices are integer paise.
        if len(packet) < 347 or packet[:2] != bytes((3, 2)):
            raise ValueError("unexpected packet")
        token = packet[2:27].split(b"\0", 1)[0].decode("ascii")
        millis = struct.unpack_from("<q", packet, 35)[0]
        timestamp = datetime.fromtimestamp(millis / 1000, IST).replace(tzinfo=None)
        bids, asks = [], []
        for offset in range(147, 347, 20):
            flag, size, price, _ = struct.unpack_from("<hqqh", packet, offset)
            if flag in (0, 1) and size and price:
                (bids if flag == 1 else asks).append((price / 100, size))
        return cls(token, timestamp, tuple(sorted(bids, reverse=True)), tuple(sorted(asks)), "WS")

    @classmethod
    def full(cls, row):
        def levels(side):
            result = [(float(x["price"]), int(x["quantity"])) for x in row["depth"][side]
                      if int(x["quantity"]) and float(x["price"])]
            return tuple(sorted(result, reverse=side == "buy"))
        stamp = datetime.strptime(row["exchFeedTime"], "%d-%b-%Y %H:%M:%S")
        return cls(str(row["symbolToken"]), stamp, levels("buy"), levels("sell"), "FULL")


class MarketDepth:
    def __init__(self, api, *, live=False):
        self.growth_minutes = None
        if live and os.getenv("NFOP_NINE")=="1":
            from src.growth.stream_minutes import StreamMinutes as GrowthMinutes
            self.growth_minutes=GrowthMinutes(snap_units=True)
        self.archive = None
        if live and os.getenv("NFOP_ARCHIVE_HELD")=="1":
            from .held_evidence import HeldEvidence
            self.archive = HeldEvidence()
        self.live = live
        self.minutes = StreamMinutes(live=live)
        self.fetch = None if live else api.getMarketData
        self.tokens = set()
        self.latest = {}
        self.transfer = {}
        self.reserve_opens = {}
        self.trades = {}
        self.boundaries = {}
        self.condition = threading.Condition()
        self.stop = threading.Event()
        self.connected = threading.Event()
        self.rest_at = 0.
        self.socket = None
        self.readers = {}
        self.last_packet = {}
        self.priority = set()
        self.scan_tokens = set()
        self.scan_counts = {}
        self.switches = 0

    def start(self, api_key, client, jwt, feed):
        headers = {"Authorization": jwt, "x-api-key": api_key, "x-client-code": client, "x-feed-token": feed}
        for lane in range(2 if self.live else 1):
            threading.Thread(target=self._stream,args=(headers,lane),daemon=True,
                             name=f"paper-depth-{lane}").start()

    def close(self):
        self.stop.set()
        with self.condition:
            sockets = list(self.readers.values())
        for socket in sockets:
            socket.close()
        if self.archive:
            self.archive.close()
            try:
                from pathlib import Path
                with self.minutes.lock:
                    quiet = {k:[t.isoformat() for t in sorted(times)] for k,times in
                             self.minutes.inactive_minutes.items()
                             if k in self.transfer and k not in self.minutes.rejected}
                Path("data/held_inactive.json").write_text(json.dumps(quiet), encoding="utf8")
            except OSError:
                print("[Held] Inactive-minute evidence unavailable")

    def subscribe(self, tokens):
        with self.condition:
            self.tokens.update(str(t) for t in tokens if str(t).isdigit())

    def watch_priority(self, token):
        with self.condition:
            self.tokens.add(str(token))
            self.priority.add(str(token))

    def prepare_scan(self, tokens, group):
        # The backup socket only adds subscriptions. Cap the whole shift,
        # mirror primary tokens only, and never displace exit subscriptions.
        limit = {"intraday":48,"swing":32,"nifty":20,"bank":20}[group]
        with self.condition:
            for token in tokens:
                if self.scan_counts.get(group,0)>=limit:
                    break
                if token in self.tokens and token not in self.scan_tokens:
                    self.scan_tokens.add(token)
                    self.scan_counts[group] = self.scan_counts.get(group,0)+1

    def desired(self, lane):
        # Keep a lightweight independent index and held-contract lane.
        # If the primary disconnects, promote it to the full universe.
        if lane and 0 in self.readers:
            return self.priority.union(self.transfer,self.scan_tokens)
        return self.tokens

    def watch_transfer(self, tokens):
        with self.condition:
            self.tokens.update(tokens)
            self.transfer = {t:self.transfer.get(t,deque(maxlen=16384)) for t in tokens}

    def track_open(self, token):
        """Retain brief crossings while REST, Telegram or checkpoint I/O is busy."""
        with self.condition:
            self.tokens.add(str(token))
            self.transfer.setdefault(str(token), deque(maxlen=16384))

    def transfer_ticks(self, token):
        with self.condition:
            return list(self.transfer.get(token,()))

    def since(self, token, cursor):
        # Do not consume another position's copy when two slots hold one contract.
        ticks = []
        with self.condition:
            for stamp,bid in reversed(self.transfer.get(token,())):
                # Independent readers can deliver distinct bids with the same
                # exchange millisecond. Exit intent is idempotent until filled.
                if stamp < cursor:
                    break
                ticks.append((stamp,bid))
        return reversed(ticks)

    def boundary_price(self, token, end):
        """Require a trade at the minute end and a subsequent tick that confirms its boundary.

        The post-boundary packet is only a continuity check. Its price is never used.
        """
        boundary = end + timedelta(minutes=1)
        with self.condition:
            pair = self.boundaries.get(str(token))
        if not pair:
            return None
        before, after = pair
        stamp, price, trade, volume = before[:4]
        if (not boundary-timedelta(seconds=2) <= stamp < boundary <= after[0] < boundary+timedelta(seconds=3)
                or not end <= trade <= stamp or not 0 < volume <= after[3] or price <= 0):
            return None
        # If the first next-minute snapshot still refers to a prior trade it must agree.
        if after[2] < boundary and (after[2] != trade or after[1] != price or after[3] != volume):
            return None
        return price

    def confirmed_close(self,token,end):
        boundary = end + timedelta(minutes=1)
        with self.condition:
            pair = self.boundaries.get(str(token))
            if not pair:
                return None
            before,after = pair
            if (boundary-timedelta(seconds=2) <= before[0] < boundary <= after[0] < boundary+timedelta(seconds=3)
                    and end <= before[2] <= before[0] and before[1:4] == after[1:4]):
                return before[1]
        return None

    def confirmed_volume(self, token, end, close):
        """Independent cumulative units when the WS minute failed to seal."""
        boundary = end + timedelta(minutes=1)
        with self.condition:
            pair = self.boundaries.get(str(token))
            if not pair:
                return None
            before, after = pair
            # The same last trade on both sides proves the pre-boundary total.
            if (boundary-timedelta(seconds=2) <= before[0] < boundary <= after[0] < boundary+timedelta(seconds=3)
                    and end <= before[2] <= before[0] and before[1:4] == after[1:4]
                    and before[3] > 0 and abs(before[1]-close)<.001):
                return before[3]
        return None

    def signal_oi(self, token, end):
        bar = self.minutes.signal(str(token),end)
        if bar and bar[5] is not None:
            return bar[5]
        with self.condition:
            pair = self.boundaries.get(str(token))
            if pair and len(pair[0]) >= 5 and end <= pair[0][0] < end + timedelta(minutes=1):
                return pair[0][4]
        return None

    def observe_trade(self, packet, quote):
        price = struct.unpack_from("<q",packet,43)[0]/100
        volume = struct.unpack_from("<q",packet,67)[0]
        raw = struct.unpack_from("<q",packet,123)[0]
        if raw <= 0 or price <= 0 or volume <= 0:
            return
        try:
            trade = datetime.fromtimestamp(raw/1000 if raw > 10**11 else raw,IST).replace(tzinfo=None)
        except (OverflowError,ValueError,OSError):
            return
        sample = (quote.timestamp,price,trade,volume,struct.unpack_from("<q",packet,131)[0])
        prev = self.trades.get(quote.token)
        if prev and prev[0].replace(second=0,microsecond=0) < quote.timestamp.replace(second=0,microsecond=0):
            self.boundaries[quote.token] = (prev,sample)
        self.trades[quote.token] = sample


    @staticmethod
    def recovery_action(now, subscribed, spot_age, depth_age):
        if not 555 <= now.hour*60+now.minute < 930:
            return None
        # Silence before the bell isn't a market-hours outage.
        elapsed = (now-now.replace(hour=9,minute=15,second=0,microsecond=0)).total_seconds()
        depth_age,spot_age = min(depth_age,elapsed),min(spot_age,elapsed)
        if subscribed and depth_age > 25:
            return "reconnect"
        if spot_age > 45:
            return "spot"
        return None

    @staticmethod
    def backup_window(now):
        # Reserve a connection for the overlapping afternoon process.
        m = now.hour*60+now.minute
        return 553 <= m < 774 or 795 <= m < 930

    def accept_packet(self, token, lane, stamp, data):
        # One exchange-time sequence per instrument. Accept distinct same-time
        # packets on the selected socket, never replay an older backup tick.
        prev = self.last_packet.get(token)
        if prev:
            old, reader, raw = prev
            if stamp < old or (stamp == old and (lane != reader or raw == data)):
                return False
            if lane != reader:
                # A newer backup print may be the only observation of a stop.
                # Do not suppress it simply because the primary is connected.
                if reader in self.readers and stamp-old < 1000:
                    self.last_packet[token] = stamp,reader,data
                    return True
                self.switches += 1
        self.last_packet[token] = stamp,lane,data
        return True

    def disconnect(self, lane):
        with self.condition:
            self.readers.pop(lane,None)
            if lane == 0:
                self.socket = None
            if not self.readers:
                self.connected.clear()
                self.latest.clear()
                self.minutes.reset()
                if self.growth_minutes:self.growth_minutes.reset()
                self.last_packet.clear()
                self.trades.clear()
                self.reserve_opens.clear()
                self.boundaries.clear()

    def _stream(self, headers, lane=0):
        import websocket
        while not self.stop.is_set():
            if lane and not self.backup_window(ist_now()):
                self.stop.wait(5)
                continue
            try:
                with closing(websocket.create_connection("wss://smartapisocket.angelone.in/smart-stream",
                                                 header=headers, timeout=8)) as ws:
                    if not lane:
                        self.socket = ws
                    ws.settimeout(.25)
                    spot_request = json.dumps({"correlationID":"niftyspot","action":1,
                                      "params":{"mode":1,"tokenList":[{"exchangeType":1,"tokens":([SPOT,"99926009"] if self.growth_minutes else [SPOT])}]}})
                    ws.send(spot_request)
                    last_bank = last_spot = last_book = time.monotonic()
                    with self.condition:
                        self.readers[lane] = ws
                        self.connected.set()
                    subscribed = set()
                    next_subscription = 0.
                    heartbeat = received = time.monotonic()
                    while not self.stop.is_set():
                        if lane and not self.backup_window(ist_now()):
                            break
                        new = None
                        if time.monotonic() >= next_subscription:
                            next_subscription = time.monotonic()+.1
                            with self.condition:
                                new = self.desired(lane) - subscribed
                        if new:
                            ws.send(json.dumps({"correlationID": "paperdepth", "action": 1,
                                                "params": {"mode": 3, "tokenList": [
                                                    {"exchangeType": 2, "tokens": sorted(new)}]}}))
                            if not subscribed:
                                last_book = time.monotonic()
                            subscribed.update(new)
                        # Pong or index traffic cannot establish that derivatives are flowing.
                        tick = time.monotonic()
                        action = self.recovery_action(ist_now(),bool(subscribed),tick-last_spot,tick-last_book)
                        if action == "reconnect":
                            print("[PAPER] NFO depth stalled. Reconnecting.")
                            break
                        if self.growth_minutes and tick-last_bank>45 and 555<=ist_now().hour*60+ist_now().minute<930:
                            ws.send(spot_request)
                            last_bank=tick
                        if action == "spot":
                            ws.send(spot_request)
                            last_spot = tick
                            print("[PAPER] Refreshing silent spot subscription.")
                        if time.monotonic() - heartbeat >= 9:
                            ws.send("ping")
                            heartbeat = time.monotonic()
                        if time.monotonic() - received > 25:
                            break
                        try:
                            data = ws.recv()
                        except websocket.WebSocketTimeoutException:
                            continue
                        if not data:
                            break
                        received = time.monotonic()
                        if isinstance(data, bytes):
                            try:
                                if self.live:
                                    if len(data) < 51:
                                        continue
                                    token = data[2:27].split(bytes(1),1)[0].decode("ascii")
                                    stamp = struct.unpack_from("<q",data,35)[0]
                                    now = ist_now()
                                    local = datetime.fromtimestamp(stamp/1000,IST)
                                    if not 555 <= local.hour*60+local.minute < 930:
                                        continue
                                    if not 0 <= now.replace(tzinfo=IST).timestamp()*1000-stamp <= 3000:
                                        continue
                                    if token == SPOT and data[:2] == bytes((1,1)):
                                        last_spot = received
                                    elif self.growth_minutes and token=="99926009" and data[:2]==bytes((1,1)):
                                        last_bank=received
                                    elif token in subscribed and data[:2] == bytes((3,2)) and len(data)>=347:
                                        last_book = received
                                    else:
                                        continue
                                    with self.condition:
                                        if not self.accept_packet(token,lane,stamp,data):
                                            continue
                                        reader=getattr(self,"upstox",None)
                                        if reader and reader.reserve and reader.reserve.active:
                                            ts=local.replace(tzinfo=None)
                                            minute=ts.replace(second=0,microsecond=0)
                                            if (token==SPOT or token in self.priority) and (ts-minute).total_seconds()<=5:
                                                price=struct.unpack_from("<q",data,43)[0]/100
                                                trade=ts
                                                if token!=SPOT:
                                                    raw=struct.unpack_from("<q",data,123)[0]
                                                    trade=datetime.fromtimestamp(raw/1000 if raw>10**11 else raw,IST).replace(tzinfo=None)
                                                if price>0 and minute<=trade<=ts and self.reserve_opens.get(token,(None,))[0]!=minute:
                                                    self.reserve_opens[token]=(minute,price)
                                        if self.growth_minutes:
                                            self.growth_minutes.packet(data,now,IST)
                                            if token=="99926009":continue
                                        accepted = self.minutes.packet(data,now,IST)
                                else:
                                    accepted = self.minutes.packet(data,ist_now(),IST)
                                if data[:2] == bytes((1,1)):
                                    if accepted == SPOT:
                                        last_spot = time.monotonic()
                                    continue
                                if self.live and len(data) < 347:
                                    continue
                                quote = Depth.packet(data)
                                quote.validate(ist_now())
                                if self.live and (quote.timestamp.hour,quote.timestamp.minute) < (9,15):
                                    continue
                            except (ValueError, OverflowError, OSError, struct.error):
                                continue
                            if quote.token in subscribed:
                                last_book = time.monotonic()
                                with self.condition:
                                    prev = self.latest.get(quote.token)
                                    if not prev or quote.timestamp >= prev.timestamp:
                                        self.observe_trade(data, quote)
                                        if quote.token in self.transfer:
                                            self.transfer[quote.token].append((quote.timestamp,quote.bids[0][0]))
                                        self.latest[quote.token] = quote
                                        if self.archive and (quote.token in self.transfer or quote.token in self.priority):
                                            self.archive.record("Angel", quote, self.trades.get(quote.token))
                                        self.condition.notify_all()
            except Exception as exc:
                print("[PAPER] Depth reconnect:", type(exc).__name__)
            finally:
                self.disconnect(lane)
            self.stop.wait(3)

    def snapshot(self, token, after, fallback=True):
        self.subscribe([token])
        with self.condition:
            def ready():
                return token in self.latest and self.latest[token].timestamp >= after
            if self.live:
                def fresh():
                    return (self.connected.is_set() and ready() and self.latest[token].source == "WS")
                return self.latest[token] if self.condition.wait_for(fresh, 2.5 if fallback else 0) else None
            if ready() or (fallback and self.condition.wait_for(ready, .65)):
                return self.latest[token]
        if not fallback or time.monotonic() - self.rest_at < 1.05:
            return None
        self.rest_at = time.monotonic()
        # FULL data has whole-second timestamps. Request only after the next boundary.
        wait = (after.replace(microsecond=0) + timedelta(seconds=1) - ist_now()).total_seconds()
        if 0 < wait <= 1:
            time.sleep(wait)
        self.rest_at = time.monotonic()
        response = self.fetch("FULL", {"NFO": [token]})
        for row in (response.get("data") or {}).get("fetched", []):
            if str(row.get("symbolToken")) == token and row.get("exchange") == "NFO":
                quote = Depth.full(row)
                # FULL timestamps have only second precision. Require an unambiguously later quote.
                if quote.timestamp >= after:
                    return quote
        return None
