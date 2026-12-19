"""Read-only NFO Snap Quote stream with a rate-limited FULL fallback."""
from contextlib import closing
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
    def __init__(self, api):
        self.minutes = StreamMinutes()
        self.fetch = api.getMarketData
        self.tokens = set()
        self.latest = {}
        self.transfer = {}
        self.trades = {}
        self.boundaries = {}
        self.condition = threading.Condition()
        self.stop = threading.Event()
        self.connected = threading.Event()
        self.rest_at = 0.
        self.socket = None

    def start(self, api_key, client, jwt, feed):
        headers = {"Authorization": jwt, "x-api-key": api_key, "x-client-code": client, "x-feed-token": feed}
        threading.Thread(target=self._stream, args=(headers,), daemon=True, name="paper-depth").start()

    def close(self):
        self.stop.set()
        socket = self.socket
        if socket:
            socket.close()

    def subscribe(self, tokens):
        with self.condition:
            self.tokens.update(str(t) for t in tokens if str(t).isdigit())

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
                if stamp <= cursor:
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
        if subscribed and depth_age > 25:
            return "reconnect"
        if spot_age > 45:
            return "spot"
        return None

    def _stream(self, headers):
        import websocket
        while not self.stop.is_set():
            try:
                with closing(websocket.create_connection("wss://smartapisocket.angelone.in/smart-stream",
                                                 header=headers, timeout=8)) as ws:
                    self.socket = ws
                    ws.settimeout(.25)
                    spot_request = json.dumps({"correlationID":"niftyspot","action":1,
                                      "params":{"mode":1,"tokenList":[{"exchangeType":1,"tokens":[SPOT]}]}})
                    ws.send(spot_request)
                    last_spot = last_book = time.monotonic()
                    self.connected.set()
                    subscribed = set()
                    heartbeat = received = time.monotonic()
                    while not self.stop.is_set():
                        with self.condition:
                            new = self.tokens - subscribed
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
                                accepted = self.minutes.packet(data,ist_now(),IST)
                                if data[:2] == bytes((1,1)):
                                    if accepted == SPOT:
                                        last_spot = time.monotonic()
                                    continue
                                quote = Depth.packet(data)
                                quote.validate(ist_now())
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
                                        self.condition.notify_all()
            except Exception as exc:
                print("[PAPER] Depth reconnect:", type(exc).__name__)
            finally:
                with self.condition:
                    self.minutes.reset()
                    self.trades.clear()
                    self.boundaries.clear()
                self.connected.clear()
                self.socket = None
            self.stop.wait(3)

    def snapshot(self, token, after, fallback=True):
        self.subscribe([token])
        with self.condition:
            def ready():
                return token in self.latest and self.latest[token].timestamp >= after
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
