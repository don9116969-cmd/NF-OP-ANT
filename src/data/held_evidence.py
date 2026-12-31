"""Best-effort paper diagnostics. Never block a feed or create a fill."""
import atexit
import json
from queue import Queue, Full
from threading import Thread


class HeldEvidence:
    def __init__(self, path="data/held_depth.jsonl"):
        self.path = path
        self.queue = Queue(maxsize=16384)
        self.lost = 0
        self.closed = False
        self.worker = Thread(target=self.write, daemon=True, name="held-depth-archive")
        try:
            self.worker.start()
        except RuntimeError:
            self.closed = True
            print("[Held] Archive unavailable")
            return
        atexit.register(self.close)

    def record(self, provider, book, trade):
        if self.closed:
            return
        try:
            self.queue.put_nowait((provider, book, trade))
        except Full:
            self.lost += 1
            if self.lost == 1:
                print("[Held] Archive full, evidence incomplete")

    def write(self):
        try:
            with open(self.path, "a", encoding="utf8", buffering=1) as out:
                while True:
                    item = self.queue.get()
                    if item is None:
                        break
                    provider, book, trade = item
                    row = dict(provider=provider, token=book.token, exchange=book.timestamp,
                               bids=book.bids, asks=book.asks, lost=self.lost)
                    if trade and trade[0] == book.timestamp:
                        row.update(ltp=trade[1], trade_time=trade[2], cumulative=trade[3], oi=trade[4])
                    out.write(json.dumps(row, default=str, allow_nan=False, separators=(",",":"))+"\n")
        except (OSError, ValueError, TypeError) as exc:
            print("[Held] Archive incomplete", type(exc).__name__)

    def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            self.queue.put(None, timeout=1)
        except Full:
            print("[Held] Archive drain incomplete")
        self.worker.join(timeout=3)
        if self.worker.is_alive() or self.lost:
            print("[Held] Archive incomplete, dropped", self.lost)
