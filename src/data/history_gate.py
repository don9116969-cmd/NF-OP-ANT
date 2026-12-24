"""Pace Angel history reads independent of live depth, login and messaging."""
from collections import Counter
from contextlib import contextmanager
from contextvars import ContextVar
from itertools import count
import random
import threading
import time


class HistoryThrottle(ConnectionError):
    pass


def limited(value):
    text = str(value).lower()
    return any(s in text for s in ("exceeding access rate", "rate limit", "too many requests",
                                   "rate_limit", "http 429", "status code: 429")) or str(value) == "429"


_task = ContextVar("history_task",default=("scan",1))


@contextmanager
def purpose(name, priority=1):
    key = _task.set((name,priority))
    try:
        yield
    finally:
        _task.reset(key)


class HistoryGate:
    """A single history lane per process. Failed calls also consume the budget."""
    def __init__(self, clock=time.monotonic, sleep=time.sleep):
        self.clock, self.sleep = clock, sleep
        self.lock = threading.Lock()
        self.waiting = set()
        self.sequence = count()
        self.busy = False
        self.sources = Counter()
        self.denied = Counter()
        self.next_at = 0.
        self.interval = 1.05
        self.streak = self.throttles = self.calls = 0

    def report(self):
        with self.lock:
            return dict(reads=self.calls, throttles=self.throttles,
                        by_task=dict(self.sources), throttled_by_task=dict(self.denied))

    @contextmanager
    def reserve(self, deadline):
        # Keep the broker cooldown global. Never park a held-position read
        # behind a sleeper, and expire queued work even if another call hangs.
        name,priority = _task.get()
        ticket = priority,next(self.sequence)
        with self.lock:
            self.waiting.add(ticket)
        owner = False
        try:
            while True:
                with self.lock:
                    now = self.clock()
                    if deadline is not None and max(now,self.next_at)>=deadline:
                        raise TimeoutError("candle deadline")
                    if not self.busy and ticket==min(self.waiting) and now>=self.next_at:
                        self.busy = owner = True
                        self.calls += 1
                        self.sources[name] += 1
                        break
                    delay = max(.02,self.next_at-now) if not self.busy else .05
                    if deadline is not None:
                        delay = min(delay,deadline-now)
                self.sleep(delay)
            yield name
        finally:
            with self.lock:
                self.waiting.discard(ticket)
                if owner:
                    self.busy = False

    def read(self, fetch, params, attempts=2, deadline=None):
        for _ in range(attempts):
            with self.reserve(deadline) as name:
                try:
                    response = fetch(params)
                    blocked = (isinstance(response, dict) and not response.get("status")
                               and any(limited(response.get(k)) for k in ("message", "errorcode", "statusCode")))
                except Exception as exc:
                    if not limited(exc) and getattr(getattr(exc,"response",None),"status_code",None) != 429:
                        raise
                    blocked = True
                finally:
                    self.next_at = self.clock() + self.interval
                if not blocked:
                    self.interval = max(1.05, self.interval-.10)
                    self.streak = 0
                    return response
                # Back off across callers too. A successful spot request should
                # not immediately send futures back to the minimum spacing.
                self.interval = min(3., self.interval+.55)
                with self.lock:
                    self.throttles += 1
                    self.denied[name] += 1
                self.streak = min(3, self.streak+1)
                cooldown = 3 * 2**(self.streak-1) + random.uniform(.25, 1.25)
                self.next_at = self.clock() + cooldown
                print(f"[History] throttled · cooldown {cooldown:.1f}s · total {self.throttles}/{self.calls}")
        raise HistoryThrottle("history unavailable after backoff")


history = HistoryGate()
