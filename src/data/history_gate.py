"""Pace Angel history reads independent of live depth, login and messaging."""
import random
import threading
import time


class HistoryThrottle(ConnectionError):
    pass


def limited(value):
    text = str(value).lower()
    return any(s in text for s in ("exceeding access rate", "rate limit", "too many requests",
                                   "rate_limit", "http 429", "status code: 429")) or str(value) == "429"


class HistoryGate:
    """A single history lane per process. Failed calls also consume the budget."""
    def __init__(self, clock=time.monotonic, sleep=time.sleep):
        self.clock, self.sleep = clock, sleep
        self.lock = threading.Lock()
        self.next_at = 0.
        self.interval = 1.05
        self.streak = self.throttles = self.calls = 0

    def read(self, fetch, params, attempts=2, deadline=None):
        with self.lock:
            for _ in range(attempts):
                if deadline is not None and max(self.clock(), self.next_at) >= deadline:
                    raise TimeoutError("candle deadline")
                delay = self.next_at - self.clock()
                if delay > 0:
                    self.sleep(delay)
                if deadline is not None and self.clock() >= deadline:
                    raise TimeoutError("candle deadline")
                self.calls += 1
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
                self.throttles += 1
                self.streak = min(3, self.streak+1)
                cooldown = 3 * 2**(self.streak-1) + random.uniform(.25, 1.25)
                self.next_at = self.clock() + cooldown
                print(f"[History] throttled · cooldown {cooldown:.1f}s · total {self.throttles}/{self.calls}")
            raise HistoryThrottle("history unavailable after backoff")


history = HistoryGate()
