"""Load balancer: decides WHICH worker / backend gets the next request.

One class, used in two places:
  * crawlers.run_balanced  picks a worker THREAD for each URL
  * lb_proxy.py            picks a backend SERVER for each HTTP request

Policies:
  round_robin   0,1,2,...,0,1,2     fair by COUNT, blind to slow workers
  random        uniform random      baseline
  least_loaded  fewest in-flight    ("least connections" in nginx)
  p2c           power of two choices: sample 2 at random, take the less loaded.
                Almost as good as least_loaded, but needs no global view (scales better).
  ewma          lowest (in-flight + 1) x average response time. Learns which workers
                are slow, so it also works when requests are equal but servers are not.

Health: `eject(w, secs)` takes a worker out of rotation for a while (circuit breaker).
If EVERY worker is ejected we ignore the ejection rather than refuse all work.
"""
import random
import threading
import time

POLICIES = ("round_robin", "random", "least_loaded", "p2c", "ewma")
EWMA_ALPHA = 0.3        # weight of the newest sample in the moving average
EWMA_START_MS = 1.0     # optimistic start: untried workers look fast, so each gets tried once


class LoadBalancer:
    def __init__(self, n_workers, policy="least_loaded"):
        if policy not in POLICIES:
            raise ValueError(f"unknown policy {policy!r}, use one of {POLICIES}")
        self.policy, self.n = policy, n_workers
        self.inflight = [0] * n_workers
        self.latency = [EWMA_START_MS] * n_workers     # moving average, ms
        self.down_until = [0.0] * n_workers            # monotonic time; 0 = healthy
        self._next, self._lock = 0, threading.Lock()   # dispatcher + workers share the counters

    def pick(self):
        """Choose a worker for the next request and count it as busy."""
        with self._lock:
            now = time.monotonic()
            ok = [i for i in range(self.n) if self.down_until[i] <= now] or list(range(self.n))
            if self.policy == "round_robin":
                w = ok[self._next % len(ok)]
                self._next += 1
            elif self.policy == "random":
                w = random.choice(ok)
            elif self.policy == "p2c":
                w = min(random.sample(ok, min(2, len(ok))), key=self.inflight.__getitem__)
            elif self.policy == "ewma":
                w = min(ok, key=lambda i: (self.inflight[i] + 1) * self.latency[i])
            else:  # least_loaded: min() keeps the first minimum, so ties go to the lowest id
                w = min(ok, key=self.inflight.__getitem__)
            self.inflight[w] += 1
            return w

    def done(self, w, ms=None):
        """Worker `w` finished. Pass the response time `ms` of a SUCCESSFUL request to teach ewma."""
        with self._lock:
            self.inflight[w] -= 1
            if ms is not None:
                self.latency[w] += EWMA_ALPHA * (ms - self.latency[w])

    def eject(self, w, secs):
        """Circuit breaker: stop sending to `w` for `secs` seconds."""
        with self._lock:
            self.down_until[w] = time.monotonic() + secs
