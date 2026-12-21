"""Synchronization demos for the report.

    python sync_demos.py race       # shared counter without / with a lock
    python sync_demos.py deadlock   # two locks taken in opposite order, then fixed
"""
import sys
import threading
import time


def race(n_threads=8, n_iter=20_000):
    box = {"c": 0}
    lock = threading.Lock()

    def unsafe():
        for _ in range(n_iter):
            tmp = box["c"]  # read
            tmp += 1        # modify
            time.sleep(0)   # yield the GIL here, like a real I/O call would
            box["c"] = tmp  # write  <- another thread may have written in between

    def safe():
        for _ in range(n_iter):
            with lock:
                box["c"] += 1

    for name, fn in (("no lock", unsafe), ("with lock", safe)):
        box["c"] = 0
        ts = [threading.Thread(target=fn) for _ in range(n_threads)]
        t0 = time.time()
        [t.start() for t in ts]
        [t.join() for t in ts]
        expected = n_threads * n_iter
        print(f"{name:10} counter={box['c']:>9} expected={expected:>9} "
              f"lost updates={expected - box['c']:>9} ({time.time() - t0:.2f}s)")


def deadlock():
    a, b = threading.Lock(), threading.Lock()

    def grab(first, second, name, timeout):
        with first:
            time.sleep(0.1)  # make sure both threads hold their first lock
            got = second.acquire(timeout=timeout)
            print(f"  {name}: second lock {'acquired' if got else 'TIMEOUT -> deadlock detected'}")
            if got:
                second.release()

    print("opposite lock order (deadlocks; timeout used so the demo can finish):")
    t1 = threading.Thread(target=grab, args=(a, b, "worker-1", 1.0))
    t2 = threading.Thread(target=grab, args=(b, a, "worker-2", 1.0))
    t1.start(); t2.start(); t1.join(); t2.join()

    print("same lock order for everyone (fixed):")
    t1 = threading.Thread(target=grab, args=(a, b, "worker-1", 1.0))
    t2 = threading.Thread(target=grab, args=(a, b, "worker-2", 1.0))
    t1.start(); t2.start(); t1.join(); t2.join()


if __name__ == "__main__":
    {"race": race, "deadlock": deadlock}[sys.argv[1] if len(sys.argv) > 1 else "race"]()
