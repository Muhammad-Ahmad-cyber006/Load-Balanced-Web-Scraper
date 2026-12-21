"""Benchmark harness: runs every experiment against the local test server and stores
all results in SQLite (see db.py / the ERD).

HOW THIS FILE IS ORGANISED
    1. DEFAULTS            one dict with every setting and its default value
    2. server control      start_server / build_urls
    3. Sampler             background thread that measures CPU and memory
    4. execute / metrics   run one configuration and compute speedup, efficiency, ...
    5. exp_* functions     the 14 experiments. Each one only YIELDS configs (dicts that
                           override a few DEFAULTS); it never runs anything itself
    6. main                loops over experiments -> configs -> run_once

Adding an experiment = write one `exp_xxx(s)` generator. It appears automatically in
`--list` and in the web app's drop-down (EXPERIMENTS is built from the function names).

    python bench.py --list
    python bench.py --experiments scaling,skew --scale 0.5
    python bench.py --experiments all --quick
"""
import argparse
import atexit
import importlib.util
import multiprocessing
import os
import json
import socket
import subprocess
import sys
import threading
import time
import urllib.request

import psutil

import db
from crawlers import run_async, run_balanced, run_multiprocess, run_sequential, run_threaded

DEFAULTS = dict(
    approach="threads", workers=8, strategy="queue", n_urls=160, latency_ms=40, dist="fixed",
    size_kb=4, fail_rate=0.0, slow_pct=0, slow_mult=1, slow_first=0, bw_kbps=0, poison=0,
    cpu_rounds=0, retries=2, timeout=5.0, backoff=0.05, parse_in=None, blocking_ms=0,
    queue_size=0, start_method=None, uvloop=False, crash_worker=None, crash_after=None,
    requeue=False, pool_workers=None, backend_mults=None)
WORKLOAD_KEYS = ("n_urls", "latency_ms", "dist", "size_kb", "fail_rate", "slow_pct", "slow_mult",
                 "slow_first", "bw_kbps", "poison", "cpu_rounds", "retries")
OPT_KEYS = ("timeout", "retries", "backoff", "cpu_rounds", "blocking_ms", "queue_size",
            "start_method", "uvloop", "crash_worker", "crash_after", "requeue", "pool_workers")
CORES = os.cpu_count() or 1
SERVER_PIDS = set()  # test server, backends and balancer proxy: infrastructure, not measured


# ---------------------------------------------------------------- server control
def free_port():
    """Ask the operating system for a port nobody (and no Windows rule) is using."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))      # port 0 = "give me any free port"
        return s.getsockname()[1]


def start_server(port, script="server.py", *extra):
    """Start server.py (or lb_proxy.py) in a child process and wait until it accepts connections."""
    proc = subprocess.Popen([sys.executable, os.path.join(os.path.dirname(__file__), script),
                             "--port", str(port), *map(str, extra)])
    SERVER_PIDS.add(proc.pid)
    atexit.register(proc.terminate)
    for _ in range(100):
        if proc.poll() is not None:   # the server already exited: port refused or code error
            raise RuntimeError(f"test server could not start on port {port}. Try: python bench.py --port 0")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return proc
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("test server did not start")


class Cluster:
    """N backend servers (speed = backend_mults, None = dead port) + the lb_proxy in front."""

    def __init__(self, cfg):
        self.procs, ports = [], []
        for mult in cfg["backend_mults"]:
            ports.append(free_port())
            if mult is not None:      # None = nothing listens there: tests failover
                self.procs.append(start_server(ports[-1], "server.py", "--lat-mult", mult))
        self.proxy_port = free_port()
        self.procs.append(start_server(self.proxy_port, "lb_proxy.py", "--backends",
                                       ",".join(map(str, ports)), "--policy", cfg["strategy"]))

    def stats(self):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.proxy_port}/lb/stats", timeout=5) as r:
            return json.load(r)

    def stop(self):
        for p in self.procs:
            p.terminate()
            p.wait()                  # reap it: a zombie child would still count in later CPU totals
            SERVER_PIDS.discard(p.pid)


def build_urls(cfg, port):
    q = (f"lat={cfg['latency_ms']}&dist={cfg['dist']}&size={cfg['size_kb']}&fail={cfg['fail_rate']}"
         f"&slow_pct={cfg['slow_pct']}&slow_mult={cfg['slow_mult']}&slow_first={cfg['slow_first']}"
         f"&bw={cfg['bw_kbps']}&poison={cfg['poison']}")
    return [f"http://127.0.0.1:{port}/page/{i}?{q}" for i in range(cfg["n_urls"])]


# --------------------------------------------------------------- resource sampler
class Sampler(threading.Thread):
    """Samples RSS + CPU time of this process and all its children every 50 ms."""

    def __init__(self):
        super().__init__(daemon=True)
        self.stop_evt, self.me = threading.Event(), psutil.Process()
        self.cpu, self.peak = {}, 0
        self.base_rss = self.me.memory_info().rss
        t = self.me.cpu_times()
        self.base_cpu = t.user + t.system

    def sample(self):
        try:
            procs = [self.me] + self.me.children(recursive=True)
        except psutil.Error:
            return
        rss = 0
        for p in procs:
            if p.pid in SERVER_PIDS:
                continue
            try:
                rss += p.memory_info().rss
                t = p.cpu_times()
                self.cpu[p.pid] = t.user + t.system
            except psutil.Error:
                pass
        self.peak = max(self.peak, rss)

    def run(self):
        while not self.stop_evt.wait(0.05):
            self.sample()

    def finish(self):
        self.stop_evt.set()
        self.join()
        self.sample()
        cpu = sum(v for k, v in self.cpu.items() if k != self.me.pid)
        cpu += self.cpu.get(self.me.pid, self.base_cpu) - self.base_cpu
        return cpu, max(0.0, (self.peak - self.base_rss) / 1e6)


# --------------------------------------------------------------------- execution
def execute(cfg, urls):
    opts = {k: cfg[k] for k in OPT_KEYS}
    a, w, strat = cfg["approach"], cfg["workers"], cfg["strategy"]
    if a == "sequential":
        return run_sequential(urls, opts)
    if a == "threads":
        return run_threaded(urls, w, opts, strat)
    if a == "processes":
        return run_multiprocess(urls, w, opts, strat)
    if a == "proxy":         # crawl THROUGH the lb_proxy cluster (urls already point at it)
        return run_async(urls, w, {**opts, "parse_in": "loop"})
    if a == "balanced":      # strategy = round_robin | least_loaded | random (balancer.py)
        return run_balanced(urls, w, opts, strat)
    if a == "asyncio":
        return run_async(urls, w, {**opts, "parse_in": cfg["parse_in"] or "loop"})
    if a == "hybrid":
        return run_async(urls, w, {**opts, "parse_in": "process",
                                   "pool_workers": cfg["pool_workers"] or CORES})
    raise ValueError(a)


_baselines = {}


def baseline_time(cfg, port, full):
    """Sequential time for the same workload. By default estimated from 40 evenly
    spaced URLs (scaled up) so sweeps stay fast; --full-baseline runs all of them."""
    sig = tuple(cfg[k] for k in WORKLOAD_KEYS)
    if sig not in _baselines:
        base = {**cfg, "approach": "sequential", "workers": 1}
        urls = build_urls(base, port)
        sample = urls if (full or len(urls) <= 40) else urls[::len(urls) // 40][:40]
        t0 = time.time()
        run_sequential(sample, {k: base[k] for k in OPT_KEYS})
        _baselines[sig] = (time.time() - t0) * len(urls) / len(sample)
    return _baselines[sig]


def imbalance(results, workers):
    busy = {}
    for r in results:
        busy[r["worker"]] = busy.get(r["worker"], 0.0) + (r["t_end"] - r["t_start"])
    if not busy:
        return 1.0
    mean = sum(busy.values()) / max(workers, len(busy))
    return max(busy.values()) / mean if mean else 1.0


def run_once(conn, experiment, cfg, port, full_baseline):
    """Run ONE configuration end to end: build URLs, start the sampler, run the crawler,
    compute the metrics, save everything to SQLite, print one summary line."""
    cluster = Cluster(cfg) if cfg["approach"] == "proxy" else None
    urls = build_urls(cfg, cluster.proxy_port if cluster else port)
    sampler = Sampler()
    sampler.start()
    started, error, results = time.time(), None, []
    try:
        results = execute(cfg, urls)
    except BaseException as e:  # e.g. "can't start new thread" at the breaking point
        error = f"{type(e).__name__}: {e}"
    ended = time.time()
    cpu, mem = sampler.finish()
    lb_stats = None
    if cluster:                       # per-backend request counts, then shut the cluster down
        lb_stats = cluster.stats()
        cluster.stop()
    total = ended - started
    metrics = None
    if error is None:
        ok = sum(r["ok"] for r in results)
        correct = sum(1 for r in results
                      if r["ok"] and r["title"] == f"Page {r['url'].split('/page/')[1].split('?')[0]}")
        w = 1 if cfg["approach"] == "sequential" else cfg["workers"]
        if cfg["approach"] == "sequential":
            # a real sequential run replaces the estimated baseline for this workload
            _baselines[tuple(cfg[k] for k in WORKLOAD_KEYS)] = total
            speedup = 1.0
        else:
            speedup = baseline_time(cfg, port, full_baseline) / total
        metrics = dict(total_time=total, speedup=speedup, efficiency=speedup / w,
                       throughput=ok / total, cpu_pct=100 * cpu / total, mem_mb=mem,
                       imbalance=imbalance(results, w), ok=ok, failed=len(results) - ok,
                       lost=len(urls) - len(results), correct=correct)
    cfg_store = {**cfg, "python": sys.version.split()[0], "cores": CORES,
                 "gil_enabled": getattr(sys, "_is_gil_enabled", lambda: True)(),
                 "lb_stats": lb_stats}
    db.save_run(conn, experiment, cfg_store, started, ended, results, metrics, error)
    tag = f"{cfg['approach']:<10} w={cfg['workers']:<5} {cfg['strategy']:<10}"
    if lb_stats:
        tag += f" hits={lb_stats['hits']} fails={lb_stats['fails']}"
    if error:
        print(f"  {tag} FAILED: {error}")
    else:
        m = metrics
        print(f"  {tag} {m['total_time']:7.2f}s  speedup {m['speedup']:6.2f}  "
              f"thr {m['throughput']:8.1f}/s  ok {m['ok']}/{len(urls)}  lost {m['lost']}  "
              f"cpu {m['cpu_pct']:5.0f}%  mem {m['mem_mb']:6.1f}MB")
    time.sleep(0.3)


# ------------------------------------------------------------------- experiments
def N(base, s):
    return max(20, int(base * s))


def exp_scaling(s):
    """I/O-bound scaling: speedup / efficiency vs workers (Amdahl + Karp-Flatt)."""
    b = dict(n_urls=N(160, s), latency_ms=40)
    yield {**b, "approach": "sequential", "workers": 1}
    for a in ("threads", "processes", "asyncio"):
        for w in (1, 2, 4, 8, 16, 32, 64):
            yield {**b, "approach": a, "workers": w}


def exp_latency(s):
    """Latency 0 ms -> 200 ms: when does waiting stop mattering?"""
    for lat in (0, 1, 5, 20, 50, 200):
        for a in ("threads", "processes", "asyncio"):
            yield dict(approach=a, workers=16, latency_ms=lat, n_urls=N(120, s))


def exp_cpu(s):
    """CPU work per page: find the crossover where multiprocessing beats threads/asyncio."""
    for rounds in (0, 2000, 20000, 100000, 300000):
        base = dict(n_urls=N(100, s), latency_ms=20, cpu_rounds=rounds)
        yield {**base, "approach": "threads", "workers": 16}
        yield {**base, "approach": "asyncio", "workers": 16}
        yield {**base, "approach": "processes", "workers": max(4, CORES)}
        yield {**base, "approach": "hybrid", "workers": 16}


def exp_gil(s):
    """Pure CPU work, 1..8 workers. Run again under a free-threaded build (python3.13t)."""
    base = dict(n_urls=N(80, s), latency_ms=0, cpu_rounds=100000)
    for a in ("threads", "processes"):
        for w in (1, 2, 4, 8):
            yield {**base, "approach": a, "workers": w}


def exp_skew(s):
    """Skewed workload: static chunks vs round-robin vs shared queue."""
    n = N(200, s)
    cases = {"random-slow": dict(slow_pct=10, slow_mult=40),
             "clustered-slow": dict(slow_first=max(1, n // 10), slow_mult=40)}
    for name, extra in cases.items():
        for strat in ("static", "roundrobin", "queue"):
            yield dict(approach="threads", workers=8, strategy=strat, latency_ms=20,
                       n_urls=n, case=name, **extra)


def exp_balancer(s):
    """The 5 balancer policies (balancer.py) on worker threads vs the plain shared queue, under skew."""
    n = N(200, s)
    cases = {"random-slow": dict(slow_pct=10, slow_mult=40),
             "clustered-slow": dict(slow_first=max(1, n // 10), slow_mult=40)}
    for name, extra in cases.items():
        for pol in ("round_robin", "random", "least_loaded", "p2c", "ewma"):
            yield dict(approach="balanced", workers=8, strategy=pol, latency_ms=20,
                       n_urls=n, case=name, **extra)
        yield dict(approach="threads", workers=8, strategy="queue", latency_ms=20,
                   n_urls=n, case=name, **extra)


def exp_proxy(s):
    """Real HTTP load balancer (lb_proxy.py) in front of 4 backends, one 4x slower, then one dead."""
    n, slow = N(400, s), (1, 1, 1, 4)
    yield dict(approach="asyncio", workers=32, latency_ms=20, n_urls=n, case="1 server direct")
    for pol in ("round_robin", "random", "least_loaded", "p2c", "ewma"):
        yield dict(approach="proxy", workers=32, strategy=pol, latency_ms=20, n_urls=n,
                   backend_mults=slow, case="1 slow backend")
    for pol in ("round_robin", "least_loaded", "ewma"):   # failover: 1 of 4 backends is dead
        yield dict(approach="proxy", workers=32, strategy=pol, latency_ms=20, n_urls=n,
                   backend_mults=(1, 1, 1, None), case="1 dead backend")


def exp_breaking(s):
    """How many threads / coroutines before it stops helping (or crashes)?"""
    n = N(2000, s)
    for w in (8, 32, 128, 512, 1024, 2048, 4096):
        yield dict(approach="threads", workers=w, latency_ms=50, n_urls=n)
    for w in (8, 32, 128, 512, 1024, 2048, 4096, 10000):
        yield dict(approach="asyncio", workers=w, latency_ms=50, n_urls=n)


def exp_oversub(s):
    """More processes than cores on a CPU-bound workload."""
    for w in (1, 2, 4, 8, 16, 32, 64, 128):
        yield dict(approach="processes", workers=w, latency_ms=0, cpu_rounds=50000, n_urls=N(160, s))


def exp_failures(s):
    """Failure rates x retries, plus poison URLs that never succeed."""
    n = N(200, s)
    for retries in (0, 2, 5):
        for fail in (0.0, 0.1, 0.3, 0.5):
            yield dict(approach="threads", workers=16, latency_ms=20, n_urls=n,
                       fail_rate=fail, retries=retries)
        yield dict(approach="threads", workers=16, latency_ms=20, n_urls=n, poison=10, retries=retries)


def exp_crash(s):
    """Kill a worker process mid-run: is the task lost or re-queued?"""
    base = dict(approach="processes", workers=4, latency_ms=30, n_urls=N(200, s))
    yield {**base}
    yield {**base, "crash_worker": 0, "crash_after": 10}
    yield {**base, "crash_worker": 0, "crash_after": 10, "requeue": True}
    yield {**base, "crash_worker": 0, "crash_after": 10, "strategy": "static"}


def exp_blocking(s):
    """A blocking call inside a coroutine freezes the whole event loop."""
    for ms in (0, 5, 20):
        yield dict(approach="asyncio", workers=64, latency_ms=50, n_urls=N(200, s), blocking_ms=ms)
    yield dict(approach="threads", workers=64, latency_ms=50, n_urls=N(200, s))


def exp_pythonopts(s):
    """fork vs spawn start methods, default loop vs uvloop (only the ones this OS / install has)."""
    for sm in ("fork", "spawn"):
        if sm in multiprocessing.get_all_start_methods():     # Windows has no fork
            yield dict(approach="processes", workers=8, latency_ms=20, cpu_rounds=20000,
                       n_urls=N(200, s), start_method=sm)
    for uv in (False, True):
        if uv and not importlib.util.find_spec("uvloop"):     # uvloop does not exist on Windows
            continue
        yield dict(approach="asyncio", workers=256, latency_ms=10, n_urls=N(2000, s), uvloop=uv)


def exp_size(s):
    """Page size 1 KB -> 4 MB."""
    for kb in (1, 64, 1024, 4096):
        for a, w in (("threads", 16), ("asyncio", 16), ("processes", 8)):
            yield dict(approach=a, workers=w, latency_ms=10, size_kb=kb, n_urls=N(60, s))


# ------------------------------------------------------------ machine limits
# Rough memory cost of one worker, used to stop a run from swapping a small machine to death.
PROC_MB, THREAD_MB, CORO_MB = 60, 0.5, 0.05     # python.exe + aiohttp import ~40-60 MB; thread stack; one aiohttp connection
USE_FRACTION = 0.6                              # never plan to use more than this share of the FREE memory


def limits():
    """Largest number of processes / threads / coroutines this machine can run safely right now."""
    free_mb = psutil.virtual_memory().available / 2**20
    cores = os.cpu_count() or 1
    procs = min(61 if sys.platform == "win32" else 256,         # ProcessPoolExecutor refuses more than 61 on Windows
                max(2, int(free_mb * USE_FRACTION / PROC_MB)))
    return dict(free_mb=free_mb, cores=cores, procs=procs,
                threads=max(64, min(4096, int(free_mb * USE_FRACTION / THREAD_MB))),
                coros=max(256, min(10000, int(free_mb * USE_FRACTION / CORO_MB))))


def skip_reason(cfg, lim):
    """Why this configuration would not fit in memory (None = fine to run)."""
    a, w = cfg["approach"], cfg["workers"]
    need = {"processes": ("procs", w), "threads": ("threads", w), "balanced": ("threads", w),
            "asyncio": ("coros", w), "hybrid": ("coros", w)}.get(a)
    checks = [need] if need else []
    if a == "hybrid" or cfg["parse_in"] == "process":
        checks.append(("procs", cfg["pool_workers"] or lim["cores"]))
    for kind, n in checks:
        if n > lim[kind]:
            return f"needs {n} {kind}, this machine has room for {lim[kind]}"
    return None


EXPERIMENTS = {k[4:]: v for k, v in globals().items() if k.startswith("exp_")}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--experiments", default="scaling")
    ap.add_argument("--scale", type=float, default=1.0, help="multiplies the number of URLs")
    ap.add_argument("--quick", action="store_true", help="same as --scale 0.25")
    ap.add_argument("--db", default="results/experiments.db")
    ap.add_argument("--port", type=int, default=0, help="test server port (0 = pick a free one)")
    ap.add_argument("--full-baseline", action="store_true")
    ap.add_argument("--append", action="store_true",
                    help="keep older runs of the same experiment (default: a re-run replaces them)")
    ap.add_argument("--list", action="store_true")
    a = ap.parse_args()
    if a.list:
        for k, f in EXPERIMENTS.items():
            print(f"{k:12} {f.__doc__}")
        return
    names = list(EXPERIMENTS) if a.experiments == "all" else a.experiments.split(",")
    os.makedirs(os.path.dirname(a.db) or ".", exist_ok=True)
    conn = db.connect(a.db)
    scale = 0.25 if a.quick else a.scale
    if a.port == 0:
        a.port = free_port()
    start_server(a.port)
    lim = limits()
    print(f"machine: {lim['cores']} logical cores, {lim['free_mb'] / 1024:.1f} GB RAM free -> "
          f"room for {lim['procs']} processes, {lim['threads']} threads, {lim['coros']} coroutines "
          f"(close browsers etc. before a run to raise this)")
    skipped = 0
    for name in names:
        print(f"== {name}: {EXPERIMENTS[name].__doc__}")
        if not a.append:
            db.delete_experiment(conn, name)
        for ov in EXPERIMENTS[name](scale):
            cfg = {**DEFAULTS, **ov}
            why = skip_reason(cfg, lim)
            if why:
                skipped += 1
                print(f"  skipped {cfg['approach']} w={cfg['workers']}: {why}")
                continue
            run_once(conn, name, cfg, a.port, a.full_baseline)
    print(f"done -> {a.db}" + (f"  ({skipped} runs skipped: not enough free memory)" if skipped else ""))


if __name__ == "__main__":
    main()
