"""The crawlers: sequential, threaded, multiprocessing, asyncio and the hybrid
(asyncio fetching + process pool parsing).

READING GUIDE (read top to bottom, simplest first)
    run_sequential    1 worker, a plain loop                  -> the baseline
    run_threaded      N threads                               -> overlaps WAITING
    run_multiprocess  N processes + 2 queues                  -> overlaps WAITING and CPU work
    run_async         1 thread, N coroutines                  -> overlaps WAITING, very cheap
    hybrid            run_async with parse_in="process"       -> asyncio fetches, processes parse
    run_balanced      N threads + a LoadBalancer (balancer.py) -> dispatcher picks the worker

All five do the same job per URL (fetch, retry, parse) and return the same kind of result
dict, so the benchmark compares them fairly. `opts` is a plain dict of settings
(timeout, retries, backoff, cpu_rounds, ...) built in bench.py.

Load-balancing strategies for threads / processes:
  queue       shared task queue, free worker pulls the next URL  (dynamic)
  static      contiguous chunk per worker, decided up front
  roundrobin  url i goes to worker i % workers, decided up front
Every function returns a list of result dicts (see common.make_result)."""
import asyncio
import multiprocessing as mp
import os
import queue
import threading
import time
from concurrent.futures import ProcessPoolExecutor

from balancer import LoadBalancer
from common import make_result, parse_page, process_url, split_tasks


# ------------------------------------------------------------------ sequential
def run_sequential(urls, opts):
    # No concurrency at all: finish one URL, then start the next.
    return [process_url(u, "main", opts) for u in urls]


# --------------------------------------------------------------------- threads
def run_threaded(urls, workers, opts, strategy="queue"):
    # `results` is shared by every thread, so appends must be protected by a lock.
    # Without it two threads could write at the same moment (see sync_demos.py).
    results, lock = [], threading.Lock()

    def record(r):
        with lock:  # protects the shared list (see sync_demos.py for what happens without)
            results.append(r)

    if strategy == "queue":
        # DYNAMIC balancing: all URLs go into ONE queue. Any thread that becomes free takes the
        # next URL, so a slow page never leaves the other threads idle.
        q = queue.Queue(maxsize=opts.get("queue_size", 0))  # bounded queue = backpressure

        def worker(wid):
            while True:
                u = q.get()          # blocks until a URL is available
                if u is None:        # "poison pill": the signal that no more work is coming
                    return
                record(process_url(u, f"t{wid}", opts))

        threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(workers)]
        for t in threads:
            t.start()
        for u in urls:
            q.put(u)
        for _ in threads:
            q.put(None)              # one stop signal per thread
    else:
        # STATIC balancing: each thread's share is fixed before anything starts.
        chunks = split_tasks(urls, workers, strategy)

        def worker(wid):
            for u in chunks[wid]:
                record(process_url(u, f"t{wid}", opts))

        threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(workers)]
        for t in threads:
            t.start()
    for t in threads:
        t.join()                     # wait until every thread has finished
    return results


# ------------------------------------------------------------- balanced threads
def run_balanced(urls, workers, opts, policy="least_loaded"):
    """Threads with ONE PRIVATE queue each; a LoadBalancer picks the queue for every URL.
    Policies: round_robin | random | least_loaded | p2c | ewma (see balancer.py)."""
    lb = LoadBalancer(workers, policy)
    queues = [queue.Queue() for _ in range(workers)]
    # Backpressure: at most 1 URL outstanding per worker. Without it the dispatcher would
    # hand out every URL instantly, all workers would look equally loaded, and
    # least_loaded would degrade to round_robin. (2 per worker was tried: a URL then waits
    # behind a slow page on the same worker, and least_loaded got slower.)
    slots = threading.Semaphore(workers)
    results, lock = [], threading.Lock()

    def worker(wid):
        while True:
            u = queues[wid].get()
            if u is None:                      # poison pill: no more work
                return
            t0 = time.perf_counter()
            try:
                r = process_url(u, f"t{wid}", opts)
                with lock:
                    results.append(r)
            finally:                           # always free the slot, or the dispatcher hangs
                lb.done(wid, (time.perf_counter() - t0) * 1000)
                slots.release()

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(workers)]
    for t in threads:
        t.start()
    for u in urls:                             # the dispatcher = this (main) thread
        slots.acquire()
        queues[lb.pick()].put(u)
    for q in queues:
        q.put(None)
    for t in threads:
        t.join()
    return results


# ------------------------------------------------------------------- processes
def _proc_worker(wid, task_q, result_q, opts, chunk, crash_after):
    """Runs INSIDE each worker process. Processes share no memory, so everything the worker
    learns goes back to the main process as a message on `result_q`:
        ("start", wid, url)    "I took this URL"    (lets main notice if I crash)
        ("done",  wid, result) "here is the result"
        ("exit",  wid, None)   "I am finished"
    `crash_after` is only used by the crash experiment to kill this worker on purpose."""
    done = 0
    while True:
        if chunk is not None:
            if not chunk:
                break
            u = chunk.pop(0)
        else:
            u = task_q.get()
            if u is None:
                break
        result_q.put(("start", wid, u))
        if crash_after is not None and done >= crash_after:
            result_q.close()
            result_q.join_thread()  # make sure the 'start' message is delivered first
            os._exit(1)  # simulated crash while holding a task
        result_q.put(("done", wid, process_url(u, f"p{wid}", opts)))
        done += 1
    result_q.put(("exit", wid, None))


def run_multiprocess(urls, workers, opts, strategy="queue"):
    # Main process = coordinator. It starts the workers, feeds task_q, reads result_q and
    # watches for workers that died while holding a URL.
    ctx = mp.get_context(opts.get("start_method")) if opts.get("start_method") else mp
    task_q, result_q = ctx.Queue(), ctx.Queue()
    chunks = None if strategy == "queue" else split_tasks(urls, workers, strategy)
    crash_w, crash_after = opts.get("crash_worker"), opts.get("crash_after")
    procs = [ctx.Process(target=_proc_worker, daemon=True,
                         args=(w, task_q, result_q, opts, chunks[w] if chunks else None,
                               crash_after if w == crash_w else None))
             for w in range(workers)]
    for p in procs:
        p.start()
    if strategy == "queue":
        for u in urls:
            task_q.put(u)
    results, inflight, lost, total = [], {}, 0, len(urls)  # inflight: worker id -> URL it holds
    while len(results) + lost < total:
        try:
            kind, wid, payload = result_q.get(timeout=0.2)
        except queue.Empty:
            for w, p in enumerate(procs):  # did a worker die holding a task?
                if p.exitcode not in (None, 0) and w in inflight:
                    u = inflight.pop(w)
                    if opts.get("requeue") and strategy == "queue":
                        task_q.put(u)  # fault tolerance: give it to someone else
                    else:
                        lost += 1
            if all(p.exitcode is not None for p in procs):
                break
            continue
        if kind == "start":
            inflight[wid] = payload
        elif kind == "done":
            inflight.pop(wid, None)
            results.append(payload)
    if strategy == "queue":
        for _ in procs:
            task_q.put(None)
    for p in procs:
        p.join(timeout=5)
        if p.is_alive():
            p.terminate()
    return results


# --------------------------------------------------------------------- asyncio
async def _arun(urls, concurrency, opts):
    """Asyncio crawler. ONE thread runs an event loop; `concurrency` coroutines share a queue.
    A coroutine that waits for the network (`await`) hands control to the others, so thousands
    of requests can be in flight while only one thread exists.
    parse_in: "loop"    parse right here (blocks the loop if parsing is heavy)
              "thread"  parse in a thread
              "process" parse in a process pool  (= the HYBRID crawler)"""
    import aiohttp
    loop = asyncio.get_running_loop()
    parse_in = opts.get("parse_in", "loop")  # loop | thread | process (= hybrid)
    pool = ProcessPoolExecutor(opts.get("pool_workers") or os.cpu_count()) if parse_in == "process" else None
    q = asyncio.Queue(maxsize=opts.get("queue_size", 0))
    results = []
    conn = aiohttp.TCPConnector(limit=concurrency)
    timeout = aiohttp.ClientTimeout(total=opts["timeout"])

    async with aiohttp.ClientSession(connector=conn, timeout=timeout) as session:
        async def one(url, wid):
            # Same fetch -> retry -> parse logic as common.process_url, but with `await`.
            t_start, attempts, body, fetch_ms = time.time(), [], None, 0.0
            for attempt in range(opts["retries"] + 1):
                a0, status, err = time.time(), None, None
                try:
                    async with session.get(url) as r:
                        status = r.status
                        data = await r.read()
                        if status >= 400:
                            err = f"HTTP {status}"
                        else:
                            body = data
                except Exception as e:
                    err = type(e).__name__
                a1 = time.time()
                attempts.append(dict(worker=wid, pid=os.getpid(), start=a0, end=a1,
                                     status=status, error=err))
                if err is None:
                    fetch_ms = (a1 - a0) * 1000
                    break
                if attempt < opts["retries"]:
                    await asyncio.sleep(opts["backoff"] * 2 ** attempt)
            parsed = None
            if body is not None:
                if opts.get("blocking_ms"):
                    time.sleep(opts["blocking_ms"] / 1000)  # SABOTAGE: blocks the event loop
                text = body.decode("utf-8", "replace")
                if parse_in == "loop":
                    parsed = parse_page(text, opts["cpu_rounds"])
                elif parse_in == "thread":
                    parsed = await loop.run_in_executor(None, parse_page, text, opts["cpu_rounds"])
                else:
                    parsed = await loop.run_in_executor(pool, parse_page, text, opts["cpu_rounds"])
            return make_result(url, wid, attempts, len(body) if body else 0, fetch_ms, parsed, t_start)

        async def worker(wid):
            while True:
                u = await q.get()
                if u is None:
                    return
                results.append(await one(u, f"c{wid}"))

        tasks = [asyncio.create_task(worker(i)) for i in range(concurrency)]
        for u in urls:
            await q.put(u)
        for _ in tasks:
            await q.put(None)
        await asyncio.gather(*tasks)
    if pool:
        pool.shutdown()
    return results


def run_async(urls, concurrency, opts):
    if opts.get("uvloop"):
        import uvloop
        loop = uvloop.new_event_loop()
        try:
            return loop.run_until_complete(_arun(urls, concurrency, opts))
        finally:
            loop.close()
    return asyncio.run(_arun(urls, concurrency, opts))
