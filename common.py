"""Shared helpers: HTML parsing, tunable CPU load and the synchronous fetch used by
the sequential, threaded and multiprocessing crawlers.

The one function to understand is `process_url`: fetch -> retry with backoff -> parse.
Everything else here supports it."""
import hashlib
import os
import time
from html.parser import HTMLParser
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

# Never go through an environment proxy: we only talk to the local test server.
_OPENER = build_opener(ProxyHandler({}))


class _LinkParser(HTMLParser):
    """Reads HTML with Python's built-in parser; keeps the <title> text and counts <a> links."""

    def __init__(self):
        super().__init__()
        self.links = 0
        self.title = ""
        self._in_title = False

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.links += 1
        elif tag == "title":
            self._in_title = True

    def handle_endtag(self, tag):
        if tag == "title":
            self._in_title = False

    def handle_data(self, data):
        if self._in_title:
            self.title += data


def cpu_work(rounds):
    """Pure-Python CPU load. Each sha256 call on a 32-byte digest keeps the GIL held,
    so threads cannot run this in parallel (on a normal GIL build)."""
    h = b"seed"
    for _ in range(rounds):
        h = hashlib.sha256(h).digest()
    return h


def parse_page(html, cpu_rounds=0):
    """Extract title and link count, then burn `cpu_rounds` of CPU (the 'heavy parsing')."""
    t0 = time.perf_counter()
    p = _LinkParser()
    p.feed(html)
    if cpu_rounds:
        cpu_work(cpu_rounds)
    return {"title": p.title.strip(), "links": p.links,
            "parse_ms": (time.perf_counter() - t0) * 1000}


def make_result(url, wid, attempts, nbytes, fetch_ms, parsed, t_start):
    ok = bool(attempts) and attempts[-1]["error"] is None and parsed is not None
    return {
        "url": url, "worker": wid, "ok": ok,
        "status": attempts[-1]["status"] if attempts else None,
        "bytes": nbytes, "fetch_ms": fetch_ms,
        "parse_ms": parsed["parse_ms"] if parsed else 0.0,
        "links": parsed["links"] if parsed else 0,
        "title": parsed["title"] if parsed else "",
        "attempts": attempts, "t_start": t_start, "t_end": time.time(),
    }


def process_url(url, wid, opts):
    """Fetch (with retries + exponential backoff) and parse one URL, synchronously."""
    t_start = time.time()
    attempts, body, fetch_ms = [], None, 0.0   # `attempts` keeps one record per try (for the DB)
    for attempt in range(opts["retries"] + 1):  # first try + `retries` extra tries
        a0, status, err = time.time(), None, None
        try:
            with _OPENER.open(Request(url), timeout=opts["timeout"]) as r:
                body = r.read()
                status = r.status
        except HTTPError as e:
            status, err = e.code, f"HTTP {e.code}"
        except Exception as e:  # timeouts, resets, refused connections ...
            err = type(e).__name__
        a1 = time.time()
        attempts.append(dict(worker=wid, pid=os.getpid(), start=a0, end=a1,
                             status=status, error=err))
        if err is None:
            fetch_ms = (a1 - a0) * 1000
            break
        if attempt < opts["retries"]:
            # exponential backoff: wait 0.05s, then 0.1s, then 0.2s ... so a struggling
            # server gets time to recover instead of being hammered
            time.sleep(opts["backoff"] * 2 ** attempt)
    parsed = None
    if body is not None:
        parsed = parse_page(body.decode("utf-8", "replace"), opts["cpu_rounds"])
    return make_result(url, wid, attempts, len(body) if body else 0, fetch_ms, parsed, t_start)


def split_tasks(urls, workers, strategy):
    """Static load balancing: decide every worker's share up front."""
    if strategy == "roundrobin":
        return [urls[i::workers] for i in range(workers)]
    size = -(-len(urls) // workers)  # ceil division: contiguous chunks ("static")
    return [urls[i * size:(i + 1) * size] for i in range(workers)]
