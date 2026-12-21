"""lb_proxy.py: a real HTTP reverse-proxy load balancer (a tiny nginx / HAProxy).

    client --GET /page/7--> [ lb_proxy :9000 ] --policy--> backend :8001 | :8002 | :8003

    python server.py --port 8001 &  python server.py --port 8002 --lat-mult 4 &
    python lb_proxy.py --port 9000 --backends 8001,8002 --policy ewma
    curl http://127.0.0.1:9000/page/1?lat=20      # goes through the balancer
    curl http://127.0.0.1:9000/lb/stats           # requests per backend, failures, ejections

What it does
  1. picks a backend with the chosen policy (balancer.py)
  2. forwards the GET and returns the backend's answer unchanged (a 500 from a backend is the
     backend's answer, so it is passed through, not retried)
  3. FAILOVER: connection refused / reset / timeout -> try another backend (max 3 tries)
  4. CIRCUIT BREAKER: 3 failures in a row -> backend is ejected for EJECT_SECS, then tried
     again automatically (passive health check, no probe traffic)
"""
import argparse
import asyncio
import time

import aiohttp
from aiohttp import web

from balancer import POLICIES, LoadBalancer

MAX_TRIES = 3       # one request tries at most this many different picks
FAIL_STREAK = 3     # consecutive failures before a backend is ejected
EJECT_SECS = 2.0    # how long an ejected backend sits out


def make_app(ports, policy, timeout=10.0):
    lb = LoadBalancer(len(ports), policy)
    hits, fails, streak = [0] * len(ports), [0] * len(ports), [0] * len(ports)

    async def on_start(app):
        # limit=0: no client-side connection cap, the BACKENDS decide how much they can take
        app["session"] = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0),
                                               timeout=aiohttp.ClientTimeout(total=timeout))

    async def on_stop(app):
        await app["session"].close()

    async def proxy(request):
        last = None
        for _ in range(MAX_TRIES):
            w = lb.pick()
            t0 = time.perf_counter()
            try:
                async with request.app["session"].get(f"http://127.0.0.1:{ports[w]}{request.path_qs}") as r:
                    body = await r.read()
                    ctype = r.headers.get("Content-Type", "text/html")
                    status = r.status
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                lb.done(w)                       # failed: do NOT teach ewma a bogus latency
                fails[w] += 1
                streak[w] += 1
                if streak[w] >= FAIL_STREAK:
                    lb.eject(w, EJECT_SECS)
                    streak[w] = 0
                last = e
                continue                         # failover: pick again
            lb.done(w, (time.perf_counter() - t0) * 1000)
            hits[w] += 1
            streak[w] = 0
            return web.Response(body=body, status=status, headers={"Content-Type": ctype})
        return web.Response(status=502, text=f"all tries failed: {type(last).__name__}")

    async def stats(_):
        return web.json_response({"policy": policy, "ports": ports, "hits": hits, "fails": fails,
                                  "latency_ms": [round(x, 1) for x in lb.latency]})

    app = web.Application()
    app.on_startup.append(on_start)
    app.on_cleanup.append(on_stop)
    app.add_routes([web.get("/lb/stats", stats), web.get("/{tail:.*}", proxy)])
    return app


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--backends", required=True, help="comma separated backend ports, e.g. 8001,8002")
    ap.add_argument("--policy", default="least_loaded", choices=POLICIES)
    a = ap.parse_args()
    web.run_app(make_app([int(p) for p in a.backends.split(",")], a.policy),
                host=a.host, port=a.port, backlog=8192, access_log=None, print=None)
