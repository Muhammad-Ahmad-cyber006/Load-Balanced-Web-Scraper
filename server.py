"""Local test server: a fully controllable, repeatable 'internet'.

GET /page/<id>?lat=30&dist=fixed&size=4&fail=0.1&slow_pct=5&slow_mult=50 ...

Query knobs (all optional):
  lat        base latency in ms                         (default 0)
  dist       fixed | random | heavy (Pareto tail)       (default fixed)
  size       page size in KB                            (default 4)
  fail       probability a request fails (500 or drop)  (default 0)
  poison     every Nth id ALWAYS fails (poison URLs)    (default 0 = off)
  slow_pct   % of ids whose latency is multiplied       (default 0)
  slow_mult  the multiplier for those ids               (default 1)
  slow_first the first K ids are slow (clustered skew)  (default 0)
  bw         bandwidth limit in KB/s per response       (default 0 = unlimited)
Latency per id is deterministic (seeded by id), so every run sees the same workload.

GET /stats  -> peak concurrent requests seen by the server;  GET /reset clears it.
"""
import argparse
import asyncio
import random

from aiohttp import web

STATE = {"active": 0, "peak": 0, "total": 0}


def build_html(i, size_kb):
    links = "".join(f'<a href="/page/{(i + k) % 100000}">link {k}</a>\n' for k in range(1, 21))
    head = f"<html><head><title>Page {i}</title></head><body><h1>Page {i}</h1>\n{links}"
    pad = max(0, int(size_kb * 1024) - len(head) - 20)
    filler = ("lorem ipsum dolor sit amet " * (pad // 27 + 1))[:pad]
    return head + "<p>" + filler + "</p></body></html>"


async def page(request):
    i = int(request.match_info["id"])
    q = request.query
    lat = float(q.get("lat", 0)) * request.app["lat_mult"]   # per-server slowness (--lat-mult)
    rng = random.Random(i)
    dist = q.get("dist", "fixed")
    if dist == "random":
        lat = rng.uniform(0.5 * lat, 1.5 * lat)
    elif dist == "heavy":
        lat = min(lat * rng.paretovariate(2.0) / 2.0, lat * 50)
    slow = rng.random() * 100 < float(q.get("slow_pct", 0)) or i < int(q.get("slow_first", 0))
    if slow:
        lat *= float(q.get("slow_mult", 1))

    STATE["active"] += 1
    STATE["total"] += 1
    STATE["peak"] = max(STATE["peak"], STATE["active"])
    try:
        await asyncio.sleep(lat / 1000)
        poison = int(q.get("poison", 0))
        if poison and i % poison == 0:
            raise web.HTTPInternalServerError(text="poison url")
        if random.random() < float(q.get("fail", 0)):
            if random.random() < 0.5:
                request.transport.close()  # dropped connection
                raise web.HTTPInternalServerError()
            raise web.HTTPInternalServerError(text="random failure")
        body = build_html(i, float(q.get("size", 4))).encode()
        bw = float(q.get("bw", 0))
        if bw <= 0:
            return web.Response(body=body, content_type="text/html")
        resp = web.StreamResponse(headers={"Content-Type": "text/html",
                                           "Content-Length": str(len(body))})
        await resp.prepare(request)
        chunk = 16384
        for k in range(0, len(body), chunk):
            await resp.write(body[k:k + chunk])
            await asyncio.sleep(chunk / (bw * 1024))
        await resp.write_eof()
        return resp
    finally:
        STATE["active"] -= 1


async def stats(_):
    return web.json_response({"peak_concurrent": STATE["peak"], "total": STATE["total"]})


async def reset(_):
    STATE.update(active=0, peak=0, total=0)
    return web.json_response({"ok": True})


def make_app(lat_mult=1.0):
    app = web.Application()
    app["lat_mult"] = lat_mult
    app.add_routes([web.get("/page/{id}", page), web.get("/stats", stats), web.get("/reset", reset)])
    return app


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--lat-mult", type=float, default=1.0, help="multiply every latency (a slow backend)")
    a = ap.parse_args()
    web.run_app(make_app(a.lat_mult), host=a.host, port=a.port, backlog=8192, access_log=None, print=None)
