"""Self-check for the load balancer and the proxy. Run:  python tests.py   (no pytest needed)"""
import asyncio
import collections

import aiohttp
from aiohttp import web

import lb_proxy
import server
from balancer import POLICIES, LoadBalancer


def test_policies():
    rr = LoadBalancer(3, "round_robin")
    assert [rr.pick() for _ in range(6)] == [0, 1, 2, 0, 1, 2]

    ll = LoadBalancer(3, "least_loaded")
    a, b = ll.pick(), ll.pick()                 # 0 then 1 busy -> next must be the idle 2
    assert (a, b, ll.pick()) == (0, 1, 2)
    ll.done(1)                                  # 1 frees up -> it is the least loaded again
    assert ll.pick() == 1

    ew = LoadBalancer(2, "ewma")                # worker 0 averages 10 ms, worker 1 100 ms, both idle
    ew.latency = [10.0, 100.0]
    assert ew.pick() == 0
    ew.latency, ew.inflight = [10.0, 100.0], [20, 0]   # ...but 0 is 20 deep: 21x10 > 1x100
    assert ew.pick() == 1

    for pol in POLICIES:                        # every policy only returns valid ids
        lb = LoadBalancer(4, pol)
        assert all(0 <= lb.pick() < 4 for _ in range(50)), pol


def test_eject():
    lb = LoadBalancer(3, "round_robin")
    lb.eject(1, 60)
    assert {lb.pick() for _ in range(9)} == {0, 2}   # 1 is skipped
    for w in range(3):
        lb.eject(w, 60)
    assert 0 <= lb.pick() < 3                        # all ejected: still serves, never crashes


async def _proxy_failover():
    """2 live backends + 1 dead port: every request must still return 200 and the dead one gets 0 hits."""
    runners, ports = [], []
    for _ in range(2):
        r = web.AppRunner(server.make_app())
        await r.setup()
        site = web.TCPSite(r, "127.0.0.1", 0)
        await site.start()
        runners.append(r)
        ports.append(site._server.sockets[0].getsockname()[1])
    ports.append(1)                                  # port 1: nothing listens -> connection refused
    px = web.AppRunner(lb_proxy.make_app(ports, "round_robin"))
    await px.setup()
    site = web.TCPSite(px, "127.0.0.1", 0)
    await site.start()
    pport = site._server.sockets[0].getsockname()[1]
    async with aiohttp.ClientSession() as s:
        codes = []
        for i in range(30):
            async with s.get(f"http://127.0.0.1:{pport}/page/{i}") as r:
                codes.append(r.status)
        async with s.get(f"http://127.0.0.1:{pport}/lb/stats") as r:
            st = await r.json()
    for r in runners + [px]:
        await r.cleanup()
    assert codes == [200] * 30, codes
    assert st["hits"][2] == 0 and st["fails"][2] > 0 and sum(st["hits"]) == 30, st


def test_proxy_failover():
    asyncio.run(_proxy_failover())


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
