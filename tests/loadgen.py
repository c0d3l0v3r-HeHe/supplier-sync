"""
Travellers for search_load.py. Runs inside the search image (it has aiohttp), next to the search service:
  python loadgen.py search <travellers> <seconds>      each traveller searches a random city, again and again
  python loadgen.py burst <searches>                   all at the same moment
  python loadgen.py book <travellers> <bookings>       search, check the price, book; keys start with "load-"
Prints one line of JSON.
"""
import asyncio
import json
import random
import sys
import time
import uuid

from aiohttp import ClientSession, ClientTimeout, TCPConnector

URL = "http://search:8840"


def pct(xs, p):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p / 100 * len(xs)))]) if xs else None


def summary(ms, errors, seconds, **extra):
    return dict(n=len(ms), errors=errors, per_s=round(len(ms) / seconds, 1), p50=pct(ms, 50), p95=pct(ms, 95), p99=pct(ms, 99), max=pct(ms, 100), **extra)


async def one_search(s, city, ms, states):
    t = time.monotonic()
    async with s.get(URL + "/api/search", params={"city": city}) as r:
        d = await r.json()
        if r.status != 200:
            raise RuntimeError(r.status)
    ms.append((time.monotonic() - t) * 1000)
    for x in d["suppliers"].values():
        states[x["state"]] = states.get(x["state"], 0) + 1
    return d


async def main():
    mode, a, b = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]) if len(sys.argv) > 3 else 0
    async with ClientSession(timeout=ClientTimeout(total=60), connector=TCPConnector(limit=0)) as s:
        cities = [c["city"] for c in (await (await s.get(URL + "/api/status")).json())["cities"]]
        ms, states, errors = [], {}, 0

        if mode == "search":
            end = time.monotonic() + b

            async def traveller():
                nonlocal errors
                while time.monotonic() < end:
                    try:
                        await one_search(s, random.choice(cities), ms, states)
                    except Exception:
                        errors += 1
            t0 = time.monotonic()
            await asyncio.gather(*(traveller() for _ in range(a)))
            print(json.dumps(summary(ms, errors, time.monotonic() - t0, states=states)))

        elif mode == "burst":
            async def go(city):
                nonlocal errors
                try:
                    await one_search(s, city, ms, states)
                except Exception:
                    errors += 1
            t0 = time.monotonic()
            await asyncio.gather(*(go(cities[i % len(cities)]) for i in range(a)))
            print(json.dumps(summary(ms, errors, time.monotonic() - t0, states=states)))

        elif mode == "book":
            views = {c: (await one_search(s, c, [], {}))["hotels"] for c in cities}
            left, check_ms, book_ms, out = b, [], [], {}

            async def traveller():
                nonlocal left, errors
                while left > 0:
                    left -= 1
                    city = random.choice(cities)
                    h = random.choice([h for h in views[city] if h.get("offer")])
                    try:
                        t = time.monotonic()
                        async with s.post(URL + "/api/check", json={"hotel": h["id"], "offer": h["offer"]}) as r:
                            c = await r.json()
                        check_ms.append((time.monotonic() - t) * 1000)
                        o = c.get("offer") or c.get("next")
                        if not o:
                            out["nothing to book"] = out.get("nothing to book", 0) + 1
                            continue
                        t = time.monotonic()
                        async with s.post(URL + "/api/book", json={"key": "load-" + uuid.uuid4().hex, "hotel": h["id"], "offer": o}) as r:
                            d = await r.json()
                        book_ms.append((time.monotonic() - t) * 1000)
                        out[d.get("state", "error")] = out.get(d.get("state", "error"), 0) + 1
                    except Exception:
                        errors += 1
            t0 = time.monotonic()
            await asyncio.gather(*(traveller() for _ in range(a)))
            sec = time.monotonic() - t0
            print(json.dumps(dict(check=summary(check_ms, errors, sec), book=summary(book_ms, errors, sec), states=out)))


asyncio.run(main())
