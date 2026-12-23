"""Asking the suppliers for live prices: all at once, each with the same time limit, and no waiting for one that keeps failing."""
import asyncio
import time

from aiohttp import ClientConnectorError, ClientError, ClientSession, ClientTimeout, ConnectionTimeoutError, TCPConnector

from mapping import Mapping
from offers import convert

LIMIT_S, CONNECT_S = 8.0, 2.0                  # a machine that is gone is noticed after 2 s, one that is slow after 8
REST_AFTER, REST_S = 3, 20                     # after 3 failures in a row a supplier is not asked for 20 s


class Suppliers:
    def __init__(self):
        self.s = None
        self.known, self.fails, self.rest, self.running, self.calls = {}, {}, {}, {}, {}

    async def open(self):
        self.s = ClientSession(timeout=ClientTimeout(total=LIMIT_S, connect=CONNECT_S), connector=TCPConnector(limit=0))

    def update(self, rows):
        """rows: supplier table. The mapping is applied to live answers as well."""
        for code, name, url, mapping in rows:
            if self.known.get(code, (None,) * 4)[3] != mapping or code not in self.known or self.known[code][1] != url:
                try:
                    self.known[code] = (name, url, Mapping(code, mapping), mapping)
                except ValueError as e:
                    print(e, flush=True)
        for code in set(self.known) - {r[0] for r in rows}:
            del self.known[code]

    async def _post(self, code, path, body):
        async with self.s.post(self.known[code][1].rstrip("/") + path, json=body) as r:
            if r.status != 200:
                raise ClientError(f"HTTP {r.status}")
            return await r.json(content_type=None)

    async def rates(self, code, listings=None, offers=None):
        """-> (state, offers or None, ms). state: live | late | failed | resting. The same question asked twice at once is sent once."""
        key = (code, tuple(sorted(listings or ())), tuple(offers or ()))
        if key not in self.running:
            t = self.running[key] = asyncio.create_task(self._rates(code, listings, offers))
            t.add_done_callback(lambda _: self.running.pop(key, None))
        return await asyncio.shield(self.running[key])

    async def _rates(self, code, listings, offers):
        t0 = time.monotonic()
        ms = lambda: round((time.monotonic() - t0) * 1000)
        if code not in self.known:
            return "failed", None, 0
        if self.rest.get(code, 0) > t0:
            return "resting", None, 0
        self.calls[code] = self.calls.get(code, 0) + 1
        try:
            a = await self._post(code, "/rates", {"offers": offers} if offers else {"listings": listings})
            m = self.known[code][2]
            out = [convert(x) for e in a["offers"] if (x := m.apply(e))]
            self.fails[code] = 0
            return "live", out, ms()
        except (ClientError, asyncio.TimeoutError, OSError, ValueError, KeyError) as e:
            self.fails[code] = self.fails.get(code, 0) + 1
            if self.fails[code] >= REST_AFTER:
                self.rest[code], self.fails[code] = time.monotonic() + REST_S, 0
            return "late" if isinstance(e, asyncio.TimeoutError) and not isinstance(e, ConnectionTimeoutError) else "failed", None, ms()

    async def book(self, code, key, offer):
        """-> the supplier's answer. No answer: ask what became of the booking, and say "unknown" rather than guess."""
        try:
            return await self._post(code, "/book", dict(key=key, offer_id=offer["id"], version=offer["version"]))
        except (ClientConnectorError, ConnectionTimeoutError):
            return {"status": "failed"}                          # it never got the request
        except (ClientError, asyncio.TimeoutError, OSError, ValueError):
            for _ in range(3):
                try:
                    async with self.s.get(self.known[code][1].rstrip("/") + "/book", params={"key": key}, timeout=ClientTimeout(total=3)) as r:
                        return await r.json(content_type=None)
                except (ClientError, asyncio.TimeoutError, OSError, ValueError):
                    await asyncio.sleep(0.5)
            return {"status": "unknown"}
