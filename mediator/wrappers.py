"""
One wrapper per kind of supplier. A wrapper turns a mediated question ("these listings, this date, these travellers") into the
supplier's own request, and the supplier's answer back into Offer rows (offer.schema.json). All wrappers share one Caller, which
keeps the time limits, rests a supplier that keeps failing, and sends the same question asked twice at once only once.

  HotelWrapper   the hotel suppliers' live API as it is today:  POST /rates {"listings": [...]}  and  POST /book {"key", "offer_id", "version"}.
                 They quote one stay only (STAY). Answers are read with the supplier's saved schema mapping (common/mapping.py) and
                 converted to INR with the same rules as everywhere else (common/offers.py).
  TourWrapper    the tour suppliers' API:  POST /quote {"listing_ids", "date", "adults", "children"}  and
                 POST /book {"listing_id", "option_id", "date", "slot", "adults", "children", "ref"}. Any date, any number of travellers.
"""
import asyncio
import json
import re
import time

from aiohttp import ClientConnectorError, ClientError, ClientSession, ClientTimeout, ConnectionTimeoutError, TCPConnector

from mapping import Mapping
from offers import FX, convert, free_cancel

# The tour suppliers' own words for free cancellation (sightseeing/CONTRACT.md: "cancellation is the supplier's own words"):
#   P "Free cancellation up to 24 hours before the start"   Q "Cancel at least 2 days in advance for a full refund"   R "CXL 48HRS PRIOR"
# and for none: "Non-refundable", "This booking cannot be cancelled or refunded", "NON REF".
TOUR_CANCEL = [(re.compile(r"free cancellation (?:until|up to) (\d+) hours? before", re.I), 1),
               (re.compile(r"cancel at least (\d+) days? in advance", re.I), 24),
               (re.compile(r"cancel at least (\d+) hours? in advance", re.I), 1)]
NO_CANCEL = re.compile(r"non[\s-]?ref|cannot be cancelled", re.I)


def tour_free_cancel(t):
    """Hours before the start until which a tour can be cancelled for free; None: it cannot."""
    if NO_CANCEL.search(t):
        return None
    return next((int(m.group(1)) * k for rx, k in TOUR_CANCEL if (m := rx.search(t))), None) or free_cancel(t)

LIMIT_S, CONNECT_S = 8.0, 2.0                  # a machine that is gone is noticed after 2 s, one that is slow after 8
REST_AFTER, REST_S = 3, 20                     # after 3 failures in a row a supplier is not asked for 20 s
STAY = dict(date="2027-01-15", nights=2, adults=2, children=0)   # the only stay the hotel suppliers quote


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def offer(kind, q, product, supplier, listing, option, **k):
    """One Offer row. Fields not given are null. The order of keys follows offer.schema.json."""
    row = dict(kind=kind, product_id=product, supplier=supplier, listing_id=listing, option_id=option, date=q["date"],
               nights=q["nights"] if kind == "hotel" else None, adults=q["adults"], children=q["children"], name=None, slot=None,
               price_inr=None, price=None, currency=None, price_basis=None, taxes=None, cancellation=None, free_cancel_h=None, payment=None,
               pay_later=None, availability=dict(available=None, left=None, reason=None), booking={}, fetched_at=now(), freshness="live")
    row.update(k)
    return row


class Caller:
    """HTTP to suppliers. state: live | late | failed | resting."""

    def __init__(self):
        self.s = None
        self.fails, self.rest, self.running, self.calls = {}, {}, {}, {}

    async def open(self):
        # ceil_threshold: aiohttp would otherwise round a limit of 5 s or more up to the next whole second, so 8 s became 8 to 9
        self.s = ClientSession(timeout=ClientTimeout(total=LIMIT_S, connect=CONNECT_S, ceil_threshold=3600), connector=TCPConnector(limit=0))

    def resting(self):
        t = time.monotonic()
        return sorted(f"{k}:{c}" for (k, c), until in self.rest.items() if until > t)

    async def ask(self, kind, code, url, path, body):
        """-> (state, answer or None, ms). The same question asked again while the first is on its way waits for that one."""
        key = (kind, code, path, json.dumps(body, sort_keys=True))
        if key not in self.running:
            t = self.running[key] = asyncio.create_task(self._ask(kind, code, url, path, body))
            t.add_done_callback(lambda _: self.running.pop(key, None))
        return await asyncio.shield(self.running[key])

    async def _ask(self, kind, code, url, path, body):
        t0 = time.monotonic()
        ms = lambda: round((time.monotonic() - t0) * 1000)
        who = (kind, code)
        if self.rest.get(who, 0) > t0:
            return "resting", None, 0
        self.calls[f"{kind}:{code}"] = self.calls.get(f"{kind}:{code}", 0) + 1
        try:
            async with self.s.post(url.rstrip("/") + path, json=body) as r:
                if r.status != 200:
                    raise ClientError(f"HTTP {r.status}")
                a = await r.json(content_type=None)
            self.fails[who] = 0
            return "live", a, ms()
        except (ClientError, asyncio.TimeoutError, OSError, ValueError) as e:
            self.fails[who] = self.fails.get(who, 0) + 1
            if self.fails[who] >= REST_AFTER:
                self.rest[who], self.fails[who] = time.monotonic() + REST_S, 0
            late = isinstance(e, asyncio.TimeoutError) and not isinstance(e, ConnectionTimeoutError)
            return "late" if late else "failed", None, ms()


class HotelWrapper:
    kind = "hotel"

    def __init__(self, caller):
        self.caller, self.known = caller, {}               # code -> (name, url, Mapping, mapping as saved)

    def update(self, rows):
        """rows: (code, name, base_url, mapping) of every enabled hotel supplier."""
        for code, name, url, mapping in rows:
            old = self.known.get(code)
            if not old or old[1] != url or old[3] != mapping:
                try:
                    self.known[code] = (name, url, Mapping(code, mapping), mapping)
                except ValueError as e:
                    print(e, flush=True)
        for code in set(self.known) - {r[0] for r in rows}:
            del self.known[code]

    async def quote(self, code, listings, q):
        """listings: {listing_id: {"product", "rooms": {room_listing_id: (tbo_room_id, room name)}}}. -> (state, [Offer] or None, ms)"""
        if code not in self.known:
            return "failed", None, 0
        _, url, m, _ = self.known[code]
        state, a, ms = await self.caller.ask(self.kind, code, url, "/rates", {"listings": sorted(listings)})
        if a is None:
            return state, None, ms
        room = {r: (lid, *v) for lid, li in listings.items() for r, v in li["rooms"].items()}
        out = []
        try:
            for e in a["offers"]:
                x = m.apply(e)
                if not x or x.get("kind", "rate") != "rate" or x.get("room_listing_id") not in room:
                    continue                              # not a price, or a room TBO does not have (yet)
                out.append(self.row(code, x, room[x["room_listing_id"]], listings, q))
        except (KeyError, TypeError, ValueError) as e:
            print(f"hotel supplier {code}: unreadable answer: {e!r}", flush=True)
            return "failed", None, ms
        return "live", out, ms

    def row(self, code, x, where, listings, q):
        lid, tbo_room, room_name = where
        c, o = convert(x), x["offer"]
        ok, left = c["available"], c["left"]
        option = f"{tbo_room or x['room_listing_id']}:{c['board'] or str(o.get('board') or '?')}"
        return offer("hotel", q, listings[lid]["product"], code, lid, option, name=room_name, price_inr=c["total"], price=o.get("price"), currency=o.get("currency"),
                     price_basis=o.get("price_basis"), taxes=o.get("taxes"), cancellation=o.get("cancellation"), free_cancel_h=c["cancel_h"], payment=o.get("payment"),
                     pay_later=c["pay_later"], availability=dict(available=ok and c["total"] is not None, left=left,
                                                                 reason=None if ok and c["total"] is not None else str(o.get("availability") or "no price")),
                     booking=dict(offer_id=c["id"], version=c["version"], room_listing_id=x["room_listing_id"], board=c["board"], tbo_room_id=tbo_room))

    async def book(self, code, ref, row):
        """-> {"status": confirmed | sold_out | changed | failed | unknown, "ref"}. No answer: ask what became of it, never guess."""
        url = self.known[code][1].rstrip("/")
        body = dict(key=ref, offer_id=row["booking"]["offer_id"], version=row["booking"]["version"])
        s = self.caller.s
        try:
            async with s.post(url + "/book", json=body) as r:
                return await r.json(content_type=None)
        except (ClientConnectorError, ConnectionTimeoutError):
            return {"status": "failed"}                           # it never got the request
        except (ClientError, asyncio.TimeoutError, OSError, ValueError):
            for _ in range(3):
                try:
                    async with s.get(url + "/book", params={"key": ref}, timeout=ClientTimeout(total=3, ceil_threshold=3600)) as r:
                        return await r.json(content_type=None)
                except (ClientError, asyncio.TimeoutError, OSError, ValueError):
                    await asyncio.sleep(0.5)
            return {"status": "unknown"}


class TourWrapper:
    kind = "tour"

    def __init__(self, caller):
        self.caller, self.known = caller, {}               # code -> (name, url)

    def update(self, rows):
        """rows: (code, name, base_url) of every enabled tour supplier."""
        self.known = {code: (name, url) for code, name, url in rows}

    async def quote(self, code, listings, q):
        """listings: {listing_id: {"product", "options": {option_id: name}}}. -> (state, [Offer] or None, ms)"""
        if code not in self.known:
            return "failed", None, 0
        body = dict(listing_ids=sorted(listings), date=q["date"], adults=q["adults"], children=q["children"])
        state, a, ms = await self.caller.ask(self.kind, code, self.known[code][1], "/quote", body)
        if a is None:
            return state, None, ms
        out = []
        try:
            for x in a["quotes"]:
                if x.get("listing_id") in listings:
                    out.append(self.row(code, x, listings, q))
        except (KeyError, TypeError, ValueError) as e:
            print(f"tour supplier {code}: unreadable answer: {e!r}", flush=True)
            return "failed", None, ms
        return "live", out, ms

    @staticmethod
    def row(code, x, listings, q):
        price, cur, basis = x.get("price"), str(x.get("currency") or ""), str(x.get("price_basis") or "total")
        try:
            inr = float(price) * FX[cur] * ((q["adults"] + q["children"]) if "person" in basis.lower() else 1)
            inr = round(inr, 2)
        except (KeyError, TypeError, ValueError):
            inr = None
        ok = bool(x.get("available")) and inr is not None
        cancel = str(x.get("cancellation") or "")
        pay = str(x.get("payment") or "")
        li = listings[x["listing_id"]]
        name = x.get("option_name") or (li.get("options") or {}).get(x["option_id"]) or x["option_id"]   # the quote has no name: the catalogue's
        return offer("tour", q, li["product"], code, x["listing_id"], f"{x['option_id']}@{x.get('slot') or ''}", slot=x.get("slot"),
                     name=name, price_inr=inr, price=price, currency=cur or None, price_basis=basis, taxes=x.get("taxes", "included"),
                     cancellation=cancel or None, free_cancel_h=tour_free_cancel(cancel) if cancel else None, payment=pay or None, pay_later=pay.strip().lower() == "pay later",
                     availability=dict(available=ok, left=x.get("seats_left"), reason=None if ok else (x.get("reason") or "no price")),
                     booking=dict(option_id=x["option_id"], slot=x.get("slot")))

    async def book(self, code, ref, row):
        """-> {"status": confirmed | declined | unknown, "ref"}. The supplier keeps bookings by ref, so asking twice is safe."""
        url = self.known[code][1].rstrip("/")
        body = dict(listing_id=row["listing_id"], option_id=row["booking"]["option_id"], date=row["date"], slot=row["booking"]["slot"], adults=row["adults"],
                    children=row["children"], ref=ref)
        for i in range(3):
            try:
                async with self.caller.s.post(url + "/book", json=body) as r:
                    if r.status == 200:
                        return await r.json(content_type=None)
                    if r.status < 500:
                        return {"status": "declined", "reason": f"HTTP {r.status}"}
            except (ClientConnectorError, ConnectionTimeoutError):
                if i == 0:
                    return {"status": "failed"}                   # it never got the request
            except (ClientError, asyncio.TimeoutError, OSError, ValueError):
                pass
            await asyncio.sleep(0.5)
        return {"status": "unknown"}
