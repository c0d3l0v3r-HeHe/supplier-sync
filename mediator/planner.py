"""
The query planner. A mediated query (kind, a city or product ids, date, nights, adults, children) becomes:

  1. Which products, and who sells each, from the merged catalogue:
       hotels  tbo.hotel <- tbo.supplier_listing (tbo_hotel_id) <- tbo.supplier_room (room types)
       tours   sightseeing.product <- sightseeing.supplier_listing (product_id)
  2. What the cache already has, per product and supplier.
  3. One sub-query per supplier for the rest, all at the same time, through that supplier's wrapper (8 s limit, 2 s to connect,
     a supplier that keeps failing rests for 20 s).
  4. Fusion: every offer of every supplier for each product, in INR, and the best one. A supplier that is late or fails gets its last
     known prices, marked as old (freshness "last_known"); with none, a row with freshness "failed" says that it sells the product
     but could not be asked.

Best offer: the lowest price in INR among offers that can be booked; on a tie, free cancellation, then paying later, then the supplier code.
"""
import asyncio
import time

import psycopg

from cache import Cache
from wrappers import STAY, offer

FRESH_S = 5                                     # the catalogue of a city is read again after this many seconds


class Catalogue:
    """Products and who sells them, read from PostgreSQL and kept in memory for a few seconds. When the database is away the last copy is used."""

    def __init__(self, db):
        self.db, self.views, self.locks, self.ok = db, {}, {}, True

    def q(self, sql, args=()):
        with psycopg.connect(self.db, connect_timeout=2) as c:
            return c.execute(sql, args).fetchall()

    def load(self, kind, city, ids):
        """-> {product: {"name", "city", "sellers": {supplier: {listing: details}}}}"""
        out = {}
        if kind == "hotel":
            rows = self.q("SELECT h.tbo_hotel_id, h.name, h.city, l.listing_id, l.supplier, r.room_listing_id, r.tbo_room_id, rt.room_name "
                          "FROM tbo.hotel h JOIN tbo.supplier_listing l ON l.tbo_hotel_id = h.tbo_hotel_id AND NOT l.deleted "
                          "JOIN tbo.supplier s ON s.code = l.supplier AND s.enabled JOIN tbo.supplier_room r ON r.listing_id = l.listing_id "
                          "LEFT JOIN tbo.room_type rt ON rt.tbo_room_id = r.tbo_room_id "
                          "WHERE h.active AND " + ("h.city = %s" if city is not None else "h.tbo_hotel_id = ANY(%s)"), (city if city is not None else list(ids),))
            for hid, name, cty, lid, sup, room, tbo_room, room_name in rows:
                p = out.setdefault(hid, dict(name=name, city=cty, sellers={}))
                li = p["sellers"].setdefault(sup, {}).setdefault(lid, dict(product=hid, rooms={}))
                li["rooms"][room] = (tbo_room, room_name)
            return out
        # Only products for sale (sightseeing/CONTRACT.md: "Only products with active are for sale"), and each option's name from the tour
        # as the supplier sent it (data.options), since a quote has only the option's id. Read through to_jsonb, so a schema without
        # these columns (the stub tests' own tables) still works: every product active, no names.
        try:
            rows = self.q("SELECT p.product_id, p.name, p.city, l.listing_id, l.supplier, to_jsonb(l) -> 'data' -> 'options' FROM sightseeing.product p "
                          "JOIN sightseeing.supplier_listing l ON l.product_id = p.product_id AND NOT coalesce(l.deleted, false) "
                          "JOIN sightseeing.supplier s ON s.code = l.supplier AND s.enabled "
                          "WHERE coalesce((to_jsonb(p) ->> 'active')::boolean, true) AND "
                          + ("p.city = %s" if city is not None else "p.product_id = ANY(%s)"), (city if city is not None else list(ids),))
        except psycopg.errors.UndefinedTable:
            return {}                                   # no sightseeing schema in this database yet
        for pid, name, cty, lid, sup, opts in rows:
            p = out.setdefault(pid, dict(name=name, city=cty, sellers={}))
            names = {str(o.get("option_id")): o.get("name") for o in opts or [] if isinstance(o, dict) and o.get("option_id") and o.get("name")}
            p["sellers"].setdefault(sup, {})[lid] = dict(product=pid, options=names)
        return out

    async def products(self, kind, city=None, ids=()):
        key = (kind, city, tuple(sorted(ids)))
        at, view = self.views.get(key, (0, None))
        if view is not None and time.monotonic() - at < FRESH_S:
            return view
        async with self.locks.setdefault(key, asyncio.Lock()):
            at, view = self.views.get(key, (0, None))
            if view is not None and time.monotonic() - at < FRESH_S:
                return view
            try:
                new = await asyncio.to_thread(self.load, kind, city, ids)
                self.ok = True
            except psycopg.OperationalError:
                self.ok = False
                if view is None:
                    raise
                new = view
            self.views[key] = (time.monotonic(), new)
            if len(self.views) > 2000:
                self.views.pop(next(iter(self.views)))
            return new

    def last_hotel_offers(self, rooms):
        """Hotels only: the prices the feeds last saved in TBO's database, for when a supplier does not answer and Redis has nothing."""
        return self.q("SELECT o.room_listing_id, o.offer_id, o.version, o.raw, o.total_inr::float8, o.board, o.free_cancel_h, o.pay_at_hotel, o.available, o.rooms_left, "
                      "to_char(o.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') FROM tbo.offer o WHERE o.room_listing_id = ANY(%s)", (list(rooms),))


def best_of(offers):
    ok = [o for o in offers if o["availability"]["available"] and o["price_inr"] is not None]
    if not ok:
        return None
    return min(ok, key=lambda o: (o["price_inr"], o["free_cancel_h"] is None, not o["pay_later"], o["supplier"], o["option_id"]))


class Planner:
    def __init__(self, catalogue, cache: Cache, wrappers):
        self.cat, self.cache, self.w = catalogue, cache, wrappers
        self.count = dict(searches=0, joined=0, entries_from_cache=0, entries_asked=0, last_known_used=0, failed_rows=0)
        self.latency = []                               # ms of the last searches, for /status
        self.running = {}

    async def run(self, kind, q, city=None, ids=(), live=False):
        """-> the fused answer (see README: GET /offers). The same search asked again while it is being answered waits for that answer
        ("joined"), so a hundred travellers asking at once cost one question per supplier. live=True (before a booking) is never shared."""
        if live:
            return await self._run(kind, q, city, ids, live)
        key = (kind, city, tuple(sorted(ids)), tuple(sorted(q.items())))
        if key in self.running:
            self.count["joined"] += 1
            return await asyncio.shield(self.running[key])
        t = self.running[key] = asyncio.create_task(self._run(kind, q, city, ids, live))
        t.add_done_callback(lambda _: self.running.pop(key, None))
        return await asyncio.shield(t)

    async def _run(self, kind, q, city, ids, live):
        t0 = time.monotonic()
        self.count["searches"] += 1
        products = await self.cat.products(kind, city, ids)
        pairs = [(p, s) for p, x in products.items() for s in x["sellers"]]
        gens = await self.cache.gens(kind, products) if products else {}
        hit = {} if live else await self.cache.read(kind, pairs, q)
        self.count["entries_from_cache"] += len(hit)
        self.count["entries_asked"] += len(pairs) - len(hit)
        ask = {}
        for p, s in pairs:
            if (p, s) not in hit:
                ask.setdefault(s, {}).update(products[p]["sellers"][s])
        wrapper = self.w[kind]
        names = list(ask)
        answers = await asyncio.gather(*[wrapper.quote(s, ask[s], q) for s in names])

        rows, state = {}, {}
        for s in {s for _, s in pairs}:
            state[s] = dict(state="cache", ms=0, products=sum(1 for _, x in pairs if x == s), from_cache=sum(1 for (_, x) in hit if x == s))
        for (p, s), offers in hit.items():
            rows[(p, s)] = [dict(o, freshness="cached") for o in offers]
        fresh = {}
        for s, (how, got, ms) in zip(names, answers):
            state[s].update(state=how, ms=ms)
            mine = [p for p, x in pairs if x == s and (p, x) not in hit]
            if got is not None:
                for p in mine:
                    fresh[(p, s)] = []
                for o in got:
                    fresh.setdefault((o["product_id"], s), []).append(o)
                rows.update({k: v for k, v in fresh.items() if k[1] == s})
            else:
                rows.update(await self.fallback(kind, s, mine, products, q, how))
        if fresh:
            await self.cache.write(kind, fresh, q, gens)

        out = []
        for p, x in products.items():
            offers = sorted((o for s in x["sellers"] for o in rows.get((p, s), [])), key=lambda o: (o["price_inr"] is None, o["price_inr"] or 0, o["supplier"], o["option_id"]))
            b = best_of(offers)
            out.append(dict(kind=kind, product_id=p, name=x["name"], city=x["city"], best=b, offers=offers, sellers=sorted(x["sellers"]),
                            suppliers={s: state[s]["state"] for s in sorted(x["sellers"])}))
        out.sort(key=lambda r: (r["best"] is None, r["best"]["price_inr"] if r["best"] else 0, r["name"] or ""))
        ms = round((time.monotonic() - t0) * 1000)
        self.latency = (self.latency + [ms])[-1000:]
        return dict(kind=kind, query=dict(q, city=city, products=list(ids) or None), ms=ms, suppliers=state, done=True,
                    cache=dict(entries=len(pairs), from_cache=len(hit)), products=out)

    async def fallback(self, kind, s, mine, products, q, how):
        """A supplier that did not answer: its last known prices, marked as old, or a "failed" row."""
        out = await self.cache.read(kind, [(p, s) for p in mine], q, last=True)
        out = {k: [dict(o, freshness="last_known") for o in v] for k, v in out.items()}
        if kind == "hotel":
            missing = [p for p in mine if (p, s) not in out]
            if missing:
                try:
                    out.update(await asyncio.to_thread(self.hotel_from_db, s, missing, products, q))
                except psycopg.OperationalError:
                    pass
        for p in mine:
            if (p, s) in out:
                self.count["last_known_used"] += 1
            else:
                self.count["failed_rows"] += 1
                out[(p, s)] = [offer(kind, q, p, s, ",".join(sorted(products[p]["sellers"][s])), None, freshness="failed", fetched_at=None,
                                     availability=dict(available=False, left=None, reason=f"supplier {how}, no price known"))]
        return out

    def hotel_from_db(self, s, missing, products, q):
        where = {room: (lid, *v) for p in missing for lid, li in products[p]["sellers"][s].items() for room, v in li["rooms"].items()}
        out = {}
        for room, oid, ver, raw, total, board, cancel_h, later, ok, left, at in self.cat.last_hotel_offers(where):
            lid, tbo_room, room_name = where[room]
            p = products_of(products, s, lid)
            raw = raw or {}
            out.setdefault((p, s), []).append(offer(
                "hotel", q, p, s, lid, f"{tbo_room or room}:{board or str(raw.get('board') or '?')}", name=room_name, price_inr=total, price=raw.get("price"),
                currency=raw.get("currency"), price_basis=raw.get("price_basis"), taxes=raw.get("taxes"),
                cancellation=raw.get("cancellation"), free_cancel_h=cancel_h, payment=raw.get("payment"), pay_later=bool(later),
                availability=dict(available=bool(ok) and total is not None, left=left, reason=None if ok else str(raw.get("availability") or "not available")),
                booking=dict(offer_id=oid, version=ver, room_listing_id=room, board=board, tbo_room_id=tbo_room), fetched_at=at, freshness="last_known"))
        return out


def products_of(products, s, lid):
    return next(p for p, x in products.items() if lid in x["sellers"].get(s, {}))


def check_query(kind, a):
    """Query string -> (query, error). Hotels: the suppliers quote one stay only; anything else is refused with a reason."""
    if kind not in ("hotel", "tour"):
        return None, "kind must be hotel or tour"
    try:
        adults = int(a.get("adults") or (STAY["adults"] if kind == "hotel" else 2))
        children = int(a.get("children") or 0)
        nights = int(a.get("nights") or STAY["nights"]) if kind == "hotel" else None
    except ValueError:
        return None, "adults, children and nights must be whole numbers"
    date = a.get("date") or (STAY["date"] if kind == "hotel" else "")
    try:
        time.strptime(date, "%Y-%m-%d")
    except ValueError:
        return None, "date must be YYYY-MM-DD"
    if adults < 1 or children < 0 or adults + children > 20:
        return None, "1 to 20 travellers, at least one adult"
    q = dict(date=date, nights=nights, adults=adults, children=children)
    if kind == "hotel" and q != STAY:
        return None, (f"The hotel suppliers only quote one stay: check-in {STAY['date']}, {STAY['nights']} nights, {STAY['adults']} adults, "
                      f"{STAY['children']} children. Ask for that stay, or leave date, nights and travellers out.")
    return q, None
