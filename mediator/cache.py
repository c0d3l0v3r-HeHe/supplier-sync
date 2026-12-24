"""
The mediator's cache, in its own Redis database (REDIS_URL ends in /1) and under its own prefix, so the search service's keys are never touched.

  med:o:<kind>:<product>:<supplier>:<date>:<nights>:<adults>:<children>   one supplier's offers for one product and one question (JSON),
                                                                          for TTL seconds (MEDIATOR_TTL, 180 by default)
  med:l:<same>                                                            the last answer that came live: shown, marked as old, when that
                                                                          supplier fails later (24 hours)
  med:i:<kind>:<product>     the cached keys of one product, to find them again when its prices change
  med:g:<kind>:<product>     a counter, raised when its prices change. An answer that was asked for before the change is not cached.

Searches are cached per product and supplier, not per whole page: a price change drops only that product's entries, and a city search
reuses what it can. Invalidation comes from Kafka, with an own consumer group (mediator-cache), read only:
  supplier.stream, supplier.batch, supplier.db   hotel events: "rate" (a room's price), "upsert" and "delete" (a hotel at a supplier)
  tour.stream, tour.batch, tour.db                 tour events (sightseeing/CONTRACT.md, section 4): "rateplan" (a listing and a date range,
                                                   "from" and "to"), "upsert" and "delete" (a tour at a supplier: its options may have changed)
Only the affected products' entries are dropped, and for a rateplan only those with a date in its range.
"""
import asyncio
import json
import os
import threading
import time
import uuid
from collections import deque

import psycopg
import redis.asyncio as redis
from confluent_kafka import Consumer

TTL_S, LAST_S, INDEX_S = int(os.environ.get("MEDIATOR_TTL", 180)), 24 * 3600, 24 * 3600
TOPICS = ["supplier.stream", "supplier.batch", "supplier.db", "tour.stream", "tour.batch", "tour.db"]
GROUP = os.environ.get("MEDIATOR_GROUP", "mediator-cache")

# KEYS: gen, entry, index, last.  ARGV: gen seen before asking, value, ttl, last ttl. Writes only if nothing changed meanwhile.
PUT = """local g = redis.call('GET', KEYS[1]) or '0'
if g ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
redis.call('SADD', KEYS[3], KEYS[2])
redis.call('EXPIRE', KEYS[3], ARGV[5])
redis.call('SET', KEYS[4], ARGV[2], 'EX', ARGV[4])
return 1"""
# KEYS: index, gen.  ARGV: first and last date ("" = every date). Drops those entries, returns how many.
DROP = """redis.call('INCR', KEYS[2])
redis.call('EXPIRE', KEYS[2], 86400)
local n = 0
for _, k in ipairs(redis.call('SMEMBERS', KEYS[1])) do
  local d = string.match(k, ':(%d%d%d%d%-%d%d%-%d%d):[^:]+:[^:]+:[^:]+$')
  if ARGV[1] == '' or (d and d >= ARGV[1] and d <= ARGV[2]) then
    n = n + redis.call('DEL', k)
    redis.call('SREM', KEYS[1], k)
  end
end
return n"""


def suffix(kind, product, supplier, q):
    return f"{kind}:{product}:{supplier}:{q['date']}:{q['nights'] or 0}:{q['adults']}:{q['children']}"


class Cache:
    def __init__(self, url):
        self.r = redis.from_url(url, decode_responses=True, socket_timeout=1.5, socket_connect_timeout=1)
        self.put, self.drop = self.r.register_script(PUT), self.r.register_script(DROP)
        self.ok = True
        self.events, self.dropped, self.invalidated = 0, 0, 0
        self.recent = deque(maxlen=2000)                   # (time, kind, product, from, to, entries dropped)

    async def gens(self, kind, products):
        """{product: its counter now}, read before asking the suppliers."""
        products = list(products)
        try:
            got = await self.r.mget([f"med:g:{kind}:{p}" for p in products]) if products else []
            self.ok = True
            return {p: g or "0" for p, g in zip(products, got)}
        except (redis.RedisError, OSError, asyncio.TimeoutError):
            self.ok = False
            return {}

    async def read(self, kind, pairs, q, last=False):
        """pairs: [(product, supplier)] -> {(product, supplier): [Offer]} for those that are cached. Empty when Redis is down."""
        if not pairs:
            return {}
        try:
            got = await self.r.mget([f"med:{'l' if last else 'o'}:{suffix(kind, p, s, q)}" for p, s in pairs])
            self.ok = True
            return {k: json.loads(v) for k, v in zip(pairs, got) if v is not None}
        except (redis.RedisError, OSError, asyncio.TimeoutError):
            self.ok = False
            return {}

    async def write(self, kind, rows, q, gens):
        """rows: {(product, supplier): [Offer]} that came live. A product whose counter moved since `gens` is not cached."""
        try:
            p = self.r.pipeline(transaction=False)
            for (prod, sup), offers in rows.items():
                if prod not in gens:
                    continue
                s = suffix(kind, prod, sup, q)
                await self.put(keys=[f"med:g:{kind}:{prod}", f"med:o:{s}", f"med:i:{kind}:{prod}", f"med:l:{s}"],
                               args=[gens[prod], json.dumps(offers), TTL_S, LAST_S, INDEX_S], client=p)
            if len(p):
                await p.execute()
            self.ok = True
        except (redis.RedisError, OSError, asyncio.TimeoutError):
            self.ok = False

    async def invalidate(self, kind, product, first="", last=""):
        n = await self.drop(keys=[f"med:i:{kind}:{product}", f"med:g:{kind}:{product}"], args=[first, last or first])
        self.invalidated += 1
        self.dropped += n
        self.recent.append((round(time.time(), 3), kind, product, first or None, (last or first) or None, n))
        return n

    def follow(self, kafka, db):
        """Kafka -> invalidation, in a thread of its own with its own event loop, Redis connection and consumer."""
        async def run():
            mine = Cache(os.environ["REDIS_URL"])
            mine.recent = self.recent
            c = Consumer({"bootstrap.servers": kafka, "group.id": GROUP, "auto.offset.reset": "latest", "enable.auto.commit": False,
                          "client.id": "mediator-" + uuid.uuid4().hex[:6], "topic.metadata.refresh.interval.ms": 5000})
            c.subscribe(TOPICS)                           # tour.* may not exist yet; they are picked up once they do
            while True:
                msgs = await asyncio.to_thread(c.consume, 2000, 0.2)
                hotel, tour = [], []
                for m in msgs:
                    if m.error():
                        continue
                    try:
                        v = json.loads(m.value())
                        e = v.get("e", v) if isinstance(v, dict) else None
                    except (ValueError, TypeError):
                        continue
                    if not isinstance(e, dict):
                        continue
                    (tour if m.topic().startswith("tour.") else hotel).append(e)
                todo = await asyncio.to_thread(affected, db, hotel, tour) if hotel or tour else []
                for kind, product, first, last in todo:
                    while True:
                        try:
                            await mine.invalidate(kind, product, first, last)
                            break
                        except (redis.RedisError, OSError, asyncio.TimeoutError):
                            await asyncio.sleep(1)
                if msgs:
                    c.commit(asynchronous=True)
                self.events += len(hotel) + len(tour)
                self.invalidated, self.dropped = self.invalidated + mine.invalidated, self.dropped + mine.dropped
                mine.invalidated = mine.dropped = 0

        def forever():
            while True:
                try:
                    asyncio.run(run())
                except Exception as e:
                    print("cache invalidation:", type(e).__name__, e, flush=True)
                    time.sleep(3)
        threading.Thread(target=forever, daemon=True).start()


def date_range(e):
    """A rateplan event's dates, under the names a supplier might use. ("", "") = every date."""
    r = e.get("range") if isinstance(e.get("range"), dict) else e
    for a, b in (("from", "to"), ("date_from", "date_to"), ("start", "end"), ("valid_from", "valid_to"), ("first", "last")):
        if r.get(a) or r.get(b):
            return str(r.get(a) or r.get(b))[:10], str(r.get(b) or r.get(a))[:10]
    if isinstance(e.get("dates"), list) and e["dates"]:
        d = sorted(str(x)[:10] for x in e["dates"])
        return d[0], d[-1]
    if e.get("date"):
        return str(e["date"])[:10], str(e["date"])[:10]
    return "", ""


def affected(db, hotel, tour):
    """Events -> [(kind, product, first date, last date)], each product once per range. Listings not in the catalogue are skipped."""
    rooms = {e["room_listing_id"] for e in hotel if e.get("kind") == "rate" and e.get("room_listing_id")}
    listings = {e["listing_id"] for e in hotel if e.get("kind") in ("upsert", "delete") and e.get("listing_id")}
    plans = [e for e in tour if e.get("kind") in ("rateplan", "upsert", "delete")]
    out = set()
    with psycopg.connect(db, connect_timeout=3) as c:
        if rooms or listings:
            out |= {("hotel", h, "", "") for (h,) in c.execute(
                "SELECT l.tbo_hotel_id FROM tbo.supplier_room r JOIN tbo.supplier_listing l USING (listing_id) WHERE r.room_listing_id = ANY(%s) AND l.tbo_hotel_id IS NOT NULL "
                "UNION SELECT tbo_hotel_id FROM tbo.supplier_listing WHERE listing_id = ANY(%s) AND tbo_hotel_id IS NOT NULL", (list(rooms), list(listings)))}
        if plans:
            ids = {str(x) for e in plans for x in ([e.get("listing_id")] + list(e.get("listing_ids") or [])) if x}
            try:
                where = {(lid, sup): p for lid, sup, p in c.execute(
                    "SELECT listing_id, supplier, product_id FROM sightseeing.supplier_listing WHERE listing_id = ANY(%s) AND product_id IS NOT NULL", (list(ids),))}
            except psycopg.errors.UndefinedTable:
                where = {}
            for e in plans:
                first, last = date_range(e) if e.get("kind") == "rateplan" else ("", "")   # a tour itself changed: every date
                for lid in {str(x) for x in [e.get("listing_id")] + list(e.get("listing_ids") or []) if x}:
                    for (l2, sup), p in where.items():
                        if l2 == lid and (not e.get("supplier") or e["supplier"] == sup):
                            out.add(("tour", p, first, last))
    return sorted(out)
