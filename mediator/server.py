"""
The mediator: one virtual schema for prices and availability of hotels and tours, over suppliers that each speak their own API.

Prices are never copied into TBO's database and trusted. Each question goes to the suppliers that sell the products, through a wrapper
per kind of supplier, and their answers become rows of one mediated table, Offer (offer.schema.json; README.md explains every field):

  GET  /offers?kind=hotel|tour&city=&products=&date=&nights=&adults=&children=&live=1
                                   every product of a city (or the products listed, comma separated) with all its offers and the best one.
                                   live=1 skips the cache. Hotels: the suppliers quote one stay only; another stay is refused with the reason
  GET  /offers/{kind}/{product_id}?date=&nights=&adults=&children=          one product
  POST /book   {"ref", "offer": <an Offer row as returned>, "accept_price_change": false, "fallback": true}
                                   asks the suppliers again first; if the supplier declines or sold out, books the next best supplier's
                                   comparable offer. The same ref always gives the same booking
  GET  /status?recent=30           searches, cache hits, supplier calls, invalidations (the last ones), latency
  GET  /schema                     the Offer schema

How a question is answered: planner.py (which suppliers, one sub-query each, all at once, 8 s limit, fusion), wrappers.py (the
suppliers' own APIs), cache.py (Redis db 1, prefix med:, invalidated from Kafka). The search service and its Redis keys are not touched.
"""
import asyncio
import json
import os
import time
from pathlib import Path

import psycopg
from aiohttp import web
from psycopg.types.json import Jsonb

from cache import Cache
from planner import Catalogue, Planner, check_query
from wrappers import Caller, HotelWrapper, TourWrapper

DB = os.environ["DATABASE_URL"]
SCHEMA = json.loads((Path(__file__).parent / "offer.schema.json").read_text())
CALLER = Caller()
W = dict(hotel=HotelWrapper(CALLER), tour=TourWrapper(CALLER))
CAT = Catalogue(DB)
CACHE = PLANNER = None
BOOKINGS = dict(asked=0, confirmed=0, with_next_best=0, declined=0, unknown=0, repeated=0, price_changed=0)
TABLE = """CREATE SCHEMA IF NOT EXISTS mediator;
CREATE TABLE IF NOT EXISTS mediator.booking (
    ref        text PRIMARY KEY,                  -- given by the caller: the same ref can never book twice
    state      text NOT NULL,                     -- booking | confirmed | declined | unknown (a supplier did not answer)
    kind       text NOT NULL, product_id text NOT NULL,
    request    jsonb NOT NULL, answer jsonb,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
)"""


def sql(query, args=()):
    with psycopg.connect(DB, connect_timeout=2) as c:
        cur = c.execute(query, args)
        return cur.fetchall() if cur.description else cur.rowcount


async def aq(*a):
    return await asyncio.to_thread(sql, *a)


BODIES = {}                                                 # id(answer) -> (answer, JSON): an answer shared by joined searches is written once


def reply(answer):
    k = id(answer)
    if BODIES.get(k, (None,))[0] is not answer:
        if len(BODIES) > 16:
            BODIES.clear()
        BODIES[k] = (answer, json.dumps(answer).encode())
    return web.Response(body=BODIES[k][1], content_type="application/json")


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else None


# ------------------------------------------------------------------ offers
async def offers(req):
    a = req.query
    kind = a.get("kind", "")
    q, err = check_query(kind, a)
    if err:
        return web.json_response({"error": err, **({"stay": dict(date="2027-01-15", nights=2, adults=2, children=0)} if kind == "hotel" else {})}, status=422)
    ids = [x for x in a.get("products", "").split(",") if x]
    if not a.get("city") and not ids:
        return web.json_response({"error": "give city or products"}, status=400)
    return reply(await PLANNER.run(kind, q, city=a.get("city") if not ids else None, ids=ids, live=a.get("live") == "1"))


async def one(req):
    kind, pid = req.match_info["kind"], req.match_info["product_id"]
    q, err = check_query(kind, req.query)
    if err:
        return web.json_response({"error": err}, status=422)
    r = await PLANNER.run(kind, q, ids=[pid], live=req.query.get("live") == "1")
    if not r["products"]:
        return web.json_response({"error": f"no supplier sells {kind} {pid}"}, status=404)
    r = dict(r)                                             # the answer may be shared with joined searches
    r["product"] = r.pop("products")[0]
    return web.json_response(r)


# ------------------------------------------------------------------ booking
def comparable(row, live, kind):
    """The next best offers from the other suppliers, best first, one per supplier. Hotels: the same room type and meals. Tours: the same
    product, date and travellers, the same start time first."""
    others = [o for o in live if o["supplier"] != row["supplier"]]
    if kind == "hotel":
        others = [o for o in others if o["option_id"] == row["option_id"]]
    others.sort(key=lambda o: (kind == "tour" and o.get("slot") != row.get("slot"), o["price_inr"]))
    seen, out = set(), []
    for o in others:
        if o["supplier"] not in seen:
            seen.add(o["supplier"])
            out.append(o)
    return out


async def book(req):
    try:
        b = await req.json()
    except ValueError:
        return web.json_response({"error": "JSON body needed"}, status=400)
    ref, row = str(b.get("ref") or ""), b.get("offer") or {}
    kind = row.get("kind")
    if len(ref) < 6 or kind not in W or not all(row.get(k) for k in ("product_id", "supplier", "listing_id", "option_id", "date")):
        return web.json_response({"error": "needs ref (6 characters or more) and offer (an Offer row from /offers)"}, status=400)
    q, err = check_query(kind, row)
    if err:
        return web.json_response({"error": err}, status=422)
    BOOKINGS["asked"] += 1
    new = await aq("INSERT INTO mediator.booking (ref, state, kind, product_id, request) VALUES (%s, 'booking', %s, %s, %s) ON CONFLICT DO NOTHING",
                   (ref, kind, row["product_id"], Jsonb(b)))
    if not new:
        BOOKINGS["repeated"] += 1
        for _ in range(150):                                # the first request may still be at the supplier
            r = await aq("SELECT state, answer FROM mediator.booking WHERE ref = %s", (ref,))
            if r and r[0][0] != "booking":
                return web.json_response(dict(r[0][1], repeated=True))
            if not r:
                break
            await asyncio.sleep(0.2)
        return web.json_response({"ref": ref, "state": "booking", "repeated": True}, status=202)
    return await asyncio.shield(asyncio.create_task(run_booking(ref, kind, row, q, b)))   # a caller that goes away does not stop it half way


async def run_booking(ref, kind, row, q, b):
    t0 = time.monotonic()
    fused = await PLANNER.run(kind, q, ids=[row["product_id"]], live=True)
    got = fused["products"][0]["offers"] if fused["products"] else []
    live = [o for o in got if o["freshness"] == "live" and o["availability"]["available"]]
    same = next((o for o in live if (o["supplier"], o["listing_id"], o["option_id"]) == (row["supplier"], row["listing_id"], row["option_id"])), None)
    tried = []
    if same is None:
        answered = fused["suppliers"].get(row["supplier"], {}).get("state") == "live"
        tried.append(dict(supplier=row["supplier"], status="sold_out" if answered else "no_answer", at="check"))
    else:
        want = row.get("price_inr")
        if want and abs(same["price_inr"] - want) > max(1.0, 0.01 * want) and not b.get("accept_price_change"):
            await aq("DELETE FROM mediator.booking WHERE ref = %s", (ref,))   # nothing was booked: the same ref may be sent again
            BOOKINGS["price_changed"] += 1
            return web.json_response(dict(ref=ref, state="price_changed", was=want, offer=same, ms=round((time.monotonic() - t0) * 1000)))
    todo = ([same] if same else []) + (comparable(row, live, kind) if b.get("fallback", True) else [])
    state, booked, sref = "declined", None, None
    for o in todo[:4]:
        a = await W[kind].book(o["supplier"], f"{ref}.{o['supplier']}", o)
        st = a.get("status")
        tried.append(dict(supplier=o["supplier"], option_id=o["option_id"], price_inr=o["price_inr"], status=st, at="book"))
        if st == "confirmed":
            state, booked, sref = "confirmed", o, a.get("ref")
            break
        if st == "unknown":
            state, booked = "unknown", o                    # it may have booked: never book a second one
            break
    out = dict(ref=ref, state=state, supplier=booked and booked["supplier"], supplier_ref=sref, offer=booked, tried=tried,
               next_best=bool(booked) and (booked["supplier"], booked["option_id"]) != (row["supplier"], row["option_id"]),
               ms=round((time.monotonic() - t0) * 1000))
    await aq("UPDATE mediator.booking SET state = %s, answer = %s, updated_at = now() WHERE ref = %s", (state, Jsonb(out), ref))
    if state != "declined":                                 # seats or rooms were taken: cached answers for that day are out of date
        try:
            await CACHE.invalidate(kind, row["product_id"], q["date"], q["date"])
        except Exception as e:                               # the cache's time limit still applies
            print("invalidate after booking:", e, flush=True)
    BOOKINGS[state] += 1
    if state == "confirmed" and out["next_best"]:
        BOOKINGS["with_next_best"] += 1
    return web.json_response(out)


# ------------------------------------------------------------------ status and start
async def status(req):
    lat, n = PLANNER.latency, max(0, min(2000, int(req.query.get("recent") or 30)))
    return web.json_response(dict(
        database=CAT.ok, cache=CACHE.ok, **PLANNER.count, supplier_calls=CALLER.calls, resting=CALLER.resting(), bookings=BOOKINGS,
        latency_ms=dict(n=len(lat), median=pct(lat, .5), p95=pct(lat, .95)),
        invalidation=dict(events_read=CACHE.events, products_invalidated=CACHE.invalidated, entries_dropped=CACHE.dropped,
                          recent=[dict(at=t, kind=k, product=p, first=f, last=l, dropped=d) for t, k, p, f, l, d in list(CACHE.recent)[-n:]] if n else []),
        suppliers=dict(hotel=sorted(W["hotel"].known), tour=sorted(W["tour"].known))))


async def schema(_):
    return web.json_response(SCHEMA)


async def refresh():
    """Suppliers of both kinds, every 5 s. The booking table is made on the first round the database answers."""
    made = False
    while True:
        try:
            if not made:
                await aq(TABLE)
                made = True
            W["hotel"].update([tuple(r) for r in await aq("SELECT code, name, base_url, mapping FROM tbo.supplier WHERE enabled ORDER BY code")])
            try:
                W["tour"].update([tuple(r) for r in await aq("SELECT code, name, base_url FROM sightseeing.supplier WHERE enabled ORDER BY code")])
            except psycopg.errors.UndefinedTable:
                W["tour"].update([])
            CAT.ok = True
        except psycopg.OperationalError:
            CAT.ok = False
        except psycopg.Error as e:
            print("suppliers:", e, flush=True)
        await asyncio.sleep(5)


@web.middleware
async def unavailable(req, handler):
    try:
        return await handler(req)
    except psycopg.OperationalError:
        return web.json_response({"error": "This needs the database, which is not reachable right now."}, status=503)


async def start(app):
    global CACHE, PLANNER
    CACHE = Cache(os.environ["REDIS_URL"])
    CACHE.follow(os.environ["KAFKA"], DB)
    PLANNER = Planner(CAT, CACHE, W)
    await CALLER.open()
    app["bg"] = asyncio.create_task(refresh())
    for _ in range(50):                                     # answer only once the suppliers are known
        if W["hotel"].known or W["tour"].known:
            break
        await asyncio.sleep(0.2)


def main():
    app = web.Application(middlewares=[unavailable])
    app.on_startup.append(start)
    app.router.add_routes([web.get("/offers", offers), web.get("/offers/{kind}/{product_id}", one), web.post("/book", book),
                           web.get("/status", status), web.get("/schema", schema)])
    web.run_app(app, port=int(os.environ.get("PORT", 8870)), print=None)


if __name__ == "__main__":
    main()
