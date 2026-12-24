"""
What a traveller uses: search, hotel page, live check, booking, sightseeing, and the before / after page.

  GET  /api/search?city=&stars=&max=&cancel=1&later=1&breakfast=1&amenity=&sort=     hotels with their best offer. &stream=1: one JSON line each
                                                                       time a supplier answers, so nobody waits for the slowest
  GET  /api/hotel/{id}             one hotel, every room compared across suppliers
  POST /api/check                  {"hotel", "offer"}  asks the supplier now: same price, new price or sold out, with the next best supplier
  POST /api/book                   {"key", "hotel", "offer", "version", "total"}
  GET  /api/tours?city=            sightseeing, one entry per product with every supplier's price
  GET  /api/compare, /api/compare/{id}    before and after merging
  GET  /api/status

Where a price comes from: Redis, if all prices of that hotel at that supplier are there. Else all suppliers are asked at the same time and given
8 seconds. For one that does not answer, its last price in PostgreSQL is shown and marked as old. Before a booking the supplier is always asked again.
"""
import asyncio
import json
import os
import time
from pathlib import Path

import psycopg
from aiohttp import ClientError, web
from psycopg.types.json import Jsonb

import rank
from cache import Cache
from content import Content, aq, photo_url
from suppliers import Suppliers

WEB, CATALOGUE = Path(__file__).parent / "web", Path(os.environ.get("CATALOGUE_DIR", "/catalogue")) / "images"
STAY = dict(check_in="2027-01-15", nights=2, adults=2)                      # what every mock supplier quotes for
CONTENT, SUPPLIERS, CACHE = Content(), Suppliers(), None
COUNT = dict(searches=0, from_cache=0, asked=0)


# ------------------------------------------------------------------ prices
async def last_known(code, listings):
    rooms = [r for i in listings for r in listings[i]]
    try:
        rows = await aq("SELECT offer_id id, room_listing_id room, supplier, version, total_inr::float8 total, board, free_cancel_h cancel_h, pay_at_hotel pay_later, available, rooms_left \"left\" "
                        "FROM offer WHERE room_listing_id=ANY(%s)", (rooms,))
    except psycopg.OperationalError:
        return []
    return [dict(r, old=True) for r in rows]


async def prices(listings, live=False):
    """listings: {listing: (supplier, rooms)}. Yields (offers so far, state of every supplier), first from the cache, then after each answer."""
    by_sup = {}
    for i, (sup, rooms) in listings.items():
        by_sup.setdefault(sup, {})[i] = list(rooms)
    cached = {} if live else await CACHE.read({i: list(rooms) for i, (_, rooms) in listings.items()})
    offers = [o for v in cached.values() for o in v]
    state, tasks = {}, {}
    for sup, own in by_sup.items():
        ask = {i: r for i, r in own.items() if i not in cached}
        COUNT["from_cache"] += len(own) - len(ask)
        COUNT["asked"] += len(ask)
        if ask:
            state[sup] = dict(state="asking", ms=None, hotels=len(own))
            tasks[asyncio.create_task(SUPPLIERS.rates(sup, sorted(ask)))] = (sup, ask)
        else:
            state[sup] = dict(state="cache", ms=0, hotels=len(own))
    if offers or not tasks:
        yield offers, state
    while tasks:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in done:
            sup, ask = tasks.pop(t)
            how, new, ms = t.result()
            if new is not None:
                asyncio.create_task(CACHE.safe_write(new, full=ask))
            else:
                new = await last_known(sup, ask)
            offers = offers + new
            state[sup] = dict(state[sup], state=how, ms=ms)
        yield offers, state


def rel(sup, vertical="hotel"):
    return CONTENT.rel.get((sup, vertical))


def shown(o, h, listing):
    rt = {r["id"]: r for r in h["room_types"]}.get(listing["rooms"].get(o["room"]))
    return dict({k: o[k] for k in ("id", "supplier", "version", "total", "board", "cancel_h", "pay_later", "left")}, room_type=rt and rt["id"], room=rt["name"] if rt else None, old=bool(o.get("old")))


def group(hotels, offers):
    """-> {hotel: [offers that can be booked]}, in TBO's room types."""
    where = {room: (h, li) for h in hotels for li in h["listings"].values() for room in li["rooms"]}
    out = {}
    for o in offers:
        if o["available"] and o["total"] and o["room"] in where:
            h, li = where[o["room"]]
            out.setdefault(h["id"], []).append(shown(o, h, li))
    return out


def summary(h):
    x = dict(n_photos=len(h["photos"]), n_amenities=len(h["amenities"]), phone=h["phone"], stars=h["stars"], address=h["address"])
    return rank.completeness(x)


def saving(o, others):
    same = [x["total"] for x in others if x["supplier"] != o["supplier"] and (x["room_type"], x["board"]) == (o["room_type"], o["board"])]
    return (max(0, min(same) - o["total"]) if same else 0), len({x["supplier"] for x in others if x["supplier"] != o["supplier"]})


def results(view, offers, f):
    by_hotel = group(view.values(), offers)
    low = {}
    for h, os_ in by_hotel.items():
        low.setdefault(round(view[h]["stars"] or 0), []).append(min(o["total"] for o in os_))
    low = {s: rank.low_price(v) for s, v in low.items()}
    out = []
    for hid, os_ in by_hotel.items():
        h = view[hid]
        ok = [o for o in os_ if (not f["cancel"] or o["cancel_h"] is not None) and (not f["later"] or o["pay_later"]) and (not f["breakfast"] or o["board"] in ("BB", "HB"))
              and (not f["max"] or o["total"] <= f["max"])]
        if not ok or (f["stars"] and round(h["stars"] or 0) not in f["stars"]) or not f["amenity"] <= {a["name"] for a in h["amenities"]}:
            continue
        listing = summary(h)
        s, parts, o = max((( *rank.score(o, low[round(h["stars"] or 0)], rel(o["supplier"]), listing), o) for o in ok), key=lambda x: (x[0], -x[2]["total"]))
        less, rivals = saving(o, os_)
        out.append(dict(id=hid, name=h["name"], locality=h["locality"], city=h["city"], stars=h["stars"], photo=h["photos"][0]["url"] if h["photos"] else None, n_photos=len(h["photos"]),
                        amenities=[a["name"] for a in h["amenities"]][:6], lat=h["lat"], lon=h["lon"], offer=o, score=s, parts=parts, suppliers=sorted({x["supplier"] for x in os_}),
                        n_offers=len(os_), reasons=rank.reasons(o, parts, rel(o["supplier"]), less, rivals)))
    keys = dict(price=lambda x: x["offer"]["total"], stars=lambda x: (-(x["stars"] or 0), x["offer"]["total"]))
    return sorted(out, key=keys.get(f["sort"], lambda x: (-x["score"], x["offer"]["total"])))


async def search(req):
    p = req.query
    city = p.get("city", "")
    f = dict(cancel=p.get("cancel") == "1", later=p.get("later") == "1", breakfast=p.get("breakfast") == "1", sort=p.get("sort", ""), max=float(p.get("max") or 0),
             stars={int(x) for x in p.get("stars", "").split(",") if x}, amenity={x for x in p.get("amenity", "").split(",") if x})
    if CONTENT.cities and city not in {c["city"] for c in CONTENT.cities}:
        return web.json_response({"error": "unknown city"}, status=404)
    t0 = time.monotonic()
    COUNT["searches"] += 1
    view = await CONTENT.city(city)
    listings = {i: (li["supplier"], li["rooms"]) for h in view.values() for i, li in h["listings"].items()}

    def answer(offers, state):
        r = results(view, offers, f)
        return dict(city=city, stay=STAY, ms=round((time.monotonic() - t0) * 1000), hotels=r, total=len(view), suppliers=state, done=all(s["state"] != "asking" for s in state.values()),
                    amenities=sorted({a["name"] for h in view.values() for a in h["amenities"]}))
    if p.get("stream") != "1":
        a = answer([], {})
        async for offers, state in prices(listings):
            last = offers, state
        return web.json_response(answer(*last) if listings else a)
    resp = web.StreamResponse(headers={"Content-Type": "application/x-ndjson", "Cache-Control": "no-cache"})
    await resp.prepare(req)
    async for offers, state in prices(listings):
        await resp.write(json.dumps(answer(offers, state)).encode() + b"\n")
    if not listings:
        await resp.write(json.dumps(answer([], {})).encode() + b"\n")
    return resp


def compare_rooms(h, offers):
    """Every room and meal plan, with each supplier's best offer for it, best first."""
    listing, rows = summary(h), {}
    for o in group([h], offers).get(h["id"], []):
        rows.setdefault((o["room_type"], o["room"], o["board"]), []).append(o)
    out = []
    for (rt, name, board), os_ in rows.items():
        low = min(o["total"] for o in os_)
        best = {}
        for o in os_:
            s, parts = rank.score(o, low, rel(o["supplier"]), listing)
            less, rivals = saving(o, os_)
            x = dict(o, score=s, parts=parts, reasons=rank.reasons(o, dict(parts, price=0), rel(o["supplier"]), less, rivals))
            if o["supplier"] not in best or best[o["supplier"]]["score"] < s:
                best[o["supplier"]] = x
        out.append(dict(room_type=rt, room=name, board=board, offers=sorted(best.values(), key=lambda x: -x["score"])))
    order = {"RO": 0, "BB": 1, "HB": 2}
    return sorted(out, key=lambda r: (min(o["total"] for o in r["offers"]), order.get(r["board"], 9)))


async def hotel_prices(h, live=False):
    offers, state = [], {}
    async for offers, state in prices({i: (li["supplier"], li["rooms"]) for i, li in h["listings"].items()}, live):
        pass
    return offers, state


async def hotel(req):
    h = await CONTENT.hotel(req.match_info["id"])
    if not h:
        return web.json_response({"error": "unknown hotel"}, status=404)
    offers, state = await hotel_prices(h)
    return web.json_response(dict({k: v for k, v in h.items() if k not in ("own", "listings")}, stay=STAY, rates=compare_rooms(h, offers), suppliers=state,
                                  reliability={s: rel(s) for s in state}, listed_by=sorted({li["supplier"] for li in h["listings"].values()})))


# ------------------------------------------------------------------ live check and booking
def find(h, offers, oid):
    return next((dict(x, score=o["score"]) for r in compare_rooms(h, offers) for o in r["offers"] if o["id"] == oid for x in [o]), None)


async def next_best(h, room_type, board, without):
    """The same room and meals from the other suppliers, asked now. Offers already refused are left out."""
    offers, _ = await hotel_prices(h, live=True)
    offers = [o for o in offers if o["id"] not in without and not o.get("old")]
    for r in compare_rooms(h, offers):
        if (r["room_type"], r["board"]) == (room_type, board):
            return r["offers"][0]
    return None


async def check(req):
    """state: same | changed | sold_out | no_answer"""
    b = await req.json()
    h = await CONTENT.hotel(b.get("hotel"))
    seen = b.get("offer") or {}
    if not h or not seen.get("id") or seen.get("supplier") not in SUPPLIERS.known:
        return web.json_response({"error": "unknown hotel or offer"}, status=404)
    how, new, ms = await SUPPLIERS.rates(seen["supplier"], offers=[seen["id"]])
    out = dict(ms=ms, supplier=seen["supplier"])
    if how == "live":
        await CACHE.safe_write(new)
        now = next(iter(group([h], new).get(h["id"], [])), None)
        if now:
            out.update(state="same" if abs(now["total"] - (seen.get("total") or 0)) < 1 else "changed", offer=now)
        else:
            out["state"] = "sold_out"
    else:
        out["state"] = "no_answer"
    if out["state"] in ("sold_out", "no_answer"):
        out["next"] = await next_best(h, seen.get("room_type"), seen.get("board"), {seen["id"]})
    return web.json_response(out)


async def book(req):
    """A demo booking at a mock supplier. The key is written down first: pressing twice, or a lost answer, cannot book twice."""
    b = await req.json()
    h, o, key = await CONTENT.hotel(b.get("hotel")), b.get("offer") or {}, str(b.get("key") or "")
    if not h or len(key) < 8 or o.get("supplier") not in SUPPLIERS.known or not o.get("id"):
        return web.json_response({"error": "needs key, hotel and offer"}, status=400)
    new = await aq("INSERT INTO booking (booking_key, state, tbo_hotel_id, offer_id, supplier, total_inr, detail) VALUES (%s,'booking',%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                   (key, h["id"], o["id"], o["supplier"], o.get("total"), Jsonb(o)))
    if not new:
        r = (await aq("SELECT state, supplier, supplier_ref ref, total_inr::float8 total FROM booking WHERE booking_key=%s", (key,)))[0]
        return web.json_response(dict(r, repeated=True))

    async def run():
        t0 = time.monotonic()
        a = await SUPPLIERS.book(o["supplier"], key, o)
        ms = round((time.monotonic() - t0) * 1000)
        state = a["status"]
        await aq("UPDATE booking SET state=%s, supplier_ref=%s, updated_at=now() WHERE booking_key=%s", ({"confirmed": "confirmed", "unknown": "unknown"}.get(state, "failed"), a.get("ref"), key))
        if state in ("confirmed", "failed", "unknown"):
            await aq("INSERT INTO booking_event (event_id, supplier, vertical, response_ms, status, price_changed_at_recheck) VALUES (%s,%s,'hotel',%s,%s,false) ON CONFLICT DO NOTHING",
                     ("L-" + key, o["supplier"], ms, "timeout" if state == "unknown" else state))
        out = dict(state=state, supplier=o["supplier"], ref=a.get("ref"), total=o.get("total"), ms=ms)
        if state in ("failed", "sold_out", "changed"):
            out["next"] = await next_best(h, o.get("room_type"), o.get("board"), {o["id"]} if state != "changed" else set())
        return web.json_response(out)
    return await asyncio.shield(asyncio.create_task(run()))                   # a browser that goes away does not stop it half way


# ------------------------------------------------------------------ sightseeing
async def tours(req):
    city = req.query.get("city", "")
    cities = await aq("SELECT city, count(*) tours FROM tour WHERE active GROUP BY 1 ORDER BY 1")
    rows = await aq("SELECT t.*, json_agg(json_build_object('id', l.listing_id, 'supplier', l.supplier, 'total', o.total_inr::float8, 'cancel_h', o.free_cancel_h, 'pay_later', o.pay_later, "
                    "'title', l.data->>'title', 'stated', (l.parsed->>'minutes') IS NOT NULL AND l.data->>'lat' IS NOT NULL)) offers FROM tour t JOIN tour_listing l USING (tour_id) JOIN tour_offer o USING (listing_id) "
                    "WHERE t.city=%s AND t.active GROUP BY t.tour_id", (city,))
    places = {a["attraction_id"]: dict(id=a["attraction_id"], name=a["name"], category=a["category"], tours=0) for a in await aq("SELECT * FROM attraction WHERE city=%s", (city,))}
    low = {}
    for t in rows:
        for a in t["attraction_ids"]:
            places[a]["tours"] += 1
        low.setdefault(tuple(t["attraction_ids"]), []).append(min(o["total"] for o in t["offers"]))
    out = []
    for t in rows:
        l = rank.low_price(low[tuple(t["attraction_ids"])])
        for o in t["offers"]:
            o["score"], o["parts"] = rank.score(o, l, rel(o["supplier"], "sightseeing"), 1.0 if o.pop("stated") else 0.5)
        os_ = sorted(t["offers"], key=lambda o: -o["score"])
        rest = [o["total"] for o in os_[1:]]
        t.update(offers=os_, score=os_[0]["score"], places=[places[a]["name"] for a in t["attraction_ids"]],
                 reasons=rank.reasons(os_[0], os_[0]["parts"], rel(os_[0]["supplier"], "sightseeing"), max(0, min(rest) - os_[0]["total"]) if rest else 0, len(rest), "tour"))
        del t["active"]
        out.append(t)
    return web.json_response(dict(cities=cities, places=sorted(places.values(), key=lambda p: -p["tours"]), tours=sorted(out, key=lambda t: -t["score"]), stay=STAY))


# ------------------------------------------------------------------ before and after
NOW = """SELECT jsonb_build_object('phone', h.phone, 'stars', h.stars, 'photos', (SELECT count(*) FROM photo p WHERE p.tbo_hotel_id=h.tbo_hotel_id),
  'amenities', (SELECT count(*) FROM amenity a WHERE a.tbo_hotel_id=h.tbo_hotel_id), 'rooms', (SELECT count(*) FROM room_type r WHERE r.tbo_hotel_id=h.tbo_hotel_id),
  'suppliers', (SELECT coalesce(jsonb_agg(l.supplier), '[]') FROM supplier_listing l WHERE l.tbo_hotel_id=h.tbo_hotel_id AND NOT l.deleted)) data, h.tbo_hotel_id FROM hotel h WHERE h.active"""


def figures(alias):
    return f"""SELECT count(*) hotels, count(*) FILTER (WHERE data->>'phone' <> '') phone, count(*) FILTER (WHERE data->>'stars' IS NOT NULL) stars, count(*) FILTER (WHERE (data->>'photos')::int > 0) with_photos,
      count(*) FILTER (WHERE (data->>'amenities')::int > 0) with_amenities, sum((data->>'photos')::int) photos, sum((data->>'amenities')::int) amenities, sum((data->>'rooms')::int) rooms,
      count(*) FILTER (WHERE jsonb_array_length(data->'suppliers') > 0) bookable, count(*) FILTER (WHERE jsonb_array_length(data->'suppliers') > 1) several FROM {alias}"""


async def compare(_):
    jobs = await aq("SELECT j.id, j.supplier, j.state, extract(epoch FROM j.created_at)::float8 at, extract(epoch FROM j.finished_at)::float8 finished FROM sync_job j WHERE EXISTS (SELECT 1 FROM merge_snapshot s WHERE s.job_id=j.id) ORDER BY j.id")
    steps = []
    if jobs:
        first = jobs[0]["id"]
        steps.append(dict(label="Before the first merge", **(await aq(figures("merge_snapshot WHERE job_id=%s"), (first,)))[0]))
        for a, b in zip(jobs, jobs[1:]):
            if a["state"] == "done" and a["finished"] <= b["at"] and a["supplier"] not in {s.get("supplier") for s in steps}:
                steps.append(dict(label=f"After merging {a['supplier']}", supplier=a["supplier"], **(await aq(figures("merge_snapshot WHERE job_id=%s"), (b["id"],)))[0]))
    steps.append(dict(label="Now", **(await aq(figures(f"({NOW}) x")))[0]))
    best = await aq("SELECT h.tbo_hotel_id id, h.name, h.city, count(l.*) suppliers, (h.own->>'phone' IS NULL)::int + (h.own->>'stars' IS NULL)::int gaps, "
                    "(SELECT count(*) FROM photo p WHERE p.tbo_hotel_id=h.tbo_hotel_id AND p.source='catalogue') photos_before, (SELECT count(*) FROM photo p WHERE p.tbo_hotel_id=h.tbo_hotel_id) photos_now, "
                    "(SELECT count(*) FROM amenity a WHERE a.tbo_hotel_id=h.tbo_hotel_id AND a.source='catalogue') amenities_before, (SELECT count(*) FROM amenity a WHERE a.tbo_hotel_id=h.tbo_hotel_id) amenities_now "
                    "FROM hotel h JOIN supplier_listing l ON l.tbo_hotel_id=h.tbo_hotel_id AND NOT l.deleted WHERE h.source='catalogue' AND h.active GROUP BY h.tbo_hotel_id "
                    "ORDER BY 5 DESC, (SELECT count(*) FROM photo p WHERE p.tbo_hotel_id=h.tbo_hotel_id AND p.source<>'catalogue') DESC, 4 DESC, h.name LIMIT 60")
    return web.json_response(dict(steps=steps, hotels=best))


async def compare_one(req):
    h = await CONTENT.hotel(req.match_info["id"])
    if not h:
        return web.json_response({"error": "unknown hotel"}, status=404)
    L = await aq("SELECT listing_id, supplier, match_prob::float8 prob, data FROM supplier_listing WHERE tbo_hotel_id=%s AND NOT deleted ORDER BY supplier", (h["id"],))
    sups = [dict(listing_id=x["listing_id"], supplier=x["supplier"], prob=x["prob"], hotel=x["data"]["hotel"], rooms=[r["room_name"] for r in x["data"].get("rooms") or []],
                 photos=[photo_url(p["url"], x["supplier"]) for p in x["data"].get("photos") or []], amenities=x["data"].get("amenities") or []) for x in L]
    own, fields = h["own"], {}
    for k in ("name", "address", "phone", "stars"):
        given = own[k] if own else None
        src = "TBO" if given not in (None, "") else next((s["supplier"] for s in sups if s["hotel"].get(k) not in (None, "")), None)
        fields[k] = dict(value=h[k], source=src)
    before = own and dict(name=own["name"], address=own["address"], phone=own["phone"], stars=own["stars"], rooms=[r["name"] for r in h["room_types"] if r["source"] == "catalogue"],
                          photos=[p["url"] for p in h["photos"] if p["source"] == "catalogue"], amenities=[a["name"] for a in h["amenities"] if a["source"] == "catalogue"])
    return web.json_response(dict(id=h["id"], city=h["city"], before=before, suppliers=sups, after=dict(fields=fields, photos=h["photos"], amenities=h["amenities"], rooms=h["room_types"])))


# ------------------------------------------------------------------ files and start
async def image(req):
    f = CATALOGUE / Path(req.match_info["file"]).name
    return web.FileResponse(f, headers={"Cache-Control": "max-age=86400"}) if f.is_file() else web.Response(status=404)


async def supplier_photo(req):
    """Suppliers are not reachable from the browser: their photos pass through here."""
    s = SUPPLIERS.known.get(req.match_info["code"])
    if not s:
        return web.Response(status=404)
    try:
        async with SUPPLIERS.s.get(f"{s[1].rstrip('/')}/images/{Path(req.match_info['file']).name}") as r:
            return web.Response(body=await r.read(), status=r.status, content_type=r.content_type, headers={"Cache-Control": "max-age=86400"} if r.status == 200 else {})
    except (ClientError, asyncio.TimeoutError, OSError):
        return web.Response(status=502)


async def status(_):
    return web.json_response(dict(database=CONTENT.db_ok, cache=CACHE.ok, prices_pushed_to_cache=CACHE.pushed, **COUNT, supplier_calls=SUPPLIERS.calls,
                                  resting=[c for c, t in SUPPLIERS.rest.items() if t > time.monotonic()], cities=CONTENT.cities,
                                  suppliers=[dict(code=s["code"], name=s["name"], history=rel(s["code"])) for s in CONTENT.suppliers]))


@web.middleware
async def unavailable(req, handler):
    try:
        return await handler(req)
    except psycopg.OperationalError:
        return web.json_response({"error": "This needs the database, which is not reachable right now. Hotel search keeps working."}, status=503)


async def start(app):
    global CACHE
    CACHE = Cache(os.environ["REDIS_URL"])
    CACHE.follow(os.environ["KAFKA"])
    await SUPPLIERS.open()
    app["bg"] = asyncio.create_task(CONTENT.refresh(SUPPLIERS.update))


async def find(req):
    """Hotels in every city whose name, area, address or chain has all the words typed; cities whose name has them. From memory, no prices."""
    words = req.query.get("q", "").lower().split()
    if not words or len("".join(words)) < 2:
        return web.json_response(dict(cities=[], hotels=[], total=0))
    q, hits = " ".join(words), []
    for c in CONTENT.cities:
        for h in (await CONTENT.city(c["city"])).values():
            name = h["name"].lower()
            if all(w in " ".join(filter(None, (name, h["locality"], h["address"], h["chain"], h["city"]))).lower() for w in words):
                rank_ = 0 if name.startswith(q) else 1 if q in name else 2
                hits.append((rank_, h["name"], dict(id=h["id"], name=h["name"], city=h["city"], locality=h["locality"], stars=h["stars"],
                                                    photo=h["photos"][0]["url"] if h["photos"] else None, suppliers=len(h["listings"]))))
    hits.sort(key=lambda x: x[:2])
    cities = [dict(city=c["city"], hotels=c["hotels"]) for c in CONTENT.cities if all(w in c["city"].lower() for w in words)]
    return web.json_response(dict(cities=cities, hotels=[x[2] for x in hits[:12]], total=len(hits)))


def main():
    app = web.Application(middlewares=[unavailable])
    app.on_startup.append(start)
    app.router.add_routes([web.get("/api/search", search), web.get("/api/hotel/{id}", hotel), web.post("/api/check", check), web.post("/api/book", book), web.get("/api/tours", tours),
                           web.get("/api/compare", compare), web.get("/api/compare/{id}", compare_one), web.get("/api/status", status), web.get("/api/find", find), web.get("/img/{file}", image),
                           web.get("/photo/{code}/{file}", supplier_photo), web.get("/", lambda _: web.FileResponse(WEB / "index.html", headers={"Cache-Control": "no-cache"})), web.static("/", WEB)])
    web.run_app(app, port=8840, print=None)


if __name__ == "__main__":
    main()
