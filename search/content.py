"""Hotels as TBO holds them, read per city and kept in memory for a few seconds. When the database is away the last copy is used."""
import asyncio
import os
import time

import psycopg

DB = os.environ["DATABASE_URL"]
FRESH_S = 5


def q(sql, args=()):
    with psycopg.connect(DB, options="-c search_path=tbo", connect_timeout=2, row_factory=psycopg.rows.dict_row) as c:
        cur = c.execute(sql, args)
        return cur.fetchall() if cur.description else cur.rowcount


async def aq(*a):
    return await asyncio.to_thread(q, *a)


def photo_url(file, source):
    return f"/img/{file}" if source == "catalogue" else f"/photo/{source}/{file.rsplit('/', 1)[-1]}"


def load_city(city):
    H = {r["tbo_hotel_id"]: dict(id=r["tbo_hotel_id"], name=r["name"], chain=r["chain"], address=r["address"], locality=r["locality"], city=city, lat=r["lat"], lon=r["lon"],
                                 phone=r["phone"], stars=r["stars"], source=r["source"], own=r["own"], photos=[], amenities=[], room_types=[], listings={})
         for r in q("SELECT * FROM hotel WHERE city=%s AND active", (city,))}
    ids = list(H)
    for r in q("SELECT tbo_hotel_id, file, source, kind FROM photo WHERE tbo_hotel_id=ANY(%s) ORDER BY source<>'catalogue', kind='facade' DESC, file", (ids,)):
        H[r["tbo_hotel_id"]]["photos"].append(dict(url=photo_url(r["file"], r["source"]), source=r["source"]))
    for r in q("SELECT tbo_hotel_id, amenity, source FROM amenity WHERE tbo_hotel_id=ANY(%s) ORDER BY amenity", (ids,)):
        H[r["tbo_hotel_id"]]["amenities"].append(dict(name=r["amenity"], source=r["source"]))
    for r in q("SELECT * FROM room_type WHERE tbo_hotel_id=ANY(%s) ORDER BY tbo_room_id", (ids,)):
        H[r["tbo_hotel_id"]]["room_types"].append(dict(id=r["tbo_room_id"], name=r["room_name"], guests=r["max_occupancy"], size=r["size_m2"], source=r["source"]))
    for r in q("SELECT l.tbo_hotel_id h, l.listing_id, l.supplier, l.match_prob, json_object_agg(r.room_listing_id, r.tbo_room_id) FILTER (WHERE r.room_listing_id IS NOT NULL) rooms "
               "FROM supplier_listing l LEFT JOIN supplier_room r USING (listing_id) WHERE l.tbo_hotel_id=ANY(%s) AND NOT l.deleted GROUP BY 1,2,3,4", (ids,)):
        H[r["h"]]["listings"][r["listing_id"]] = dict(supplier=r["supplier"], prob=r["match_prob"], rooms=r["rooms"] or {})
    return H


class Content:
    def __init__(self):
        self.city_of, self.views, self.locks, self.cities, self.suppliers, self.rel = {}, {}, {}, [], [], {}
        self.db_ok = True

    async def city(self, city):
        at, view = self.views.get(city, (0, None))
        if view is not None and time.monotonic() - at < FRESH_S:
            return view
        async with self.locks.setdefault(city, asyncio.Lock()):
            at, view = self.views.get(city, (0, None))
            if view is not None and time.monotonic() - at < FRESH_S:
                return view
            try:
                new = await asyncio.to_thread(load_city, city)
                self.db_ok = True
            except psycopg.OperationalError:
                self.db_ok = False
                if view is None:
                    raise
                new = view
            self.views[city] = (time.monotonic(), new)
            self.city_of.update({h: city for h in new})
            return new

    async def hotel(self, hid):
        city = self.city_of.get(hid) or next((r["city"] for r in await aq("SELECT city FROM hotel WHERE tbo_hotel_id=%s", (hid,))), None)
        return (await self.city(city)).get(hid) if city else None

    async def refresh(self, on_suppliers):
        """City list, suppliers and their booking history."""
        from rank import reliability
        while True:
            try:
                self.cities = await aq("SELECT city, count(*) hotels FROM hotel WHERE active GROUP BY city ORDER BY 1")
                self.suppliers = await aq("SELECT code, name, base_url, mapping FROM supplier WHERE enabled ORDER BY code")
                on_suppliers([(s["code"], s["name"], s["base_url"], s["mapping"]) for s in self.suppliers])
                self.rel = {(r["supplier"], r["vertical"]): dict(reliability(r["ok"], r["moved"], r["n"]), ms=r["ms"]) for r in await aq(
                    "SELECT supplier, vertical, count(*) n, count(*) FILTER (WHERE status='confirmed') ok, count(*) FILTER (WHERE price_changed_at_recheck) moved, "
                    "percentile_cont(0.5) WITHIN GROUP (ORDER BY response_ms)::int ms FROM booking_event GROUP BY 1,2")}
                for c in self.cities:                                      # every city once, so there is a copy if the database goes away
                    if c["city"] not in self.views:
                        await self.city(c["city"])
                self.db_ok = True
            except psycopg.OperationalError:
                self.db_ok = False
            await asyncio.sleep(5)
