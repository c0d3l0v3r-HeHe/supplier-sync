"""
Tour suppliers -> TBO's tour tables.      POST /merge/{code}      GET /status      GET /unmatched

A merge reads the supplier's whole list, checks it is complete, reads every tour (matching.py) and saves everything in one transaction.
All suppliers' listings are matched again each time, so the result does not depend on which supplier came first.
Tours change rarely and there are few of them: they do not go through Kafka.
"""
import asyncio
import json
import os

import psycopg
from aiohttp import ClientSession, ClientTimeout, web
from psycopg.types.json import Jsonb

import matching as M

DB = os.environ["DATABASE_URL"]
SUPPLIERS = [("X", "Tour supplier X - structured catalogue", "http://toursupplier1:8000"), ("Y", "Tour supplier Y - marketplace", "http://toursupplier2:8000"),
             ("Z", "Tour supplier Z - trade wholesaler", "http://toursupplier3:8000")]


def connect():
    return psycopg.connect(DB, options="-c search_path=tbo", row_factory=psycopg.rows.dict_row)


async def read(url):
    async with ClientSession(timeout=ClientTimeout(total=60)) as s, s.get(url + "/tours") as r:
        r.raise_for_status()
        rows = [json.loads(x) for x in (await r.text()).splitlines()]
    if len(rows) < 2 or rows[0].get("type") != "header" or rows[-1].get("type") != "end" or len(rows) - 2 != rows[0]["tours"]:
        raise ValueError("the supplier's list was cut off: nothing was changed")
    return rows[1:-1]


def save(code, rows):
    with connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(4711)")                     # one tour merge at a time
        att = c.execute("SELECT * FROM attraction").fetchall()
        places, name_of = M.Places(att), {a["attraction_id"]: a["name"] for a in att}
        cur = c.cursor()
        cur.execute("DELETE FROM tour_listing WHERE supplier=%s", (code,))
        cur.executemany("INSERT INTO tour_listing (listing_id, supplier, data, parsed) VALUES (%s,%s,%s,%s)",
                        [(r["listing_id"], code, Jsonb(r), Jsonb(M.read(r, places))) for r in rows])
        cur.executemany("INSERT INTO tour_offer (listing_id, total_inr, free_cancel_h, pay_later) VALUES (%s,%s,%s,%s)",
                        [(r["listing_id"], M.price(r), M.cancel_hours(r["cancellation"]), "later" in r["payment"].lower()) for r in rows])
        parsed = {r["listing_id"]: r["parsed"] for r in c.execute("SELECT listing_id, parsed FROM tour_listing ORDER BY listing_id")}
        link, tours, notes = M.match(parsed)
        cur.executemany("INSERT INTO tour (tour_id, city, title, attraction_ids, inclusions, private, access, minutes) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
                        "ON CONFLICT (tour_id) DO UPDATE SET title=EXCLUDED.title, active=true",
                        [(t, k[0], M.title(k, m, name_of), list(k[1]), list(k[2]), k[3], k[4], m) for t, (k, m) in tours.items()])
        cur.executemany("UPDATE tour_listing SET tour_id=%s, note=%s WHERE listing_id=%s", [(t, notes.get(i), i) for i, t in link.items()])
        cur.execute("UPDATE tour SET active=false WHERE NOT EXISTS (SELECT 1 FROM tour_listing l WHERE l.tour_id=tour.tour_id)")
        cur.execute("UPDATE tour_supplier SET merged_at=now(), note=NULL WHERE code=%s", (code,))
        return dict(supplier=code, listings=len(rows), products=len(tours), unmatched=sum(link[r["listing_id"]] is None for r in rows))


async def merge(req):
    code = req.match_info["code"]
    url = next((u for c, _, u in SUPPLIERS if c == code), None)
    if not url:
        return web.json_response({"error": f"unknown tour supplier {code}"}, status=404)
    try:
        return web.json_response(await asyncio.to_thread(save, code, await read(url)))
    except Exception as e:
        return web.json_response({"error": f"{type(e).__name__}: {e}"}, status=502)


def _status():
    with connect() as c:
        return dict(suppliers=c.execute("SELECT s.code, s.name, extract(epoch FROM s.merged_at)::float8 merged_at, count(l.listing_id) listings, count(l.tour_id) linked FROM tour_supplier s "
                                        "LEFT JOIN tour_listing l ON l.supplier=s.code GROUP BY s.code ORDER BY s.code").fetchall(),
                    **c.execute("SELECT (SELECT count(*) FROM tour WHERE active) tours, (SELECT count(*) FROM attraction) attractions, "
                                "(SELECT count(*) FROM (SELECT tour_id FROM tour_listing WHERE tour_id IS NOT NULL GROUP BY 1 HAVING count(*) > 1) x) sold_by_several").fetchone())


async def status(_):
    return web.json_response(await asyncio.to_thread(_status))


def _unmatched():
    with connect() as c:
        return c.execute("SELECT listing_id, supplier, data->>'title' title, note FROM tour_listing WHERE tour_id IS NULL ORDER BY 1").fetchall()


async def unmatched(_):
    return web.json_response(await asyncio.to_thread(_unmatched))


def main():
    with connect() as c:
        c.cursor().executemany("INSERT INTO tour_supplier (code, name, base_url) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING", SUPPLIERS)
    app = web.Application()
    app.router.add_routes([web.post("/merge/{code}", merge), web.get("/status", status), web.get("/unmatched", unmatched)])
    web.run_app(app, port=8850, print=None)


if __name__ == "__main__":
    main()
