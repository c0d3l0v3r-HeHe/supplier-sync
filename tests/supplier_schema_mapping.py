"""
Checks that saved schema mappings are really used.      python3 tests/supplier_schema_mapping.py      (needs a merged system; leaves it as it was)
"""
import json
import sys
import time
import urllib.request

from failures import API, SUP, check, http, intact, merge, results, settled, sh, simulators, snapshot, sql, wait
from evaluate import ROOT, url

sys.path.insert(0, str(ROOT / "common"))
import mapping as M  # noqa: E402

CONSOLE = url("CONSOLE_PORT", 8830)
LINKS = {"hotel.name": "property:info.title", "hotel.address": "property:info.street", "hotel.city": "property:info.town", "hotel.lat": "property:info.position.latitude",
         "hotel.lon": "property:info.position.longitude", "hotel.phone": "property:info.tel", "hotel.stars": "property:info.rating", "photo.file": "property:media.pictures[].href",
         "photo.width": "property:media.pictures[].w", "photo.height": "property:media.pictures[].h", "amenity.amenity": "property:facilities[].text",
         "supplier_listing.listing_id": "property:code", "supplier_listing.version": "property:revision", "supplier_room.room_listing_id": "property:units[].unitCode",
         "supplier_room.room_name": "property:units[].label", "room_type.max_occupancy": "property:units[].sleeps", "room_type.size_m2": "property:units[].area",
         "offer.offer_id": "price:rateCode", "offer.room_listing_id": "price:unit", "offer.version": "price:revision", "offer.total_inr": "price:cost.amount", "offer.board": "price:mealPlan",
         "offer.free_cancel_h": "price:cancelPolicy", "offer.pay_at_hotel": "price:settlement", "offer.available": "price:stock"}


def save(code, links):
    r = urllib.request.Request(f"{CONSOLE}/api/suppliers/{code}/mapping", data=json.dumps({"links": [dict(tbo=k, src=v) for k, v in links]}).encode(), method="PUT", headers={"Content-Type": "application/json"})
    return json.load(urllib.request.urlopen(r))


def main():
    simulators(state="pause")
    settled()
    print("The console's suggested mappings, on the three suppliers' real records")
    auto = {}
    for c, p in SUP.items():
        auto[c] = [(x["tbo"], x["src"]) for x in http(f"{CONSOLE}/api/suppliers/{c}/schema")["suggested"]]
        m = M.Mapping(c, dict(links=[dict(tbo=a, src=b) for a, b in auto[c]]))
        rows = [json.loads(x) for x in urllib.request.urlopen(f"http://127.0.0.1:{p}/db")]
        rows = [r for r in rows if r.get("kind")]
        bad = [r for r in rows if m.apply(r) != r]
        check(f"supplier {c}: every record comes out unchanged", not bad, f"{len(rows)} records, {len(bad)} different" + (f": {bad[0]} -> {m.apply(bad[0])}" if bad else ""))
    merge("A")                          # a merge decides whole cities again: compare with the state after one
    settled()
    before = snapshot()
    save("A", auto["A"])
    merge("A")
    settled()
    check("merging A through its saved mapping changes nothing", snapshot() == before)
    sql("UPDATE supplier SET mapping=NULL WHERE code='A' RETURNING 1")

    print("\nA fourth supplier with its own field names for everything")
    sh("docker", "compose", "cp", "tests/foreign_supplier.py", "ingestor:/tmp/foreign.py")
    sh("docker", "compose", "exec", "-d", "ingestor", "python", "/tmp/foreign.py")
    time.sleep(1)
    sql("""INSERT INTO supplier (code, name, base_url, feeds) VALUES ('D', 'foreign format', 'http://localhost:9001', '[{"kind":"db","url":"http://localhost:9001/db"}]') RETURNING code""")
    j = merge("D", ("failed", "done"))
    check("without a mapping its database is refused", j["state"] == "failed", j["error"])
    save("D", LINKS.items())
    merge("D")
    r = sql("SELECT count(*) n, count(d.listing_id) got, count(*) FILTER (WHERE d.tbo_hotel_id = b.tbo_hotel_id) same, count(*) FILTER (WHERE b.tbo_hotel_id IS NULL AND d.tbo_hotel_id IS NULL) held "
            "FROM supplier_listing b LEFT JOIN supplier_listing d ON d.listing_id = 'D' || substr(b.listing_id, 2) WHERE b.supplier='B' AND NOT b.deleted")[0]
    check("with it, its hotels land on the same TBO hotels as supplier B's", r["got"] == r["n"] and int(r["same"]) + int(r["held"]) >= .99 * int(r["n"]), r)
    o = sql("SELECT count(*) n, count(*) FILTER (WHERE (d.total_inr, d.board, d.free_cancel_h, d.pay_at_hotel, d.available, d.rooms_left) IS NOT DISTINCT FROM (b.total_inr, b.board, b.free_cancel_h, b.pay_at_hotel, b.available, b.rooms_left)) same "
            "FROM offer b LEFT JOIN offer d ON d.offer_id = 'D' || b.offer_id WHERE b.supplier='B'")[0]
    check("and its prices and terms are read the same", o["n"] == o["same"], o)
    check("nothing damaged", not intact(), intact() or "")

    sql("UPDATE supplier SET feeds='[{\"kind\":\"db\",\"url\":\"http://localhost:9001/empty\"}]' WHERE code='D' RETURNING 1")
    j = merge("D", ("confirm_removals",))
    http(f"{API}/jobs/{j['id']}/confirm-removals", post=True)
    wait(lambda: next(x["state"] == "done" for x in http(API + "/status")["jobs"] if x["id"] == j["id"]))
    settled()
    now = snapshot()
    check("after confirming the removal of D, everything is as before", now[0] == before[0] and now[2] == before[2], f"{len(now[0] ^ before[0])} groups, {len(now[2] ^ before[2])} prices different")
    for t, c in (("supplier_listing", "supplier"), ("listing_route", "supplier"), ("sync_job", "supplier"), ("supplier", "code")):
        sql(f"DELETE FROM {t} WHERE {c}='D' RETURNING 1")
    simulators(state="resume", rate=5)
    print(f"\n{sum(results)} of {len(results)} passed")
    raise SystemExit(not all(results))


if __name__ == "__main__":
    main()
