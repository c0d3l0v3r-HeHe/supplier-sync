"""
Hotels through the mediator: the hotel wrapper against the suppliers' own answers, currency, best offer, the one stay they quote,
the cache, and booking (same ref twice, next best supplier).        python3 tests/mediator/test_hotels.py
"""
import json
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from helpers import HOTEL, MED, ROOT, Results, flush_mediator_cache, get, http, median, sql, status  # noqa: E402

sys.path.insert(0, str(ROOT / "common"))
import offers as O  # noqa: E402
from mapping import Mapping  # noqa: E402

CITY = "Goa"
NORMAL = {"A": dict(live_ms=300, live_fail=.01, live_slow=0, book_fail=.03), "B": dict(live_ms=600, live_fail=.02, live_slow=.01, book_fail=.08),
          "C": dict(live_ms=1200, live_fail=.04, live_slow=.03, book_fail=.15)}


def supplier(code, **k):
    http(f"{HOTEL[code]}/simulator?" + "&".join(f"{a}={b}" for a, b in k.items()), body={})


def quiet():
    """Prices stand still and the suppliers answer every time, so that answers can be compared."""
    for c in HOTEL:
        supplier(c, state="pause", live_fail=0, live_slow=0, book_fail=0)


def normal():
    for c in HOTEL:
        supplier(c, state="resume", rate=5, **NORMAL[c])


def expected(city):
    """The suppliers asked directly, read with their saved mapping and converted by common/offers.py: {offer_id: total INR}."""
    rows = sql("SELECT l.supplier, l.listing_id, r.room_listing_id FROM tbo.hotel h JOIN tbo.supplier_listing l ON l.tbo_hotel_id = h.tbo_hotel_id AND NOT l.deleted "
               "JOIN tbo.supplier_room r ON r.listing_id = l.listing_id WHERE h.city = %s AND h.active", (city,))
    maps = {c: Mapping(c, m) for c, m in sql("SELECT code, mapping FROM tbo.supplier")}
    rooms, out, raw = {r[2] for r in rows}, {}, {}
    for code in HOTEL:
        ids = sorted({r[1] for r in rows if r[0] == code})
        a = http(HOTEL[code] + "/rates", {"listings": ids})[1]
        for e in a["offers"]:
            x = maps[code].apply(e)
            if x and x["room_listing_id"] in rooms:
                c = O.convert(x)
                out[c["id"]] = c
                raw[c["id"]] = x["offer"]
    return out, raw


def run(R):
    S = "Hotels: wrapper and fusion"
    print(S)
    quiet()
    time.sleep(2)
    flush_mediator_cache()
    st, a, ms_live = get("/offers", kind="hotel", city=CITY)
    want, raw = expected(CITY)
    got = {o["booking"]["offer_id"]: o for p in a["products"] for o in p["offers"]}
    R.check(S, "every supplier answered live", all(s["state"] == "live" for s in a["suppliers"].values()), a["suppliers"])
    same = [i for i in want if i in got and abs((got[i]["price_inr"] or 0) - (want[i]["total"] or 0)) < 0.01]
    R.check(S, "same offers and the same INR totals as the suppliers' own answers read with common/offers.py", len(same) == len(want) == len(got),
            f"{len(same)} equal of {len(want)} expected, {len(got)} returned")
    terms = all(got[i]["free_cancel_h"] == want[i]["cancel_h"] and got[i]["pay_later"] == want[i]["pay_later"] and got[i]["availability"]["available"] == want[i]["available"]
                for i in same)
    R.check(S, "cancellation hours, pay later and availability as common/offers.py reads them", terms)
    usd = [i for i in same if raw[i].get("currency") == "USD"]
    by_hand = [i for i in usd if abs(got[i]["price_inr"] - round(float(raw[i]["price"]) * 85 * (2 if "night" in raw[i]["price_basis"].lower() else 1)
                                                             * (1.12 if str(raw[i].get("taxes")).lower().startswith("excl") else 1), 2)) < 0.01]
    R.check(S, "USD prices: price x 85, x 2 nights when per night, +12% when taxes are excluded", usd and len(by_hand) == len(usd), f"{len(by_hand)} of {len(usd)} USD offers")
    best_ok = all(p["best"] is None or p["best"]["price_inr"] == min(o["price_inr"] for o in p["offers"] if o["availability"]["available"] and o["price_inr"] is not None)
                  for p in a["products"])
    R.check(S, "best offer of each hotel is its cheapest bookable offer", best_ok)
    several = sum(1 for p in a["products"] if len({o["supplier"] for o in p["offers"]}) > 1)
    R.number("hotels.city", CITY)
    R.number("hotels.products", len(a["products"]))
    R.number("hotels.offers", len(got))
    R.number("hotels.products_with_several_suppliers", several)
    schema = http(MED + "/schema")[1]
    need = set(schema["required"])
    R.check(S, "every row has every field of offer.schema.json", all(need <= set(o) and set(schema["properties"]["availability"]["required"]) <= set(o["availability"])
                                                                      for o in got.values()))

    S = "Hotels: the one stay"
    print(S)
    bad = [get("/offers", kind="hotel", city=CITY, date="2027-02-01")[0], get("/offers", kind="hotel", city=CITY, nights=3)[0], get("/offers", kind="hotel", city=CITY, adults=3)[0]]
    st2, a2, _ = get("/offers", kind="hotel", city=CITY, date="2027-01-15", nights=2, adults=2, children=0)
    R.check(S, "another date, nights or travellers: refused with the reason (422)", bad == [422, 422, 422], bad)
    R.check(S, "the stay they quote, written out: answered", st2 == 200)

    S = "Hotels: cache"
    print(S)
    calls0 = dict(status()["supplier_calls"])
    times = []
    for _ in range(5):
        st3, a3, ms = get("/offers", kind="hotel", city=CITY)
        times.append(ms)
    calls1 = status()["supplier_calls"]
    asked = sum(calls1.get(k, 0) - calls0.get(k, 0) for k in calls1 if k.startswith("hotel:"))
    fresh = {o["freshness"] for p in a3["products"] for o in p["offers"]}
    R.check(S, "the same search again: every entry from the cache, no supplier asked", a3["cache"]["from_cache"] == a3["cache"]["entries"] and asked == 0,
            f"{a3['cache']['from_cache']} of {a3['cache']['entries']} entries, {asked} supplier calls")
    R.check(S, "cached rows say so (freshness cached)", fresh == {"cached"}, fresh)
    R.number("hotels.latency_first_search_ms", round(ms_live))
    R.number("hotels.latency_cached_median_ms", median(times))
    pid = a["products"][0]["product_id"]
    st4, one, _ = get(f"/offers/hotel/{pid}")
    R.check(S, "one hotel: GET /offers/hotel/{id}", st4 == 200 and one["product"]["product_id"] == pid and one["product"]["offers"])

    S = "Hotels: booking"
    print(S)
    pick = None
    for p in a["products"]:
        opts = {}
        for o in p["offers"]:
            if o["availability"]["available"]:
                opts.setdefault(o["option_id"], {}).setdefault(o["supplier"], o)
        for opt, by in opts.items():
            if len(by) > 1:
                pick = sorted(by.values(), key=lambda o: o["price_inr"])
                break
        if pick:
            break
    R.check(S, "a room and meals sold by two suppliers", pick, pick and pick[0]["option_id"])
    if not pick:
        return
    ref = "t-" + uuid.uuid4().hex[:10]
    with ThreadPoolExecutor(10) as ex:
        answers = list(ex.map(lambda _: http(MED + "/book", {"ref": ref, "offer": pick[0]})[1], range(10)))
    states = {x.get("state") for x in answers}
    refs = {x.get("supplier_ref") for x in answers}
    rows = sql("SELECT count(*) FROM mediator.booking WHERE ref = %s", (ref,))[0][0]
    at_supplier = http(HOTEL[pick[0]["supplier"]] + f"/book?key={ref}.{pick[0]['supplier']}")[1]
    R.check(S, "the same ref 10 times at once: one booking, the same answer each time",
            states == {"confirmed"} and len(refs) == 1 and rows == 1 and at_supplier.get("ref") in refs, f"{states}, refs {refs}, supplier says {at_supplier}")
    first, second = pick[0], pick[1]
    supplier(first["supplier"], book_fail=1)
    ref2 = "t-" + uuid.uuid4().hex[:10]
    b = http(MED + "/book", {"ref": ref2, "offer": first})[1]
    supplier(first["supplier"], book_fail=0)
    R.check(S, "the supplier declines: booked at the next best supplier, same room and meals",
            b.get("state") == "confirmed" and b.get("next_best") and b["offer"]["supplier"] != first["supplier"] and b["offer"]["option_id"] == first["option_id"],
            json.dumps(b.get("tried")))


def main():
    R = Results()
    try:
        run(R)
    finally:
        normal()
    print(f"\n{sum(c[2] for c in R.checks)} of {len(R.checks)} passed")
    return R


if __name__ == "__main__":
    raise SystemExit(not all(c[2] for c in main().checks))
