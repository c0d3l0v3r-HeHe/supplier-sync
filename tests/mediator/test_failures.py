"""
The mediator when suppliers are slow, down or decline, and under load: late and failed suppliers, last known prices, resting, booking
(the same ref at once, next best supplier, declines, price changes, no answer), the cache under repeated and concurrent searches, and
hotel price changes from the feeds.          python3 tests/mediator/test_failures.py
"""
import json
import random
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import test_hotels as H  # noqa: E402
from helpers import MED, ROOT, STUB, Results, flush_mediator_cache, get, get_raw, http, median, pct, sql, status, stub, stub_calls, wait  # noqa: E402

GOA = dict(kind="tour", city="Goa")


def control(code, **k):
    return stub(code, "/control", k)


def rows(a):
    return {(o["supplier"], o["listing_id"], o["option_id"]): o for p in a["products"] for o in p["offers"]}


def by_supplier(a):
    out = {}
    for p in a["products"]:
        for o in p["offers"]:
            out.setdefault(o["supplier"], set()).add(o["freshness"])
    return out


def book(offer, ref=None, **k):
    return http(MED + "/book", dict(ref=ref or "t-" + uuid.uuid4().hex[:10], offer=offer, **k))[1]


def calls(kind):
    return sum(v for k, v in status()["supplier_calls"].items() if k.startswith(kind + ":"))


def stats(code):
    return stub(code, "/stats")


def slow_and_down(R):
    S = "Failures: a slow supplier"
    print(S)
    d = "2027-02-24"
    get("/offers", **GOA, date=d)                                   # every supplier answers once: last known prices exist
    control("STUB-Q", delay_s=10)
    st, a, ms = get("/offers", **GOA, date=d, live=1)
    f = by_supplier(a)
    R.check(S, "STUB-Q answers after 10 s: marked late, the others answered, all within the 8 s limit",
            a["suppliers"]["STUB-Q"]["state"] == "late" and a["suppliers"]["STUB-P"]["state"] == a["suppliers"]["STUB-R"]["state"] == "live" and ms < 8600,
            f"{round(ms)} ms, {({k: v['state'] for k, v in a['suppliers'].items()})}")
    R.check(S, "its last known prices are shown, marked last_known; the others' are live", f.get("STUB-Q") == {"last_known"} and f["STUB-P"] == f["STUB-R"] == {"live"}, f)
    R.number("failures.slow_supplier_search_ms", round(ms))
    st, b, ms2 = get("/offers", **GOA, date="2027-02-25")             # a question it never answered
    failed = [o for o in rows(b).values() if o["supplier"] == "STUB-Q"]
    R.check(S, "a day it never answered for: one failed row per product it sells, no price", failed and all(o["freshness"] == "failed" and o["price_inr"] is None for o in failed),
            f"{len(failed)} rows")
    control("STUB-Q")
    get("/offers", **GOA, date=d, live=1)                           # answers again: its failures are forgotten

    S = "Failures: a supplier down"
    print(S)
    control("STUB-R", down=True)
    seen, times = [], []
    for _ in range(4):
        c0 = status()["supplier_calls"].get("tour:STUB-R", 0)
        st, a, ms = get("/offers", **GOA, date=d, live=1)
        c1 = status()["supplier_calls"].get("tour:STUB-R", 0)
        seen.append((a["suppliers"]["STUB-R"]["state"], c1 - c0))
        times.append(ms)
    R.check(S, "connection dropped: failed at once, last known prices marked old, the others live",
            seen[0] == ("failed", 1) and by_supplier(a).get("STUB-R") == {"last_known"} and by_supplier(a)["STUB-P"] == {"live"}, seen)
    R.check(S, "after 3 failures in a row it rests: not asked at all", seen[3] == ("resting", 0) and "tour:STUB-R" in status()["resting"], seen)
    R.number("failures.search_with_supplier_down_ms_median", median(times))
    control("STUB-R")
    t0 = time.monotonic()
    back = wait(lambda: get("/offers", **GOA, date=d, live=1)[1]["suppliers"]["STUB-R"]["state"] == "live", 40, 1)
    R.check(S, "back up: asked again once its 20 s rest is over", back, f"{round(time.monotonic() - t0, 1)} s after it came back")
    control("STUB-Q", fail=True)
    st, a, _ = get("/offers", **GOA, date=d, live=1)
    R.check(S, "an HTTP 503: failed, last known prices", a["suppliers"]["STUB-Q"]["state"] == "failed" and by_supplier(a).get("STUB-Q") == {"last_known"})
    control("STUB-Q")
    get("/offers", **GOA, date=d, live=1)

    S = "Failures: hotel suppliers"
    print(S)
    H.quiet()
    flush_mediator_cache()                                          # nothing in Redis: last known has to come from TBO's database
    H.supplier("C", live_fail=1)
    st, a, ms = get("/offers", kind="hotel", city="Goa")
    H.supplier("C", live_fail=0)
    c_rows = [o for p in a["products"] for o in p["offers"] if o["supplier"] == "C"]
    saved = {r[0]: float(r[1]) for r in sql("SELECT offer_id, total_inr FROM tbo.offer WHERE supplier = 'C' AND offer_id = ANY(%s)", ([o["booking"]["offer_id"] for o in c_rows],))}
    R.check(S, "supplier C fails, nothing cached: the prices the feeds saved in TBO's database, marked last_known",
            a["suppliers"]["C"]["state"] == "failed" and c_rows and all(o["freshness"] == "last_known" and abs(o["price_inr"] - saved[o["booking"]["offer_id"]]) < .01 for o in c_rows),
            f"{len(c_rows)} rows")
    H.supplier("B", live_slow=1)                                    # every answer takes 9 to 12 s
    st, a, ms = get("/offers", kind="hotel", city="Goa", live=1)
    H.supplier("B", live_slow=0)
    f = by_supplier(a)
    R.check(S, "supplier B takes 10 s: late, its last known prices from the cache; A and C live, within 8 s",
            a["suppliers"]["B"]["state"] == "late" and f.get("B") == {"last_known"} and f["A"] == f["C"] == {"live"} and ms < 8600, f"{round(ms)} ms")
    R.number("failures.slow_hotel_supplier_search_ms", round(ms))


def booking(R):
    S = "Booking"
    print(S)
    d = "2027-03-10"
    a = get("/offers", kind="tour", products="STUB-T05", date=d, adults=2)[1]
    o = rows(a)[("STUB-P", "SP-05", "STD@09:00")]
    b0 = stats("STUB-P")
    ref = "t-" + uuid.uuid4().hex[:10]
    with ThreadPoolExecutor(20) as ex:
        ans = list(ex.map(lambda _: book(o, ref), range(20)))
    b1 = stats("STUB-P")
    later = book(o, ref)
    R.check(S, "the same ref 20 times at once: one booking at the supplier, the same answer every time",
            {x["state"] for x in ans} == {"confirmed"} and len({x["supplier_ref"] for x in ans}) == 1 and b1["book_calls"] - b0["book_calls"] == 1 and b1["confirmed"] - b0["confirmed"] == 1,
            f"{b1['book_calls'] - b0['book_calls']} supplier calls")
    R.check(S, "the same ref again later: the first answer, marked repeated", later.get("repeated") and later["supplier_ref"] == ans[0]["supplier_ref"])
    left = rows(get("/offers", kind="tour", products="STUB-T05", date=d, adults=2)[1])[("STUB-P", "SP-05", "STD@09:00")]["availability"]["left"]
    R.check(S, "its seats are taken once: 12 - 2 = 10 left", left == 10, left)

    q = rows(a)[("STUB-Q", "SQ-05", "STD@09:00")]
    control("STUB-Q", decline_next=1)
    x = book(q)
    R.check(S, "the supplier declines: the next best supplier, same start time, is booked",
            x["state"] == "confirmed" and x["next_best"] and x["offer"]["slot"] == "09:00" and x["tried"][0] == dict(supplier="STUB-Q", option_id="STD@09:00",
                                                                                                                   price_inr=q["price_inr"], status="declined", at="book"),
            [(t["supplier"], t["status"]) for t in x["tried"]])
    control("STUB-Q")

    n0 = stats("STUB-R")["book_calls"]
    r = rows(a)[("STUB-R", "SR-05", "STD@14:00")]
    ref = "t-" + uuid.uuid4().hex[:10]
    y = book(dict(r, price_inr=round(r["price_inr"] * 0.8, 2)), ref)
    z = book(r, ref)
    R.check(S, "the price moved since the search: price_changed, nothing booked, and the same ref can be sent again",
            y["state"] == "price_changed" and abs(y["offer"]["price_inr"] - r["price_inr"]) < .01 and z["state"] == "confirmed" and stats("STUB-R")["book_calls"] - n0 == 1,
            (y["state"], z["state"]))

    for c in STUB:
        control(c, decline_share=0.3)
    random.seed(7)
    first = second = none = 0
    for i in range(36):
        day = f"2027-08-{1 + i % 28:02d}"
        pid = random.choice(["STUB-T01", "STUB-T03", "STUB-T05", "STUB-T07"])
        opts = [o for o in rows(get("/offers", kind="tour", products=pid, date=day, adults=1)[1]).values() if o["availability"]["available"] and o["option_id"].startswith("STD")]
        if not opts:
            continue
        res = book(min(opts, key=lambda o: o["price_inr"]))
        if res["state"] == "confirmed":
            first += not res["next_best"]
            second += res["next_best"]
        else:
            none += 1
    for c in STUB:
        control(c)
    n = first + second + none
    R.check(S, "suppliers declining 30% of bookings: the next best supplier saves most of the rest", n and (first + second) / n >= 0.85,
            f"{first} first supplier, {second} next best, {none} not booked, of {n}")
    R.number("booking.declining_30pct.first_supplier_share", round(first / n, 3) if n else None)
    R.number("booking.declining_30pct.with_next_best_share", round((first + second) / n, 3) if n else None)

    o = rows(get("/offers", kind="tour", products="STUB-T01", date="2027-03-17", adults=1)[1])[("STUB-P", "SP-01", "STD@14:00")]
    others0 = {c: stats(c)["book_calls"] for c in ("STUB-Q", "STUB-R")}
    control("STUB-P", book_delay_s=10)
    t0 = time.monotonic()
    u = book(o)
    control("STUB-P")
    others1 = {c: stats(c)["book_calls"] for c in ("STUB-Q", "STUB-R")}
    R.check(S, "the supplier does not answer a booking: unknown, and no other supplier is booked", u["state"] == "unknown" and others0 == others1,
            f"{u['state']} after {round(time.monotonic() - t0, 1)} s")


def load(R):
    S = "Load and cache"
    print(S)
    H.quiet()
    for c in STUB:
        stub(c, "/reset", {})
    flush_mediator_cache()

    def many(n, **q):
        """n identical searches at once. Timed to the last byte; the answers are read afterwards."""
        with ThreadPoolExecutor(n) as ex:
            out = list(ex.map(lambda _: get_raw("/offers", **q), range(n)))
        return [x[2] for x in out], [(s, json.loads(b), ms) for s, b, ms in out]

    s0, c0 = stub_calls(), calls("tour")
    t, out = many(100, **GOA, date="2027-09-15", adults=2)
    s1 = stub_calls()
    R.check(S, "100 identical tour searches at once: each supplier asked once", sum(s1.values()) - sum(s0.values()) == 3 and all(x[0] == 200 for x in out),
            f"{sum(s1.values()) - sum(s0.values())} supplier calls")
    R.number("load.tours_100_at_once.supplier_calls", sum(s1.values()) - sum(s0.values()))
    R.number("load.tours_100_at_once.latency_ms", dict(median=median(t), p95=pct(t, .95), max=round(max(t), 1)))
    t, out = many(100, **GOA, date="2027-09-15", adults=2)
    s2 = stub_calls()
    R.check(S, "100 more: all from the cache", s2 == s1 and all(x[1]["cache"]["from_cache"] == x[1]["cache"]["entries"] for x in out))
    R.number("load.tours_100_cached.latency_ms", dict(median=median(t), p95=pct(t, .95), max=round(max(t), 1)))

    h0 = dict(status()["supplier_calls"])
    t, out = many(100, kind="hotel", city="Jaipur")
    h1 = status()["supplier_calls"]
    d = {k: h1.get(k, 0) - h0.get(k, 0) for k in h1 if k.startswith("hotel:")}
    R.check(S, "100 identical hotel searches at once (Jaipur): each hotel supplier asked once", sum(d.values()) == 3 and all(x[0] == 200 for x in out), d)
    R.number("load.hotels_100_at_once.products", len(out[0][1]["products"]))
    R.number("load.hotels_100_at_once.supplier_calls", sum(d.values()))
    R.number("load.hotels_100_at_once.latency_ms", dict(median=median(t), p95=pct(t, .95), max=round(max(t), 1)))
    t, out = many(100, kind="hotel", city="Jaipur")
    R.number("load.hotels_100_cached.latency_ms", dict(median=median(t), p95=pct(t, .95), max=round(max(t), 1)))

    questions = [dict(**GOA if i % 2 else dict(kind="tour", city="Jaipur"), date=f"2027-10-{1 + i // 2:02d}", adults=1 + i % 3, children=i % 2) for i in range(30)]
    random.seed(11)
    picks = [random.choice(questions) for _ in range(300)]
    st0, s0 = status(), stub_calls()
    with ThreadPoolExecutor(10) as ex:
        out = list(ex.map(lambda q: get_raw("/offers", **q), picks))
    st1, s1 = status(), stub_calls()
    hit = st1["entries_from_cache"] - st0["entries_from_cache"]
    asked = st1["entries_asked"] - st0["entries_asked"]
    t = [x[2] for x in out]
    distinct = len({tuple(sorted(q.items())) for q in picks})
    R.check(S, f"300 searches over {distinct} different questions, 10 at a time: the cache answers the repeats", hit / (hit + asked) >= 0.85,
            f"{hit} of {hit + asked} entries from the cache, {sum(s1.values()) - sum(s0.values())} supplier calls")
    R.number("load.repeated_300.entry_hit_rate", round(hit / (hit + asked), 3))
    R.number("load.repeated_300.supplier_calls", sum(s1.values()) - sum(s0.values()))
    R.number("load.repeated_300.distinct_questions", distinct)
    R.number("load.repeated_300.latency_ms", dict(median=median(t), p95=pct(t, .95)))


def hotel_feed(R):
    S = "Hotel prices from the feeds drop cached searches"
    print(S)
    H.quiet()
    time.sleep(3)
    flush_mediator_cache()
    city = "Jaipur"
    get("/offers", kind="hotel", city=city)
    ids = {p["product_id"] for p in get("/offers", kind="hotel", city=city)[1]["products"]}
    st0 = status()
    t0 = time.time()
    H.supplier("A", state="resume", rate=20)
    time.sleep(5)
    H.supplier("A", state="pause")
    ev = [status()["invalidation"]["events_read"]]
    while True:                                                     # until the last events are in
        time.sleep(2)
        ev.append(status()["invalidation"]["events_read"])
        if ev[-1] == ev[-2]:
            break
    time.sleep(2)                                                   # the workers save the same events to TBO's database
    recent = http(MED + "/status?recent=2000")[1]["invalidation"]["recent"]
    dropped = {r["product"] for r in recent if r["at"] >= t0 - 0.5 and r["kind"] == "hotel"} & ids
    changed = {h for (h,) in sql("SELECT DISTINCT l.tbo_hotel_id FROM tbo.offer o JOIN tbo.supplier_room r USING (room_listing_id) JOIN tbo.supplier_listing l USING (listing_id) "
                                 "JOIN tbo.hotel h ON h.tbo_hotel_id = l.tbo_hotel_id WHERE o.updated_at >= to_timestamp(%s) AND h.city = %s", (t0 - 0.5, city))}
    a = get("/offers", kind="hotel", city=city)[1]
    empty = {p["product_id"] for p in a["products"] if not p["offers"]}         # no supplier has an offer: nothing to tell apart
    asked = {p["product_id"] for p in a["products"] if any(o["freshness"] == "live" for o in p["offers"])}
    cached = {p["product_id"] for p in a["products"] if p["offers"] and all(o["freshness"] == "cached" for o in p["offers"])}
    R.check(S, "every Jaipur hotel whose price changed was asked again, not served from the cache", changed and changed <= asked,
            f"{len(changed)} changed in TBO's database, {len(asked)} asked again, {len(dropped)} dropped by events")
    R.check(S, "only those: the others still came from the cache", asked == dropped - empty and cached == ids - dropped - empty,
            f"{len(cached)} of {len(ids)} hotels from the cache")
    R.number("feeds.events_read", ev[-1] - st0["invalidation"]["events_read"])
    R.number("feeds.jaipur_hotels_dropped", len(dropped))
    R.number("feeds.jaipur_hotels_kept", len(cached))


def redis_alone(R):
    import subprocess
    S = "Search's Redis keys left alone"
    print(S)
    sh = lambda *c: subprocess.run(["docker", "compose", "exec", "-T", "redis", "redis-cli", *c], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    keys = sh("-n", "1", "--scan", "--count", "1000").split()
    R.check(S, "every key of the mediator is in Redis database 1 and starts with med:", keys and all(k.startswith("med:") for k in keys), f"{len(keys)} keys")
    R.check(S, "database 0 (the search service's) has nothing from the mediator", not any(k.startswith("med:") for k in sh("-n", "0", "--scan", "--count", "1000").split()))


def run(R):
    try:
        slow_and_down(R)
        booking(R)
        load(R)
        hotel_feed(R)
        redis_alone(R)
    finally:
        for c in STUB:
            control(c)
        H.normal()


def main():
    R = Results()
    run(R)
    print(f"\n{sum(c[2] for c in R.checks)} of {len(R.checks)} passed")
    return R


if __name__ == "__main__":
    raise SystemExit(not all(c[2] for c in main().checks))
