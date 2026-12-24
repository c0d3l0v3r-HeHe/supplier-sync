"""
Tours through the mediator, for any date and number of travellers, end to end through the three stub tour suppliers: prices against
the rate plans (seasons, child prices, currencies), weekdays, closed dates, adults-only options, seats running out after bookings, the
cache, and invalidation after a rate plan change sent on Kafka.          python3 tests/mediator/test_tours.py
"""
import datetime
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import stub_data as D  # noqa: E402
from helpers import MED, STUB, Results, flush_mediator_cache, get, http, median, publish, status, stub, stub_calls, wait  # noqa: E402

DATES = ["2027-02-10", "2026-12-28", "2027-01-26", "2027-03-02", "2027-03-25", "2027-07-04"]
PAX = [(1, 0), (2, 0), (2, 2), (4, 1)]
DAYS = ["Mondays", "Tuesdays", "Wednesdays", "Thursdays", "Fridays", "Saturdays", "Sundays"]


def oracle(city, date, adults, children, booked=None):
    """What every row should say, worked out from the rate plans here and not by the stub: {(supplier, listing, option@slot): (available, reason, INR)}."""
    booked, out = booked or {}, {}
    day = datetime.date.fromisoformat(date).weekday()
    for code, s in D.SUPPLIERS.items():
        for lid, plan in D.listings(code).items():
            if plan["city"] != city:
                continue
            f = 1.0
            for a, b, x in plan["seasons"]:
                if a <= date <= b:
                    f = x
            for o in plan["options"]:
                for slot in o["slots"]:
                    left = o["seats"] - booked.get((lid, o["option_id"], date, slot), 0)
                    if children and o["child"] is None:
                        p, why = None, "adults only"
                    else:
                        p = round((o["adult"] * adults + (o["child"] or 0) * children) * f, 2)
                        why = None
                    if day not in plan["weekdays"]:
                        why = f"does not run on {DAYS[day]}"
                    elif date in plan["closed"]:
                        why = "closed on this date"
                    elif why is None and adults + children > left:
                        why = f"only {left} seats left" if left else "sold out"
                    inr = None if p is None else round(p * D.FX[s["currency"]], 2)
                    out[(code, lid, f"{o['option_id']}@{slot}")] = (why is None, why, inr)
    return out


def rows(a):
    return {(o["supplier"], o["listing_id"], o["option_id"]): o for p in a["products"] for o in p["offers"]}


def book(offer, ref=None, **k):
    return http(MED + "/book", dict(ref=ref or "t-" + uuid.uuid4().hex[:10], offer=offer, **k))[1]


def run(R):
    for c in STUB:
        stub(c, "/reset", {})
    flush_mediator_cache()

    S = "Tours: any date and any number of travellers"
    print(S)
    bad, n, times, reasons = [], 0, [], {}
    for city in ("Goa", "Jaipur"):
        for date in DATES:
            for adults, children in PAX:
                st, a, ms = get("/offers", kind="tour", city=city, date=date, adults=adults, children=children)
                times.append(ms)
                want, got = oracle(city, date, adults, children), rows(a)
                if set(want) != set(got):
                    bad.append((city, date, adults, children, "rows", len(want), len(got)))
                    continue
                for k, (ok, why, inr) in want.items():
                    o = got[k]
                    n += 1
                    reasons[why] = reasons.get(why, 0) + 1
                    if o["availability"]["available"] != ok or o["availability"]["reason"] != why or (inr is not None and abs((o["price_inr"] or 0) - inr) > 0.01):
                        bad.append((city, date, adults, children, k, o["availability"], o["price_inr"], (ok, why, inr)))
                for p in a["products"]:
                    ok_rows = [o for o in p["offers"] if o["availability"]["available"]]
                    if (p["best"] or {}).get("price_inr") != (min(o["price_inr"] for o in ok_rows) if ok_rows else None):
                        bad.append((city, date, adults, children, "best", p["product_id"]))
    R.check(S, f"{n} rows over 2 cities x {len(DATES)} dates x {len(PAX)} traveller mixes: price in INR, available and reason as the rate plans say", not bad and n > 0,
            bad[:3] if bad else f"{n} rows")
    R.number("tours.rows_checked", n)
    R.number("tours.rows_by_reason", {str(k): v for k, v in sorted(reasons.items(), key=lambda x: str(x[0]))})
    R.number("tours.latency_live_median_ms", median(times))

    def price(code, lid, opt, date, adults=2, children=0):
        a = get("/offers", kind="tour", products=D.product_id(int(lid[-2:])), date=date, adults=adults, children=children)[1]
        return rows(a)[(code, lid, opt)]

    base = price("STUB-P", "SP-04", "STD@09:00", "2027-02-10")["price_inr"]
    high = price("STUB-P", "SP-04", "STD@09:00", "2026-12-28")["price_inr"]
    R.check(S, "season: STUB-P's high season (20 Dec - 5 Jan) is 1.30 x", abs(high - round(base * 1.3, 2)) <= 0.02, f"{base} -> {high}")
    low = price("STUB-Q", "SQ-04", "STD@09:00", "2027-07-07")["price_inr"]
    q_base = price("STUB-Q", "SQ-04", "STD@09:00", "2027-02-10")["price_inr"]
    R.check(S, "season: STUB-Q's low season (Jun - Sep) is 0.80 x, in USD converted at 85", abs(low - round(q_base * 0.8, 2)) <= 0.9, f"{q_base} -> {low}")
    kids = price("STUB-P", "SP-04", "STD@09:00", "2027-02-10", 2, 2)["price_inr"]
    R.check(S, "children half price: 2 adults + 2 children = 1.5 x 2 adults", abs(kids - base * 1.5) <= 1, f"{base} -> {kids}")
    pvt = price("STUB-P", "SP-04", "PVT@10:00", "2027-02-10", 2, 1)
    R.check(S, "an adults-only option with a child: not available, reason given", pvt["availability"] == dict(available=False, left=6, reason="adults only"), pvt["availability"])
    sun = price("STUB-R", "SR-01", "STD@09:00", "2027-07-04")
    R.check(S, "weekday: STUB-R never runs on Sundays", sun["availability"]["reason"] == "does not run on Sundays", sun["availability"])
    shut = price("STUB-P", "SP-01", "STD@09:00", "2027-01-26")
    R.check(S, "closed date: STUB-P is closed on 26 Jan", shut["availability"]["reason"] == "closed on this date", shut["availability"])

    S = "Tours: seats running out after bookings"
    print(S)
    date = "2027-02-17"
    a = get("/offers", kind="tour", products="STUB-T01", date=date, adults=2)[1]                    # cached now
    o = rows(a)[("STUB-P", "SP-01", "STD@09:00")]
    first = [book(rows(get("/offers", kind="tour", products="STUB-T01", date=date, adults=5)[1])[("STUB-P", "SP-01", "STD@09:00")], fallback=False) for _ in range(2)]
    R.check(S, "two bookings of 5 adults at STUB-P 09:00", [x["state"] for x in first] == ["confirmed", "confirmed"], [x["state"] for x in first])
    after = rows(get("/offers", kind="tour", products="STUB-T01", date=date, adults=2)[1])
    p9, p14 = after[("STUB-P", "SP-01", "STD@09:00")], after[("STUB-P", "SP-01", "STD@14:00")]
    R.check(S, "the cached search of that day was dropped by the bookings: 2 seats left at 09:00, 12 at 14:00",
            p9["freshness"] == "live" and p9["availability"]["left"] == 2 and p9["availability"]["available"] and p14["availability"]["left"] == 12,
            (p9["freshness"], p9["availability"], p14["availability"]["left"]))
    four = rows(get("/offers", kind="tour", products="STUB-T01", date=date, adults=4)[1])[("STUB-P", "SP-01", "STD@09:00")]
    R.check(S, "4 travellers: not available, only 2 seats left", four["availability"] == dict(available=False, left=2, reason="only 2 seats left"), four["availability"])
    again = book(dict(o, adults=4), fallback=True)
    R.check(S, "booking 4 there anyway: the check finds too few seats, and the next best supplier at 09:00 is booked",
            again["state"] == "confirmed" and again["next_best"] and again["offer"]["supplier"] != "STUB-P" and again["offer"]["slot"] == "09:00", again.get("tried"))

    S = "Tours: cache"
    print(S)
    q = dict(kind="tour", city="Jaipur", date="2027-04-14", adults=3, children=1)
    c0 = stub_calls()
    first = get("/offers", **q)
    c1 = stub_calls()
    second = get("/offers", **q)
    c2 = stub_calls()
    other = get("/offers", **dict(q, children=2))
    c3 = stub_calls()
    R.check(S, "first search: every supplier asked once", all(c1[c] - c0[c] == 1 for c in ("STUB-P", "STUB-R")) and c1["STUB-Q"] - c0["STUB-Q"] == 1, {c: c1[c] - c0[c] for c in c1})
    R.check(S, "the same search again: all from the cache, no supplier asked", second[1]["cache"]["from_cache"] == second[1]["cache"]["entries"] and c2 == c1,
            f"{second[1]['cache']['from_cache']} of {second[1]['cache']['entries']}")
    R.check(S, "other travellers: not the same question, asked again", other[1]["cache"]["from_cache"] == 0 and sum(c3.values()) - sum(c2.values()) == 3)
    R.number("tours.latency_first_ms", round(first[2], 1))
    R.number("tours.latency_cached_ms", round(second[2], 1))

    S = "Tours: invalidation after a rate plan change"
    print(S)
    for topic, d1, d2 in (("tour.stream", "2027-05-12", "2027-05-26"), ("tour.batch", "2027-05-13", "2027-05-27")):
        for d in (d1, d2):
            get("/offers", kind="tour", city="Goa", date=d)                            # both days cached
        before = rows(get("/offers", kind="tour", products="STUB-T03", date=d1)[1])[("STUB-P", "SP-03", "STD@09:00")]["price_inr"]
        ev = stub("STUB-P", "/rateplan", {"listing_id": "SP-03", "factor": 1.5, "from": d1, "to": d1})
        t0 = time.time()
        publish(topic, [dict(kind="rateplan", **ev)])
        hit = wait(lambda: next((r for r in status()["invalidation"]["recent"] if r["product"] == "STUB-T03" and r["first"] == d1 and r["at"] >= t0 - 1), None), 20, 0.05)
        R.check(S, f"{topic}: the event reached the mediator", hit, hit)
        if hit:
            R.number(f"tours.invalidation_delay_ms.{topic}", round((hit["at"] - t0) * 1000))
        c0 = stub_calls()
        a1 = get("/offers", kind="tour", city="Goa", date=d1)[1]
        a2 = get("/offers", kind="tour", city="Goa", date=d2)[1]
        c1 = stub_calls()
        r1 = rows(a1)
        p3 = r1[("STUB-P", "SP-03", "STD@09:00")]
        others = [o for o in r1.values() if o["product_id"] != "STUB-T03"]
        R.check(S, f"{topic}: that product on that day is asked again and shows the new price", p3["freshness"] == "live" and abs(p3["price_inr"] - round(before * 1.5, 2)) <= 0.02,
                f"{before} -> {p3['price_inr']} ({p3['freshness']})")
        R.check(S, f"{topic}: the other products that day, and the same product on another day, still come from the cache",
                all(o["freshness"] == "cached" for o in others) and a2["cache"]["from_cache"] == a2["cache"]["entries"],
                f"{sum(o['freshness'] == 'cached' for o in others)} of {len(others)} rows; other day {a2['cache']['from_cache']} of {a2['cache']['entries']}")
        R.check(S, f"{topic}: only the suppliers of that product were asked again", sum(c1.values()) - sum(c0.values()) == 3 and a1["cache"]["entries"] - a1["cache"]["from_cache"] == 3,
                f"{a1['cache']['entries'] - a1['cache']['from_cache']} entries asked")


def main():
    R = Results()
    run(R)
    print(f"\n{sum(c[2] for c in R.checks)} of {len(R.checks)} passed")
    return R


if __name__ == "__main__":
    raise SystemExit(not all(c[2] for c in main().checks))
