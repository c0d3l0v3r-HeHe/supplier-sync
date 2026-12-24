"""
Tours through the mediator against the real sightseeing suppliers P, Q and R (databases/sightseeing_suppliers/) and the tables the
sightseeing pipeline filled (schema sightseeing). The checks of tests/mediator/test_tours.py, made against these suppliers: what every
row should say is worked out here from each supplier's whole database (GET /db) and sightseeing/CONTRACT.md, not by the supplier.

  python3 tests/integration/tours_real.py          about 2 minutes; needs P, Q and R merged (sh tests/sightseeing/fresh.sh --merge)

  1. Every row for 6 cities x 6 dates x 4 traveller mixes: price in INR, available, reason, seats left, option name, cancellation hours,
     paying later; the best offer of each product. The cities cover every currency the suppliers use (INR, USD, GBP, THB, AED, SGD).
  2. Seasons, children's prices, weekdays, closed dates, dates without a rate plan.
  3. Seats after bookings through the mediator: the cached search of that day dropped, too few seats, the next best supplier.
  4. Cache: the first search asks each supplier once, the same again none, other travellers again.
  5. Rate plan and tour changes made by the suppliers' own simulators, through the sightseeing ingestor and Kafka (tour.batch,
     tour.stream): every change reaches the mediator, only the dates in a rate plan's range are asked again, and the new price is the
     new plan's. Then a whole-database merge (tour.db) drops that supplier's products.

The suppliers' simulators are paused while measuring and set back as they were at the end. Bookings are made on 21 April 2027
(tests/sightseeing/check_suppliers.py books in December 2027). Measured numbers: tests/results/integration_tours_real.json.
"""
import datetime as dt
import json
import re
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "mediator"))
from helpers import ENV, MED, Results, flush_mediator_cache, get, http, median, pct, sql, status, wait  # noqa: E402

sys.path.insert(0, str(ROOT / "common"))
from offers import FX  # noqa: E402

CODES = ("P", "Q", "R")
SUP = {c: f"http://127.0.0.1:{ENV.get(f'SIGHTSEEING_SUPPLIER_{c}_PORT', d)}" for c, d in (("P", 8211), ("Q", 8212), ("R", 8213))}
ING = f"http://127.0.0.1:{ENV.get('SIGHTSEEING_INGESTOR_PORT', 8822)}"
CITIES = ["Goa", "Jaipur", "London", "Bangkok", "Dubai", "Singapore"]
DATES = ["2027-02-10", "2026-12-28", "2027-01-26", "2027-03-02", "2027-03-25", "2027-07-04"]     # those of test_tours.py; 2026: no plan
PAX = [(1, 0), (2, 0), (2, 2), (4, 1)]
DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
BOOK_DATE = "2027-04-21"


def jget(url, method="GET"):
    with urllib.request.urlopen(urllib.request.Request(url, method=method, data=b"" if method == "POST" else None), timeout=60) as r:
        return json.loads(r.read())


def dumps():
    """{code: (tours {listing: upsert}, plans {listing: {option: [rateplan]}})} from each supplier's whole database."""
    out = {}
    for c in CODES:
        tours, plans = {}, {}
        with urllib.request.urlopen(SUP[c] + "/db", timeout=120) as r:
            for line in r:
                m = json.loads(line)
                if m.get("kind") == "upsert":
                    tours[m["listing_id"]] = m
                elif m.get("kind") == "rateplan":
                    plans.setdefault(m["listing_id"], {}).setdefault(m["option_id"], []).append(m)
        out[c] = (tours, plans)
    return out


def catalogue(city):
    """What TBO's tables say is for sale in a city: {product: [(supplier, listing)]}."""
    out = {}
    for pid, code, lid in sql("SELECT p.product_id, l.supplier, l.listing_id FROM sightseeing.product p JOIN sightseeing.supplier_listing l "
                              "ON l.product_id = p.product_id AND NOT l.deleted JOIN sightseeing.supplier s ON s.code = l.supplier AND s.enabled "
                              "WHERE p.active AND p.city = %s", (city,)):
        out.setdefault(pid, []).append((code, lid))
    return out


def cancel_hours(text):
    """The suppliers' cancellation words, read here on their own: hours before the start, None for no free cancellation."""
    t = text.lower()
    if "non" in t and "ref" in t or "cannot be cancelled" in t:
        return None
    m = re.search(r"(\d+)\s*(hours?|hrs|days?)", t)
    return None if not m else int(m.group(1)) * (24 if m.group(2).startswith("day") else 1)


def expected(D, cat, date, adults, children, booked=None):
    """{(supplier, listing, option@slot): what the row should say}, from the rate plans as the contract describes them."""
    booked, out, wd = booked or {}, {}, DAYS[dt.date.fromisoformat(date).weekday()]
    for pid, sellers in cat.items():
        for code, lid in sellers:
            tours, plans = D[code]
            if lid not in tours:
                continue                                                  # removed at the supplier: no quote
            for o in tours[lid]["options"]:
                ps = plans.get(lid, {}).get(o["option_id"], [])
                on = [p for p in ps if p["from"] <= date <= p["to"]]
                p = max(on, key=lambda x: (x["priority"], x["plan_id"])) if on else None
                shown = p or min(ps, key=lambda x: x["priority"], default=None)
                if not shown:
                    continue
                plan = shown["plan"]
                f = max([s["factor"] for s in plan["seasons"] if s["from"] <= date <= s["to"]], default=1.0)
                price = round((plan["adult_price"] * adults + plan["child_price"] * children) * f, 2)
                for slot in plan["slots"]:
                    left = max(0, plan["seats"] - booked.get((lid, o["option_id"], date, slot), 0))
                    why = None
                    if p is None:
                        why = "no rate plan for this date"
                    elif wd not in plan["weekdays"]:
                        why = f"does not run on {wd}"
                    elif date in plan["closed_dates"]:
                        why = "closed on this date"
                    elif left < adults + children:
                        why = f"only {left} seats left" if left else "sold out"
                    out[(code, lid, f"{o['option_id']}@{slot}")] = dict(
                        product=pid, ok=why is None, why=why, inr=round(price * FX[plan["currency"]], 2), left=left, name=o["name"],
                        currency=plan["currency"], cancel_h=cancel_hours(plan["cancellation"]), later="later" in plan["payment"].lower(), factor=f, plan=plan)
    return out


def rows(a):
    return {(o["supplier"], o["listing_id"], o["option_id"]): o for p in a["products"] for o in p["offers"]}


def differences(want, got, fresh=None):
    bad = []
    if set(want) != set(got):
        return [("rows", len(want), len(got), sorted(set(want) ^ set(got))[:3])]
    for k, w in want.items():
        o = got[k]
        a = o["availability"]
        same = (a["available"] == w["ok"] and a["reason"] == w["why"] and a["left"] == w["left"] and abs((o["price_inr"] or 0) - w["inr"]) <= 0.011
                and o["product_id"] == w["product"] and o["name"] == w["name"] and o["currency"] == w["currency"] and o["free_cancel_h"] == w["cancel_h"]
                and o["pay_later"] == w["later"] and (fresh is None or o["freshness"] == fresh))
        if not same:
            bad.append((k, {x: o[x] for x in ("price_inr", "name", "currency", "free_cancel_h", "pay_later", "freshness")}, a,
                        {x: w[x] for x in ("ok", "why", "inr", "left", "name", "currency", "cancel_h", "later")}))
    return bad


def tour_calls():
    return {k.split(":", 1)[1]: v for k, v in status()["supplier_calls"].items() if k.startswith("tour:")}


def book(offer, ref=None, **k):
    return http(MED + "/book", dict(ref=ref or "it-" + uuid.uuid4().hex[:10], offer=offer, **k))[1]


def simulators(state, rate=None):
    for c in CODES:
        jget(f"{SUP[c]}/simulator?state={state}" + (f"&rate={rate}" if rate is not None else ""), "POST")


def caught_up(timeout=120):
    """Every feed at its supplier's position, the workers done with it, nothing held back (as tests/sightseeing/evaluate.py waits)."""
    want = {c: jget(SUP[c] + "/")["position"] for c in CODES}
    t = time.time()
    while time.time() - t < timeout:
        st = jget(ING + "/status")
        if all(f["position"] is not None and f["position"] >= want[f["supplier"]] and not f["unsaved_groups"] for f in st["feeds"]):
            if sql("SELECT count(*) FROM sightseeing.held_event")[0][0] == 0:
                time.sleep(3)                                              # the workers' last batch
                return round(time.time() - t, 1)
        time.sleep(0.5)
    return None


def change_times(code, since):
    """seq -> time of each change in the supplier's own change log (its database, inside its container)."""
    py = ("import sqlite3,json,sys; c=sqlite3.connect('/var/lib/supplier/supplier.db'); "
          f"print(json.dumps(dict(c.execute('SELECT seq, ts FROM changelog WHERE seq > {int(since)}').fetchall())))")
    out = subprocess.run(["docker", "compose", "exec", "-T", f"sightseeing-supplier-{code.lower()}", "python", "-c", py], cwd=ROOT, capture_output=True,
                         text=True, check=True).stdout
    return {int(k): v for k, v in json.loads(out).items()}


class Watch:
    """Keeps every tour invalidation the mediator reports while it runs: /status shows only its last 2,000, and the hotel suppliers'
    changes are among them."""

    def __init__(self):
        self.seen, self.on = {}, True
        self.t = threading.Thread(target=self.loop, daemon=True)
        self.t.start()

    def loop(self):
        while self.on:
            try:
                for r in jget(MED + "/status?recent=2000")["invalidation"]["recent"]:
                    if r["kind"] == "tour":
                        self.seen.setdefault((r["at"], r["product"], r["first"], r["last"]), r)
            except OSError:
                pass
            time.sleep(0.3)

    def since(self, t):
        return [r for r in self.seen.values() if r["at"] >= t]

    def stop(self):
        self.on = False
        self.t.join()


def run(R):
    N = R.numbers
    was = {c: jget(SUP[c] + "/")["simulator"] for c in CODES}
    simulators("pause")
    try:
        lag = caught_up()
        R.check("Setup", "P, Q and R paused, and TBO has every change they made", lag is not None, f"{lag} s")
        time.sleep(6)                                                      # the mediator reads the supplier list every 5 s
        flush_mediator_cache()
        D = dumps()
        cats = {c: catalogue(c) for c in CITIES}
        sellers = {c: sorted({s for v in cats[c].values() for s, _ in v}) for c in CITIES}
        R.check("Setup", "the mediator knows the tour suppliers P, Q and R", status()["suppliers"]["tour"] == list(CODES), status()["suppliers"]["tour"])
        N["catalogue"] = {c: dict(products=len(cats[c]), listings=sum(len(v) for v in cats[c].values()), suppliers=sellers[c]) for c in CITIES}
        rows_and_rules(R, D, cats)
        seats(R, D)
        cache(R, cats, sellers)
        changes(R, was)
    finally:
        for c in CODES:
            jget(f"{SUP[c]}/simulator?state={'resume' if was[c]['running'] else 'pause'}&rate={was[c]['events_per_sec']}", "POST")


def rows_and_rules(R, D, cats):
    S = "Tours on the real suppliers: any date and any number of travellers"
    print(S)
    N = R.numbers
    bad, n, times, reasons, cur = [], 0, [], {}, {}
    for city in CITIES:
        for date in DATES:
            for adults, children in PAX:
                st, a, ms = get("/offers", kind="tour", city=city, date=date, adults=adults, children=children)
                times.append(ms)
                want, got = expected(D, cats[city], date, adults, children), rows(a)
                d = differences(want, got, fresh="live")
                bad += [(city, date, adults, children, x) for x in d]
                n += len(want)
                for w in want.values():
                    r = re.sub(r"\d+", "N", w["why"]) if w["why"] else None
                    reasons[r] = reasons.get(r, 0) + 1
                    cur[w["currency"]] = cur.get(w["currency"], 0) + 1
                for p in a["products"]:
                    ok_rows = [o for o in p["offers"] if o["availability"]["available"]]
                    if (p["best"] or {}).get("price_inr") != (min(o["price_inr"] for o in ok_rows) if ok_rows else None):
                        bad.append((city, date, adults, children, "best", p["product_id"]))
    R.check(S, f"{n} rows over {len(CITIES)} cities x {len(DATES)} dates x {len(PAX)} traveller mixes: price in INR, available, reason, seats, option name, "
               "cancellation hours and paying later as the rate plans say; the best offer is the cheapest that can be booked", not bad and n > 0,
            bad[:2] if bad else f"{n} rows")
    N["tours.rows_checked"] = n
    N["tours.rows_by_reason"] = {str(k): v for k, v in sorted(reasons.items(), key=lambda x: str(x[0]))}
    N["tours.rows_by_currency"] = cur
    N["tours.latency_live_median_ms"] = median(times)
    N["tours.latency_live_p95_ms"] = pct(times, .95)
    R.check(S, "every currency of the suppliers is among the rows: INR, USD, GBP, THB, AED, SGD", set(cur) == {"INR", "USD", "GBP", "THB", "AED", "SGD"}, cur)

    # single rules, each on a row the rate plans say shows it. allw: (city, date, row key) -> what the row should say
    allw = {}
    for city in CITIES:
        for date in ["2027-02-10", "2027-07-04", "2027-11-17", "2027-01-26"]:
            for k, w in expected(D, cats[city], date, 2, 0).items():
                allw[(city, date, k)] = w

    def one(city, date, key, adults=2, children=0):
        a = get("/offers", kind="tour", products=allw[(city, date, key)]["product"], date=date, adults=adults, children=children)[1]
        return rows(a)[key]

    ordinary = "2027-07-04"
    season = next(((c, d, k) for (c, d, k), w in allw.items() if w["ok"] and w["factor"] != 1.0 and (c, ordinary, k) in allw
                   and allw[(c, ordinary, k)]["factor"] == 1.0 and allw[(c, ordinary, k)]["ok"] and allw[(c, ordinary, k)]["plan"] is w["plan"]), None)
    if R.check(S, "a season: the same plan on a season date and on an ordinary date", season, season):
        c, d, k = season
        w = allw[season]
        hi, lo = one(c, d, k)["price_inr"], one(c, ordinary, k)["price_inr"]
        R.check(S, f"season: {k[2]} on {d} is {w['factor']} x its price on 4 July", abs(hi - lo * w["factor"]) <= 0.02 * FX[w["currency"]], f"{lo} -> {hi}")
    kid = next((x for x, w in allw.items() if w["ok"] and w["plan"]["child_price"] < w["plan"]["adult_price"] and w["left"] >= 4), None)
    if R.check(S, "an option with a child price below the adult price", kid, kid):
        c, d, k = kid
        w = allw[kid]
        two, fam = one(c, d, k)["price_inr"], one(c, d, k, 2, 2)["price_inr"]
        want = round(round((w["plan"]["adult_price"] * 2 + w["plan"]["child_price"] * 2) * w["factor"], 2) * FX[w["currency"]], 2)
        R.check(S, f"children: 2 adults + 2 children at {k[2]} = 2 x adult + 2 x child price ({w['plan']['child_price']} for {w['plan']['adult_price']} {w['currency']})",
                abs(fam - want) <= 0.011 and fam < two * 2, f"{two} -> {fam}")
    for why, label in (("does not run on", "weekday: a tour that does not run that day"), ("closed on this date", "closed date")):
        hit = next((x for x, w in allw.items() if w["why"] and w["why"].startswith(why)), None)
        if R.check(S, f"{label}: such a row exists in the rate plans", hit, hit):
            c, d, k = hit
            got = one(c, d, k)["availability"]
            R.check(S, f"{label}: not available, the supplier's reason", not got["available"] and got["reason"] == allw[hit]["why"], got)
    k = next(iter(expected(D, cats["Goa"], "2026-12-28", 2, 0)))
    got = rows(get("/offers", kind="tour", city="Goa", date="2026-12-28")[1])[k]["availability"]
    R.check(S, "a date before the rate plans start (they cover 2027): not available, no rate plan", got["reason"] == "no rate plan for this date" and not got["available"], got)


def seats(R, D):
    S = "Tours on the real suppliers: seats running out after bookings"
    print(S)
    date = BOOK_DATE
    pick = None
    for city in CITIES:
        a = get("/offers", kind="tour", city=city, date=date, adults=2)[1]          # cached now
        for p in a["products"]:
            ok = [o for o in p["offers"] if o["availability"]["available"]]
            for o in sorted(ok, key=lambda o: o["availability"]["left"]):
                others = [x for x in ok if x["supplier"] != o["supplier"] and x["availability"]["left"] >= 4]
                if others and 4 <= o["availability"]["left"] <= 40 and (pick is None or o["availability"]["left"] < pick[0]["availability"]["left"]):
                    pick = (o, p["product_id"])
    if not R.check(S, "a tour sold by two suppliers with few seats on 21 April 2027", pick, pick and (pick[0]["listing_id"], pick[0]["option_id"], pick[0]["availability"]["left"])):
        return
    o, pid = pick
    key = (o["supplier"], o["listing_id"], o["option_id"])
    before = rows(get("/offers", kind="tour", products=pid, date=date, adults=2)[1])
    others0 = {k: v["availability"]["left"] for k, v in before.items() if k[:2] == key[:2] and k != key and k[2].split("@")[0] == key[2].split("@")[0]}
    left = o["availability"]["left"]
    take = [(left - 2 + 1) // 2, (left - 2) // 2]
    first = []
    for n in take:
        row = rows(get("/offers", kind="tour", products=pid, date=date, adults=n)[1])[key]
        first.append(book(row, fallback=False))
    R.check(S, f"two bookings of {take[0]} and {take[1]} adults at {o['supplier']} {o['option_id']}", [x["state"] for x in first] == ["confirmed", "confirmed"],
            [(x["state"], x.get("supplier_ref")) for x in first])
    after = rows(get("/offers", kind="tour", products=pid, date=date, adults=2)[1])
    p1 = after[key]
    others1 = {k: after[k]["availability"]["left"] for k in others0}
    R.check(S, f"the cached search of that day was dropped by the bookings: 2 of {left} seats left there, the option's other start times untouched",
            p1["freshness"] == "live" and p1["availability"]["left"] == 2 and p1["availability"]["available"] and others1 == others0,
            (p1["freshness"], p1["availability"], others0, others1))
    four = rows(get("/offers", kind="tour", products=pid, date=date, adults=4)[1])[key]
    R.check(S, "4 travellers: not available, only 2 seats left", four["availability"] == dict(available=False, left=2, reason="only 2 seats left"), four["availability"])
    again = book(dict(o, adults=4), fallback=True)
    R.check(S, "booking 4 there anyway: the check finds too few seats, and the next best supplier is booked",
            again["state"] == "confirmed" and again["next_best"] and again["offer"]["supplier"] != o["supplier"],
            (again["state"], again.get("tried"), again.get("offer") and (again["offer"]["supplier"], again["offer"]["slot"], o["slot"])))
    same = book(dict(o, adults=4), ref=again["ref"], fallback=True)
    R.check(S, "the same ref again: the first answer, nothing booked twice", same.get("repeated") and same.get("supplier_ref") == again.get("supplier_ref"), same.get("state"))


def cache(R, cats, sellers):
    S = "Tours on the real suppliers: cache"
    print(S)
    q = dict(kind="tour", city="Jaipur", date="2027-04-14", adults=3, children=1)
    c0 = tour_calls()
    first = get("/offers", **q)
    c1 = tour_calls()
    second = get("/offers", **q)
    c2 = tour_calls()
    other = get("/offers", **dict(q, children=2))
    c3 = tour_calls()
    d = lambda a, b: {c: b.get(c, 0) - a.get(c, 0) for c in CODES}
    R.check(S, f"first search: every supplier selling in Jaipur ({', '.join(sellers['Jaipur'])}) asked once",
            all(d(c0, c1)[c] == (1 if c in sellers["Jaipur"] else 0) for c in CODES), d(c0, c1))
    R.check(S, "the same search again: all from the cache, no supplier asked", second[1]["cache"]["from_cache"] == second[1]["cache"]["entries"] and d(c1, c2) == dict.fromkeys(CODES, 0),
            f"{second[1]['cache']['from_cache']} of {second[1]['cache']['entries']}")
    R.check(S, "other travellers: not the same question, asked again", other[1]["cache"]["from_cache"] == 0 and sum(d(c2, c3).values()) == len(sellers["Jaipur"]), d(c2, c3))
    R.numbers["tours.latency_first_ms"] = round(first[2], 1)
    R.numbers["tours.latency_cached_ms"] = round(second[2], 1)


def changes(R, was):
    S = "Tours on the real suppliers: changes from the suppliers' own simulators"
    print(S)
    N = R.numbers
    city = "London"
    dates = [(dt.date(2027, 1, 4) + dt.timedelta(days=7 * i)).isoformat() for i in range(52)]
    with ThreadPoolExecutor(8) as ex:
        list(ex.map(lambda d: get("/offers", kind="tour", city=city, date=d), dates))      # every Monday of 2027 in London, cached
    t_cached = time.time()
    where = {(lid, sup): pid for lid, sup, pid in sql("SELECT listing_id, supplier, product_id FROM sightseeing.supplier_listing WHERE product_id IS NOT NULL")}
    london_cat = catalogue(city)
    london = set(london_cat)
    pos = {c: jget(SUP[c] + "/")["position"] for c in CODES}
    inv0 = status()["invalidation"]
    watch = Watch()
    t0 = time.time()
    simulators("resume", 20)
    time.sleep(6)
    simulators("pause")
    lag = caught_up()
    time.sleep(2)
    events = {c: [] for c in CODES}
    for c in CODES:
        since = pos[c]
        while True:
            b = jget(f"{SUP[c]}/batch?since={since}&limit=5000")
            events[c] += b["events"]
            since = b["next"]
            if not b["has_more"]:
                break
    st = status()
    time.sleep(1)
    recent = watch.since(t0 - 1)
    kinds = {c: {} for c in CODES}
    for c in CODES:
        for e in events[c]:
            kinds[c][e["kind"]] = kinds[c].get(e["kind"], 0) + 1
    N["changes.events"] = kinds
    N["changes.caught_up_s"] = lag
    R.check(S, "P, Q and R made changes at 20 a second for 6 s, and TBO has them all", lag is not None and all(events[c] for c in CODES), {c: len(events[c]) for c in CODES})

    seen = {(r["product"], r["first"], r["last"]): r["at"] for r in recent}
    want, missing, delays = [], [], {c: [] for c in CODES}
    times = {c: change_times(c, pos[c]) for c in CODES}
    now_at = {(lid, sup): pid for lid, sup, pid in sql("SELECT listing_id, supplier, product_id FROM sightseeing.supplier_listing WHERE product_id IS NOT NULL")}
    for c in CODES:
        for e in events[c]:
            pid = where.get((e["listing_id"], c))
            if not pid or e["kind"] == "delete":
                continue    # not in TBO's catalogue before (new, or waiting for a person); a removed tour leaves the catalogue, so nothing of it is shown
            first, last = (e["from"], e["to"]) if e["kind"] == "rateplan" else (None, None)
            want.append((c, e["kind"], pid, first, last))
            at = seen.get((pid, first, last)) or seen.get((now_at.get((e["listing_id"], c)), first, last))
            if at is None:
                missing.append((c, e["kind"], e["listing_id"], pid, first, last))
            elif e["seq"] in times[c]:
                delays[c].append((at - times[c][e["seq"]]) * 1000)
    R.check(S, f"every change of a tour in TBO's catalogue reached the mediator: {len(want)} changes ({sum(1 for w in want if w[1] == 'rateplan')} rate plans), "
               "each dropping that product's entries, for a rate plan only its dates", want and not missing, missing[:3] if missing else f"{len(want)} of {len(want)}")
    feeds = {"P": "batch", "Q": "stream", "R": "batch and stream"}
    N["changes.delay_ms"] = {f"{c} ({feeds[c]})": dict(n=len(v), median=median(v), p95=pct(v, .95), max=round(max(v), 1) if v else None) for c, v in delays.items()}
    N["changes.invalidations"] = dict(read=st["invalidation"]["events_read"] - inv0["events_read"], products=st["invalidation"]["products_invalidated"] - inv0["products_invalidated"],
                                      entries_dropped=st["invalidation"]["entries_dropped"] - inv0["entries_dropped"])

    # London: what was cached before the changes, asked again where a change covers the date, still cached where none does
    D = dumps()
    cat = catalogue(city)
    gone = {where[(e["listing_id"], c)] for c in CODES for e in events[c] if e["kind"] == "delete" and (e["listing_id"], c) in where}
    touched_all = {w[2] for w in want if w[1] != "rateplan"} | gone | {pid for pid in cat if pid not in london or sorted(cat[pid]) != sorted(london_cat[pid])}
    ranges = {}
    for c, kind, pid, first, last in want:
        if kind == "rateplan":
            ranges.setdefault(pid, []).append((first, last))
    covered = [d for d in dates if any(pid in london and pid not in touched_all and any(a <= d <= b for a, b in rs) for pid, rs in ranges.items())]
    sample = covered[:6] + [d for d in dates if d not in covered][:2]
    bad, asked, kept, prods = [], 0, 0, set()
    for d in sample:
        a = get("/offers", kind="tour", city=city, date=d)[1]
        got = rows(a)
        for pid in cat:
            if pid in touched_all:
                continue
            fresh = "live" if any(a_ <= d <= b_ for a_, b_ in ranges.get(pid, [])) else "cached"
            w = {k: v for k, v in expected(D, {pid: cat[pid]}, d, 2, 0).items()}
            g = {k: got[k] for k in w if k in got}
            diff = differences(w, g, fresh=fresh)
            bad += [(d, pid, fresh, x) for x in diff]
            asked += fresh == "live"
            kept += fresh == "cached"
            if fresh == "live":
                prods.add(pid)
    R.check(S, f"London, {len(sample)} Mondays cached before the changes: the {asked} product-days a rate plan change covers come live with the new plan's "
               f"prices, the other {kept} still from the cache and still right", not bad and asked > 0 and kept > 0, bad[:2] if bad else f"{len(prods)} products changed")
    N["changes.london"] = dict(dates=len(sample), product_days_asked_again=asked, product_days_from_cache=kept, seconds_since_cached=round(time.time() - t_cached))

    # a whole database merge: every tour of Q comes again on tour.db
    q_products = {pid for (pid,) in sql("SELECT DISTINCT product_id FROM sightseeing.supplier_listing WHERE supplier = 'Q' AND NOT deleted AND product_id IS NOT NULL")}
    t1 = time.time()
    job = jget(f"{ING}/merge/Q", "POST")["job"]
    dropped = lambda: {r["product"] for r in watch.since(t1)}
    done = wait(lambda: any(j["id"] == job and j["state"] == "done" for j in jget(ING + "/status")["jobs"]) and q_products <= dropped(), 120, 1)
    got = dropped()
    watch.stop()
    R.check(S, "a whole database merge of Q (tour.db): every product Q sells is dropped from the cache", done and q_products <= got,
            f"{len(q_products & got)} of {len(q_products)} products, {round(time.time() - t1, 1)} s")


def main():
    R = Results()
    t = time.time()
    run(R)
    out = ROOT / "tests" / "results"
    out.mkdir(exist_ok=True)
    (out / "integration_tours_real.json").write_text(json.dumps(dict(checks=R.checks, numbers=R.numbers, seconds=round(time.time() - t)), indent=1, default=str))
    for k, v in R.numbers.items():
        print(f"  {k}: {v}")
    print(f"\n{sum(c[2] for c in R.checks)} of {len(R.checks)} passed in {round(time.time() - t)} s")
    return R


if __name__ == "__main__":
    raise SystemExit(not all(c[2] for c in main().checks))
