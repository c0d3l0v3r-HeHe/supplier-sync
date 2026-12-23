"""
Live prices, the cache and bookings, with things going wrong.      python3 tests/live.py      (needs a merged system; leaves it running)
"""
import json
import random
import statistics
import sys
import threading
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

from evaluate import ROOT, url
from failures import SUP, check, http, merge, results, settled, sh, sql, wait

sys.path.insert(0, str(ROOT / "common"))
import offers as O  # noqa: E402

S = url("SEARCH_PORT", 8840)
CITIES = ["Mumbai", "Goa", "Jaipur", "Kochi", "London", "Dubai", "Bangkok", "Chennai"]
NORMAL = {"A": dict(live_ms=300, live_fail=.01, live_slow=0, book_fail=.03), "B": dict(live_ms=600, live_fail=.02, live_slow=.01, book_fail=.08), "C": dict(live_ms=1200, live_fail=.04, live_slow=.03, book_fail=.15)}
CLEAN = dict(live_fail=0, live_slow=0, book_fail=0)


def supplier(c, **k):
    http(f"http://127.0.0.1:{SUP[c]}/simulator?" + "&".join(f"{a}={b}" for a, b in k.items()), post=True)


def flush():
    sh("docker", "compose", "exec", "-T", "redis", "redis-cli", "FLUSHALL")


def search(city, **k):
    t = time.time()
    d = http(f"{S}/api/search?city={city.replace(' ', '%20')}" + "".join(f"&{a}={b}" for a, b in k.items()))
    return d, (time.time() - t) * 1000


def states(d):
    return {c: s["state"] for c, s in d["suppliers"].items()}


def pick(city, others=1):
    """An offer whose room and meals another supplier sells too."""
    for h in search(city)[0]["hotels"]:
        for r in http(f"{S}/api/hotel/{h['id']}")["rates"]:
            if len(r["offers"]) > others and not any(o["old"] for o in r["offers"]):
                return h["id"], r["offers"][0], r["offers"][1:]
    raise SystemExit("no room sold by two suppliers")


def in_supplier(c, code):
    return json.loads(sh("docker", "compose", "exec", "-T", f"supplier{'ABC'.index(c) + 1}", "python", "-c", "import sqlite3,json;c=sqlite3.connect('/var/lib/supplier/supplier.db',timeout=30,isolation_level=None);" + code))


def main():
    try:
        run()
    finally:
        for c in SUP:
            supplier(c, state="resume", rate=5, **NORMAL[c])
        sh("docker", "compose", "up", "-d", "redis", "tbo-db", "kafka", "search")
        for c in SUP:
            merge(c)                         # the test changed some offers at the suppliers without telling the feeds
    print(f"\n{sum(results)} of {len(results)} passed")
    raise SystemExit(not all(results))


def run():
    wait(lambda: http(S + "/api/status")["cities"])
    for c in SUP:
        supplier(c, state="pause", **{**NORMAL[c], **CLEAN})
    settled()
    print("Prices")
    rows = sql("SELECT offer_id, room_listing_id, supplier, version, raw, total_inr, board, free_cancel_h, pay_at_hotel, available, rooms_left FROM offer")
    bad = 0
    for r in rows:
        x = O.convert(dict(offer_id=r["offer_id"], room_listing_id=r["room_listing_id"], supplier=r["supplier"], version=int(r["version"]), offer=json.loads(r["raw"])))
        bad += (abs(x["total"] - float(r["total_inr"])) > .02 or (x["board"] or "", str(x["cancel_h"] or ""), "ft"[x["pay_later"]], "ft"[x["available"]], "" if x["left"] is None else str(x["left"])) !=
                (r["board"], r["free_cancel_h"], r["pay_at_hotel"], r["available"], r["rooms_left"]))
    check("the search service and the Rust workers read every price the same way", not bad, f"{len(rows)} offers, {bad} different")

    print("\nSpeed: suppliers' typical answer times 0.3, 0.6 and 1.2 s")
    flush()
    cold = [search(c)[1] for c in CITIES]
    warm = sorted(search(c)[1] for _ in range(10) for c in CITIES)
    check("a search the cache can answer is at least 5 times faster than asking the suppliers", statistics.median(warm) * 5 < statistics.median(cold),
          f"{len(CITIES)} cities: median {statistics.median(cold):.0f} ms asking, {statistics.median(warm):.0f} ms cached (95% under {warm[int(len(warm) * .95)]:.0f} ms)")
    flush()
    first, t = [], time.time()
    with urllib.request.urlopen(f"{S}/api/search?city=Udaipur&stream=1") as r:
        for ln in r:
            first.append(((time.time() - t) * 1000, len(json.loads(ln)["hotels"])))
    check("the first results show before the slowest supplier has answered", len(first) >= 2 and first[0][1] > 0 and first[0][0] < first[-1][0], " then ".join(f"{n} hotels at {ms:.0f} ms" for ms, n in first))
    flush()
    calls = lambda: sum(http(S + "/api/status")["supplier_calls"].values())
    n = calls()
    with ThreadPoolExecutor(100) as ex:
        same = list(ex.map(lambda _: len(search("Singapore")[0]["hotels"]), range(100)))
    check("100 travellers searching the same city at once cost 3 supplier calls, not 300", calls() - n == 3 and len(set(same)) == 1, f"{calls() - n} calls")

    print("\nThe cache follows the feeds")
    for c in SUP:
        supplier(c, state="resume", rate=30)
    time.sleep(15)
    for c in SUP:
        supplier(c, state="pause")
    settled()
    time.sleep(2)
    now = {}
    for c, p in SUP.items():
        for ln in urllib.request.urlopen(f"http://127.0.0.1:{p}/db"):
            e = json.loads(ln)
            if e.get("kind") == "rate":
                now[e["offer_id"]] = e["version"]
    raw = sh("docker", "compose", "exec", "-T", "redis", "redis-cli", "EVAL", "local o={} for _,k in ipairs(redis.call('KEYS','offers:*')) do for _,v in ipairs(redis.call('HVALS',k)) do o[#o+1]=v end end return cjson.encode(o)", "0")
    cached = [json.loads(x) for x in json.loads(raw)]
    stale = [x["id"] for x in cached if x["id"] in now and now[x["id"]] != x["version"]]
    check("after 1,350 changes no cached price is older than the supplier's", cached and not stale, f"{len(cached)} cached offers, {len(stale)} outdated")

    print("\nSuppliers in trouble")
    flush()
    supplier("C", live_ms=30000)
    d, ms = search("Mumbai")
    check("C hangs: the traveller still gets everything within the 8 s limit", ms < 9000 and states(d) == {"A": "live", "B": "live", "C": "late"}, f"{ms / 1000:.1f} s, {len(d['hotels'])} hotels")
    sh("docker", "compose", "stop", "-t", "1", "supplier3")
    d, ms = search("Goa")
    old = sum(h["offer"]["old"] for h in d["hotels"])
    check("C is down: A and B are live, C's last known prices are marked as old", states(d)["C"] == "failed" and ms < 4000 and old and len(d["hotels"]) > 60, f"{ms:.0f} ms, {len(d['hotels'])} hotels, {old} with an old price on top")
    for c in ("Kochi", "Jaipur"):
        d, ms = search(c)
    check("after 3 failures in a row C is left alone for a while", states(d)["C"] == "resting" or states(search("London")[0])["C"] == "resting")
    sh("docker", "compose", "start", "supplier3")
    supplier_up = lambda: http(f"http://127.0.0.1:{SUP['C']}/")["code"] == "C"
    wait(supplier_up)
    supplier("C", state="pause", live_ms=300, **CLEAN)
    t = time.time()
    wait(lambda: flush() is None and states(search("Goa")[0])["C"] == "live", 60)
    check("C is used again by itself once it is back", True, f"after {time.time() - t:.0f} s")

    print("\nParts of our own system in trouble")
    search("Goa")
    sh("docker", "compose", "stop", "-t", "1", "redis")
    d, ms = search("Goa")
    check("Redis is down: prices come from the suppliers", set(states(d).values()) == {"live"} and len(d["hotels"]) > 60, f"{ms:.0f} ms")
    sh("docker", "compose", "start", "redis")
    wait(lambda: set(states(search("Goa")[0]).values()) == {"cache"}, 30)
    check("Redis is back: the cache is used again", True)
    sh("docker", "compose", "kill", "tbo-db", "kafka")
    time.sleep(6)
    got = [(c, search(c)) for c in CITIES]
    check("the database and Kafka are down: hotel search still works in every city", all(len(d["hotels"]) > 40 for _, (d, _) in got), f"slowest {max(ms for _, (_, ms) in got):.0f} ms")
    h, o, _ = pick("Goa")
    d = http(S + "/api/book", dict(key=uuid.uuid4().hex, hotel=h, offer=o))
    check("but nothing can be booked, because it could not be written down", "error" in d, d.get("error"))
    sh("docker", "compose", "up", "-d", "--wait", "tbo-db", "kafka")
    wait(lambda: http(S + "/api/status")["database"])

    print("\nBooking")
    for c in SUP:
        supplier(c, live_ms=100)
    ask = lambda h, o: http(S + "/api/check", dict(hotel=h, offer=o))
    book = lambda h, o, key=None: http(S + "/api/book", dict(key=key or uuid.uuid4().hex, hotel=h, offer=o))
    h, o, rest = pick("Mumbai")
    d = ask(h, o)
    check("the live check confirms an unchanged price", d["state"] == "same" and d["offer"]["total"] == o["total"], f"{d['ms']} ms")
    key = uuid.uuid4().hex
    with ThreadPoolExecutor(20) as ex:
        a = list(ex.map(lambda _: book(h, o, key), range(20)))
    n = in_supplier(o["supplier"], f"print(c.execute('select count(*) from booking where key=?',('{key}',)).fetchone()[0])")
    check("the same booking sent 20 times at once is one booking at the supplier", n == 1 and sum(x["state"] == "confirmed" and not x.get("repeated") for x in a) == 1, f"{n} at supplier {o['supplier']}")

    def change(o, **offer):
        """Change an offer at the supplier only: our side has not heard of it yet."""
        in_supplier(o["supplier"], f"m=json.loads(c.execute('select msg from offer where offer_id=?',('{o['id']}',)).fetchone()[0]);m['version']+=1;m['offer'].update({offer!r});"
                                   f"c.execute('update offer set version=?,msg=? where offer_id=?',(m['version'],json.dumps(m),'{o['id']}'));print(1)")
    h, o, rest = pick("Jaipur")
    change(o, price=random.randint(3000, 9000))
    d = ask(h, o)
    check("a price that moved a second ago is noticed before booking", d["state"] == "changed" and d["offer"]["total"] != o["total"], f"{o['total']:.0f} -> {d['offer']['total']:.0f}")
    check("and a booking at the old price is refused by the supplier", book(h, o)["state"] == "changed")
    h, o, rest = pick("Kochi")
    change(o, availability=dict(A="Sold out", B="SOLD_OUT", C="STOP SALE")[o["supplier"]])
    d = ask(h, o)
    nx = d.get("next") or {}
    check("sold out: the next best supplier for the same room is offered", d["state"] == "sold_out" and nx.get("supplier") not in (None, o["supplier"]) and (nx["room_type"], nx["board"]) == (o["room_type"], o["board"]),
          f"{o['supplier']} {o['total']:.0f} -> {nx.get('supplier')} {nx.get('total', 0):.0f}")
    check("and it can be booked", book(h, nx)["state"] == "confirmed")
    h, o, rest = pick("London")
    supplier(o["supplier"], live_ms=30000)
    t = time.time()
    d = book(h, o)
    check("no answer to a booking: it stays unknown and no second room is booked", d["state"] == "unknown" and "next" not in d, f"{time.time() - t:.0f} s")
    supplier(o["supplier"], live_ms=100)

    print("\nThe next best supplier, in numbers")
    for c in SUP:
        supplier(c, live_ms=20, book_fail=.3)
    tries = []
    lock = threading.Lock()

    def one(city):
        for x in search(city)[0]["hotels"][:14]:
            for r in http(f"{S}/api/hotel/{x['id']}")["rates"]:
                if len(r["offers"]) > 1:
                    a = book(x["id"], r["offers"][0])
                    alone, steps = a["state"] == "confirmed", 0
                    while a["state"] != "confirmed" and a.get("next") and steps < 2:
                        a, steps = book(x["id"], a["next"]), steps + 1
                    with lock:
                        tries.append((alone, a["state"] == "confirmed"))
                    break
    with ThreadPoolExecutor(8) as ex:
        list(ex.map(one, CITIES))
    n = len(tries)
    a, b = sum(x for x, _ in tries) / n, sum(x for _, x in tries) / n
    check("with suppliers declining 30% of bookings, offering the next one gets more travellers their room", b > a, f"{n} bookings: {a:.0%} with the first supplier alone, {b:.0%} with the next best")
    sql("DELETE FROM booking_event WHERE event_id LIKE 'L-%' RETURNING 1")     # test bookings must not count in the suppliers' history


if __name__ == "__main__":
    main()
