"""
Checks the three sightseeing suppliers P, Q and R (standard library only).      python3 tests/sightseeing/check_suppliers.py

For each supplier:
  1. Feeds agree. Take /db (position N), read /stream from N while the simulator makes changes (20 per second for a few seconds),
     pause it, read /batch from N: dump + changes must equal a fresh dump, and the stream must have sent the same changes in order.
  2. Quotes follow the contract (sightseeing/CONTRACT.md), computed here again from the dump: price = (adult price x adults + child
     price x children) x the season factor of that date, for the plan with the highest priority covering the date. Not available,
     with a reason, on a weekday the tour does not run, on a closed date, and when too few seats are left. Unknown ids are absent.
  3. Booking: takes seats, the same ref books once (also 20 at once), and too many travellers are declined.
Test bookings are made on dates in December 2027 and stay in the supplier's database (docker compose down -v removes them).
"""
import datetime as dt
import json
import os
import random
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def setting(name, default):
    """The same settings docker compose uses: the environment, then .env, then the default."""
    if name in os.environ:
        return os.environ[name]
    env = ROOT / ".env"
    for ln in env.read_text().splitlines() if env.exists() else []:
        k, _, v = ln.partition("=")
        if k.strip() == name and not ln.lstrip().startswith("#"):
            return v.strip().strip('"')
    return default


def base_of(code):
    return f"http://127.0.0.1:{setting(f'SIGHTSEEING_SUPPLIER_{code}_PORT', {'P': '8211', 'Q': '8212', 'R': '8213'}[code])}"


def get(url, method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    return urllib.request.urlopen(urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"}), timeout=60)


def post(url, body):
    return json.load(get(url, "POST", body))


def dump(base):
    tours, plans, head = {}, {}, None
    for line in get(f"{base}/db"):
        m = json.loads(line)
        if m.get("type") == "header":
            head = m
        elif m.get("kind") == "upsert":
            tours[m["listing_id"]] = m
        elif m.get("kind") == "rateplan":
            plans[m["plan_id"]] = m
    return head["position"], tours, plans


def apply(tours, plans, e):
    e = {k: v for k, v in e.items() if k != "seq"}
    if e["kind"] == "upsert":
        tours[e["listing_id"]] = e
    elif e["kind"] == "delete":
        tours.pop(e["listing_id"], None)
        for p in [p for p, m in plans.items() if m["listing_id"] == e["listing_id"]]:
            del plans[p]
    elif e["kind"] == "rateplan":
        plans[e["plan_id"]] = e


def read_stream(base, since, out, stop):
    r = get(f"{base}/stream?since={since}")
    cur = {}
    while not stop.is_set():
        line = r.readline().decode().rstrip("\n")
        if line.startswith("id: "):
            cur["seq"] = int(line[4:])
        elif line.startswith("data: "):
            cur["data"] = json.loads(line[6:])
        elif line == "" and "seq" in cur:
            out.append(cur)
            cur = {}


def feeds_agree(base, seconds):
    p0, tours, plans = dump(base)
    streamed, stop = [], threading.Event()
    threading.Thread(target=read_stream, args=(base, p0, streamed, stop), daemon=True).start()
    get(f"{base}/simulator?state=resume&rate=20", "POST").read()
    time.sleep(seconds)
    get(f"{base}/simulator?state=pause", "POST").read()
    time.sleep(1.5)
    since, batched = p0, []
    while True:
        b = json.load(get(f"{base}/batch?since={since}&limit=1000"))
        batched += b["events"]
        since = b["next"]
        if not b["has_more"]:
            break
    for e in batched:
        apply(tours, plans, e)
    p1, t1, r1 = dump(base)
    time.sleep(1.0)
    stop.set()
    kinds = {}
    for e in batched:
        kinds[e["kind"]] = kinds.get(e["kind"], 0) + 1
    seqs = [e["seq"] for e in batched]
    s_seqs = [e["seq"] for e in streamed]
    ok_batch = seqs == list(range(p0 + 1, p1 + 1)) and len(seqs) > 0
    ok_state = tours == t1 and plans == r1
    ok_stream = s_seqs == seqs and all(a["data"] == {k: v for k, v in b.items() if k != "seq"} for a, b in zip(streamed, batched))
    print(f"  {len(batched)} changes in {seconds} s {kinds}; positions {p0 + 1}..{p1}")
    return [("batch: positions complete, no gaps", ok_batch), (f"dump + changes == fresh dump ({len(t1)} tours, {len(r1)} rate plans)", ok_state),
            (f"stream == batch, same order ({len(s_seqs)} streamed)", ok_stream)], t1, r1


def expected(listing, plans, day, adults, children, booked=lambda o, s: 0):
    """The contract, computed again: one quote per option and time slot."""
    d, out = day.isoformat(), []
    for o in listing["options"]:
        mine = [p for p in plans.values() if p["option_id"] == o["option_id"]]
        on = [p for p in mine if p["from"] <= d <= p["to"]]
        p = max(on, key=lambda x: (x["priority"], x["plan_id"])) if on else None
        shown = p or min(mine, key=lambda x: x["priority"], default=None)
        if not shown:
            continue
        pl = shown["plan"]
        f = max([s["factor"] for s in pl["seasons"] if s["from"] <= d <= s["to"]], default=1.0)
        for slot in pl["slots"]:
            left = max(0, pl["seats"] - booked(o["option_id"], slot))
            ok = p is not None and DAYS[day.weekday()] in pl["weekdays"] and d not in pl["closed_dates"] and left >= adults + children
            out.append(dict(listing_id=listing["listing_id"], option_id=o["option_id"], slot=slot, seats_left=left,
                            price=round((pl["adult_price"] * adults + pl["child_price"] * children) * f, 2), currency=pl["currency"],
                            available=ok, payment="pay later" if "later" in pl["payment"].lower() else "prepaid", cancellation=pl["cancellation"]))
    return out


def contract(base, code, tours, plans):
    rnd = random.Random(7)
    res = []
    ids = sorted(tours)
    # 1. prices, seats and availability on 60 random tours and dates, against the contract computed here
    bad, n = [], 0
    for lid in rnd.sample(ids, 60):
        day = dt.date(2027, 1, 1) + dt.timedelta(days=rnd.randrange(365))
        a, c = rnd.randint(1, 3), rnd.randint(0, 2)
        got = post(f"{base}/quote", dict(listing_ids=[lid], date=day.isoformat(), adults=a, children=c))["quotes"]
        want = expected(tours[lid], plans, day, a, c)
        for g, w in zip(got, want):
            n += 1
            same = all(g[k] == w[k] for k in ("listing_id", "option_id", "slot", "currency", "available", "payment", "cancellation")) and abs(g["price"] - w["price"]) < 0.011
            if not same or g["price_basis"] != "total" or (g["available"] != (g["reason"] is None)):
                bad.append((lid, day, g, w))
        if len(got) != len(want):
            bad.append((lid, day, "count", len(got), len(want)))
    res.append((f"quotes as the contract says ({n} quotes on 60 tours and dates)", not bad))
    if bad:
        print("   first difference:", bad[0])
    # 2. the reasons
    def find(pred):
        for lid in ids:
            for p in plans.values():
                if p["listing_id"] == lid and p["priority"] == 0 and (x := pred(p)):
                    return lid, p, x
        return None
    hit = find(lambda p: next((d for d in DAYS if d not in p["plan"]["weekdays"]), None))
    if hit:
        lid, p, dname = hit
        day = next(dt.date(2027, 5, 3) + dt.timedelta(days=i) for i in range(7) if DAYS[(dt.date(2027, 5, 3) + dt.timedelta(days=i)).weekday()] == dname)
        q = [x for x in post(f"{base}/quote", dict(listing_ids=[lid], date=day.isoformat(), adults=1, children=0))["quotes"] if x["option_id"] == p["option_id"]]
        res.append((f"a weekday it does not run: not available ({lid}, {dname})", bool(q) and all(not x["available"] and "does not run" in x["reason"] for x in q)))
    hit = find(lambda p: next((d for d in p["plan"]["closed_dates"] if DAYS[dt.date.fromisoformat(d).weekday()] in p["plan"]["weekdays"]
                               and not any(o["option_id"] == p["option_id"] and o["priority"] > 0 and o["from"] <= d <= o["to"] for o in plans.values())), None))
    if hit:
        lid, p, d = hit
        q = [x for x in post(f"{base}/quote", dict(listing_ids=[lid], date=d, adults=1, children=0))["quotes"] if x["option_id"] == p["option_id"]]
        res.append((f"a closed date: not available ({lid}, {d})", bool(q) and all(not x["available"] and x["reason"] == "closed on this date" for x in q)))
    got = post(f"{base}/quote", dict(listing_ids=["NO-SUCH-TOUR", ids[0]], date="2027-06-01", adults=1, children=0))["quotes"]
    res.append(("unknown listing ids are absent", bool(got) and all(x["listing_id"] == ids[0] for x in got)))
    # 3. booking: a small private tour on a December date that runs and is open
    day = None
    for lid in ids:
        for p in plans.values():
            if p["listing_id"] != lid or p["priority"] != 0 or p["plan"]["seats"] != 6:
                continue
            for i in range(31):
                d = dt.date(2027, 12, 1) + dt.timedelta(days=i)
                q = [x for x in post(f"{base}/quote", dict(listing_ids=[lid], date=d.isoformat(), adults=1, children=0))["quotes"] if x["option_id"] == p["option_id"]]
                if q and q[0]["available"] and q[0]["seats_left"] == 6:
                    day, slot, opt = d, q[0]["slot"], p["option_id"]
                    break
            if day:
                break
        if day:
            break
    if not day:
        res.append(("a tour with 6 free seats to book (none found)", False))
        return res
    run = f"{code}-{int(time.time())}"
    book = lambda ref, a, c=0: post(f"{base}/book", dict(listing_id=lid, option_id=opt, date=day.isoformat(), slot=slot, adults=a, children=c, ref=ref))
    left = lambda: next(x["seats_left"] for x in post(f"{base}/quote", dict(listing_ids=[lid], date=day.isoformat(), adults=1, children=0))["quotes"]
                        if x["option_id"] == opt and x["slot"] == slot)
    b1 = book(run + "-1", 3, 1)
    res.append((f"booking 3 adults and 1 child: confirmed, 6 -> {left()} seats left ({lid} {day} {slot})", b1["status"] == "confirmed" and b1["ref"] == run + "-1" and left() == 2))
    again = book(run + "-1", 3, 1)
    res.append(("the same ref again: the same answer, no more seats taken", again == b1 and left() == 2))
    with ThreadPoolExecutor(20) as ex:
        answers = list(ex.map(lambda _: book(run + "-2", 1), range(20)))
    res.append(("the same ref sent 20 times at once: one booking", len({json.dumps(a, sort_keys=True) for a in answers}) == 1 and answers[0]["status"] == "confirmed" and left() == 1))
    b3 = book(run + "-3", 2)
    res.append((f"2 travellers for 1 seat: declined ({b3.get('reason')})", b3["status"] == "declined" and left() == 1))
    q = post(f"{base}/quote", dict(listing_ids=[lid], date=day.isoformat(), adults=2, children=0))["quotes"]
    res.append(("the quote says so too: not available, with a reason", any(x["option_id"] == opt and x["slot"] == slot and not x["available"] and x["reason"] for x in q)))
    return res


def main():
    seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 8
    failed = 0
    for code in "PQR":
        base = base_of(code)
        info = json.load(get(base + "/"))
        print(f"{code}: {info['supplier']} at {base}: {info['tours']} tours, {info['rateplans']} rate plans")
        was = info["simulator"]
        try:
            checks, tours, plans = feeds_agree(base, seconds)
            checks += contract(base, code, tours, plans)
        finally:
            get(f"{base}/simulator?state={'resume' if was['running'] else 'pause'}&rate={was['events_per_sec']}", "POST").read()
        for name, ok in checks:
            print(f"  {'ok  ' if ok else 'FAIL'} {name}")
            failed += not ok
    print("all checks passed" if not failed else f"{failed} checks failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
