"""
Breaks the system on purpose and checks that TBO's data stays right.     python3 tests/failures.py --reset
It empties TBO's database and Kafka of THIS compose project (the suppliers keep their data), and leaves a freshly merged system.
"""
import json
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request

from evaluate import CHECKS, ROOT, setting, sql, url

API, SUP = url("INGESTOR_PORT", 8820), {c: int(setting(f"SUPPLIER{i}_PORT", 8200 + i)) for i, c in enumerate("ABC", 1)}
results = []


def sh(*a, check=True, **k):
    return subprocess.run(a, cwd=ROOT, check=check, capture_output=True, text=True, **k).stdout


def http(url, body=None, post=False):
    r = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else (b"" if post else None), headers={"Content-Type": "application/json"})
    try:
        return json.load(urllib.request.urlopen(r, timeout=30))
    except urllib.error.HTTPError as e:
        try:
            return json.load(e)
        except ValueError:
            raise OSError(f"HTTP {e.code}")


def check(name, ok, note=""):
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}{'  (' + str(note) + ')' if note != '' else ''}", flush=True)


def wait(f, t=90):
    end = time.time() + t
    while time.time() < end:
        try:
            if x := f():
                return x
        except (OSError, subprocess.CalledProcessError):
            pass
        time.sleep(0.3)
    raise SystemExit("timed out waiting")


def merge(code, states=("done",)):
    j = wait(lambda: http(f"{API}/merge/{code}", post=True).get("job"))
    return wait(lambda: next((x for x in http(API + "/status")["jobs"] if x["id"] == j and x["state"] in states), None))


def simulators(**q):
    for p in SUP.values():
        http(f"http://127.0.0.1:{p}/simulator?" + "&".join(f"{k}={v}" for k, v in q.items()), post=True)


def settled():
    """Feeds have caught up with the suppliers, and the workers with Kafka."""
    def quiet():
        pos = {c: http(f"http://127.0.0.1:{p}/")["position"] for c, p in SUP.items()}
        s = http(API + "/status")
        if len(s["feeds"]) < 4 or any(f["position"] is None or f["position"] < pos.get(f["supplier"], 0) for f in s["feeds"]) or any(j["state"] == "merging" for j in s["jobs"]):
            return False
        g = sh("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", "sync-workers", check=False)
        lags = [ln.split() for ln in g.splitlines() if ln.startswith("sync-workers")]
        return lags and all(x[5] == "0" or (x[3] == "-" and x[4] == "0") for x in lags)
    wait(quiet, 120)


def snapshot():
    """Which supplier hotels and which TBO hotel ended up together, room by room, and every price. Ids of new hotels do not matter."""
    g = {}
    for r in sql("SELECT listing_id, tbo_hotel_id h FROM supplier_listing WHERE NOT deleted AND tbo_hotel_id IS NOT NULL"):
        g.setdefault(r["h"], set()).add(r["listing_id"])
    hotels = {frozenset(v | ({k} if "-M" not in k else set())) for k, v in g.items()}
    held = {r["listing_id"] for r in sql("SELECT listing_id FROM supplier_listing WHERE NOT deleted AND tbo_hotel_id IS NULL")}
    offers = {tuple(r.values()) for r in sql("SELECT offer_id, version, total_inr, available, rooms_left FROM offer")}
    return hotels, held, offers


def intact():
    return [n for n, q in CHECKS.items() if n != "messages no worker could read" and sql(f"SELECT count(*) n FROM ({q}) x")[0]["n"] != "0"]


def feed(code, url):
    sql(f"""UPDATE supplier SET feeds = (SELECT jsonb_agg(CASE WHEN f->>'kind'='db' THEN jsonb_set(f, '{{url}}', '"{url}"') ELSE f END) FROM jsonb_array_elements(feeds) f) WHERE code='{code}' RETURNING code""")


def main():
    if "--reset" not in sys.argv:
        raise SystemExit(__doc__)
    wait(lambda: http(API + "/status"))
    if sql("SELECT 1 FROM review_queue WHERE decision IS NOT NULL"):
        raise SystemExit("A person has decided some reviews; the reset would lose that work and the comparison would differ. Start from: docker compose down -v")
    simulators(state="pause")
    for c in SUP:
        merge(c)
    settled()
    before = snapshot()

    print("\nEmpty database and Kafka; merge everything while workers and the ingestor are killed")
    sh("docker", "compose", "rm", "-sf", "tbo-db", "kafka", "ingestor", "worker", "enricher")
    project = json.loads(sh("docker", "compose", "config", "--format", "json"))["name"]
    for v in ("tbo-db", "kafka", "stage"):
        sh("docker", "volume", "rm", f"{project}_{v}")
    sh("docker", "compose", "up", "-d", "--wait", "ingestor")
    sh("docker", "compose", "up", "-d", "worker", "enricher")
    time.sleep(4)
    jobs = [http(f"{API}/merge/{c}", post=True)["job"] for c in SUP]
    workers = sh("docker", "compose", "ps", "-q", "worker").split()
    ing = sh("docker", "compose", "ps", "-q", "ingestor").strip()
    time.sleep(0.25)
    sh("docker", "kill", *workers[:2], ing)
    n = int(sql("SELECT count(*) n FROM supplier_listing")[0]["n"])
    sh("docker", "start", ing, workers[0])
    time.sleep(1.5)
    sh("docker", "kill", workers[2])
    sh("docker", "start", workers[1], workers[2])
    wait(lambda: all(j["state"] == "done" for j in http(API + "/status")["jobs"]), 120)
    settled()
    total = int(sql("SELECT count(*) n FROM supplier_listing")[0]["n"])
    check("the kill came in the middle of the merge", 0 < n < total, f"{n} of {total} hotels saved at that moment")
    after = snapshot()
    check("same hotels matched together as without crashes", before[0] == after[0], f"{len(after[0])} hotels, {len(before[0] ^ after[0])} different")
    check("same hotels left for a person", before[1] == after[1], len(after[1]))
    check("same prices", before[2] == after[2], f"{len(after[2])} offers, {len(before[2] ^ after[2])} different")
    check("nothing damaged", not intact(), intact() or "")

    print("\nDumps that go wrong (supplier A)")
    sh("docker", "compose", "cp", "tests/fake_supplier.py", "ingestor:/tmp/fake.py")
    sh("docker", "compose", "exec", "-d", "ingestor", "python", "/tmp/fake.py")
    time.sleep(1)
    live = lambda: int(sql("SELECT count(*) n FROM supplier_listing WHERE supplier='A' AND NOT deleted")[0]["n"])
    have = live()
    feed("A", "http://localhost:9000/cut/db")
    j = merge("A", ("failed", "done"))
    check("dump cut off halfway: refused, nothing removed", j["state"] == "failed" and live() == have, j["error"])
    feed("A", "http://localhost:9000/half/db")
    j = merge("A", ("confirm_removals", "done"))
    check("half of the hotels missing: waits for a person", j["state"] == "confirm_removals" and live() == have, f"{j['removals']} would go")
    http(f"{API}/jobs/{j['id']}/cancel", post=True)
    feed("A", "http://localhost:9000/few/db")
    merge("A")
    check("10 hotels missing from a complete dump: exactly those are removed", have - live() == 10, have - live())
    check("nothing damaged", not intact(), intact() or "")
    feed("A", "http://supplier1:8000/db")
    merge("A")
    check("they return with the next complete dump", live() == have and snapshot()[0] == before[0], live())

    print("\nEvents in awkward order (test supplier T)")
    h = sql("SELECT tbo_hotel_id, name, address, lat, lon, phone, stars FROM hotel WHERE city='Bengaluru' AND source='catalogue' AND lat IS NOT NULL ORDER BY 1 LIMIT 1")[0]
    hotel = dict(name=h["name"], address=h["address"], lat=float(h["lat"]), lon=float(h["lon"]), phone=h["phone"], stars=float(h["stars"] or 3))
    up = lambda v, **k: dict(kind="upsert", listing_id="T-1", version=v, hotel=dict(hotel, **k), rooms=[dict(room_listing_id="T-1-R1", room_name="Deluxe Room, 1 King Bed")], photos=[], amenities=["Wi-Fi"])
    rate = lambda v, price: dict(kind="rate", offer_id="T-O1", room_listing_id="T-1-R1", version=v, offer=dict(board="RO", price=price, currency="INR", price_basis="total stay", taxes="included",
                                 cancellation="Non-refundable", payment="prepaid", availability="ALLOT 2"))

    def add(*ev):
        n = len(ev)
        code = f"import urllib.request,sys;urllib.request.urlopen('http://localhost:9000/t/add', data=sys.stdin.buffer.read())"
        sh("docker", "compose", "exec", "-T", "ingestor", "python", "-c", code, input=json.dumps(ev))
        add.n = getattr(add, "n", 0) + n
        wait(lambda: any(f["supplier"] == "T" and f["position"] == add.n for f in http(API + "/status")["feeds"]))
        time.sleep(1.5)

    sql("""INSERT INTO supplier (code, name, base_url, feeds) VALUES ('T', 'test', 'http://localhost:9000', '[{"kind":"db","url":"http://localhost:9000/t/db"},{"kind":"batch","url":"http://localhost:9000/t/batch"}]') RETURNING code""")
    wait(lambda: any(f["supplier"] == "T" and f["position"] is not None for f in http(API + "/status")["feeds"]))
    row = lambda: sql("SELECT city, version, deleted, tbo_hotel_id h FROM supplier_listing WHERE listing_id='T-1'")
    price = lambda: [r["p"] for r in sql("SELECT total_inr::int p FROM offer WHERE offer_id='T-O1'")]
    add(rate(1, 5000))
    check("a price before its hotel waits", not price() and http(API + "/status")["totals"]["held_events"] == 1)
    add(up(1, city="Bangalore"))
    check("city spelled 'Bangalore' is matched to TBO's Bengaluru hotel", row() and row()[0]["h"] == h["tbo_hotel_id"], row())
    check("and the waiting price arrives", price() == ["5000"], price())
    add(rate(3, 7000), rate(2, 6000))
    check("an older price does not replace a newer one", price() == ["7000"], price())
    add(up(2, city="Mumbai", lat=19.05, lon=72.85))
    r = row()[0]
    check("a hotel that moves city goes to the other worker, once", r["city"] == "Mumbai" and r["h"] != h["tbo_hotel_id"] and not intact(), r)
    add(dict(kind="delete", listing_id="T-1", version=4), up(3, city="Mumbai", lat=19.05, lon=72.85), rate(9, 1))
    check("late messages do not bring back a deleted hotel or its prices", row()[0]["deleted"] == "t" and not price() and not intact(), row()[0])
    p0 = sql("SELECT sum(offsets[1]) n FROM partition_state")[0]["n"]
    sh("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "localhost:9092", "--topic", "supplier.stream", input="this is not JSON\n")
    wait(lambda: sql("SELECT sum(offsets[1]) n FROM partition_state")[0]["n"] != p0)
    check("an unreadable message is set aside and the worker goes on", len(sql("SELECT 1 FROM dead_event")) == 1)
    sql("DELETE FROM dead_event RETURNING 1")
    sql("DELETE FROM supplier_listing WHERE supplier='T' RETURNING 1")
    sql("DELETE FROM listing_route WHERE supplier='T' RETURNING 1")
    sql("UPDATE supplier SET enabled=false WHERE code='T' RETURNING 1")
    time.sleep(4)                                    # its feed stops
    for t, c in (("sync_state", "supplier"), ("sync_job", "supplier"), ("feed_position", "supplier"), ("supplier", "code")):
        sql(f"DELETE FROM {t} WHERE {c}='T' RETURNING 1")

    print("\nLive changes while all three databases are merged (3 x 50 changes per second)")
    since = time.time()
    simulators(state="resume", rate=50)
    time.sleep(5)
    t0 = time.time()
    for _ in range(3):
        for c in SUP:
            merge(c)
    t1 = time.time()
    simulators(state="pause", rate=5)
    settled()
    code = f"import sqlite3,json;c=sqlite3.connect('/var/lib/supplier/supplier.db');print(json.dumps([[json.loads(m)['offer_id'],json.loads(m)['version'],t] for t,m in c.execute(\"select ts,msg from changelog where kind='rate' and ts>{since}\")]))"
    log = {(o, str(v)): t for o, v, t in json.loads(sh("docker", "compose", "exec", "-T", "supplier2", "python", "-c", code))}
    lat = sorted((float(r["t"]) - log[k], log[k]) for r in sql(f"SELECT offer_id, version, extract(epoch FROM updated_at) t FROM offer WHERE supplier='B'") if (k := (r["offer_id"], r["version"])) in log)
    during = sorted(x for x, t in lat if t0 <= t <= t1)
    check("a live price from B (stream) reaches TBO during merges in under 2 s", during and during[int(len(during) * .95)] < 2,
          f"{len(during)} prices: median {statistics.median(during) * 1000:.0f} ms, 95% under {during[int(len(during) * .95)] * 1000:.0f} ms, worst {during[-1] * 1000:.0f} ms")
    check("nothing damaged", not intact(), intact() or "")
    want = {}
    for c, p in SUP.items():
        for ln in urllib.request.urlopen(f"http://127.0.0.1:{p}/db"):
            e = json.loads(ln)
            if e.get("kind"):
                want[e.get("listing_id") or e["offer_id"]] = e["version"]
    got = {r["i"]: int(r["version"]) for r in sql("SELECT listing_id i, version FROM supplier_listing WHERE NOT deleted UNION ALL SELECT offer_id, version FROM offer")}
    check("TBO has exactly the suppliers' current hotels and prices", want == got, f"{len(got)} rows, {len(set(want.items()) ^ set(got.items()))} different")
    simulators(state="resume", rate=5)
    print(f"\n{sum(results)} of {len(results)} passed")
    raise SystemExit(not all(results))


if __name__ == "__main__":
    main()
