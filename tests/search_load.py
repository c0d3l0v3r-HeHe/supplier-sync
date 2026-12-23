"""
The virtual side under load: travellers searching and booking, with prices from Redis or asked of the suppliers live.
python3 tests/search_load.py          (about 8 minutes; the travellers run in a container of the search image)

1  Cache full: more and more travellers searching at once. Searches per second, how long they took, supplier calls.
2  Cache empty: many travellers search at the same moment. Identical questions must be sent once.
3  No Redis: the same travellers, with every search going to the suppliers.
4  Feeds flat out: the suppliers change prices as fast as they can while 50 travellers search. Does Redis keep up?
5  Booking: travellers check the price and book. The test bookings are removed from TBO afterwards.
The numbers belong to this computer; the suppliers are mocks that take 0.3, 0.6 and 1.2 s to answer.
"""
import json
from urllib.parse import quote
import os
import subprocess
import threading
import time

from evaluate import sql
from failures import SUP, http, sh, simulators

SITE = "http://127.0.0.1:" + os.environ.get("SEARCH_PORT", "8840")
HERE = os.path.dirname(os.path.abspath(__file__))

PROBE = r"""
import json, time
from confluent_kafka import Consumer, TopicPartition
c = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "price-cache", "enable.auto.commit": False})
tps = [TopicPartition(t, p) for t in ("supplier.batch", "supplier.stream") for p in c.list_topics(t, timeout=5).topics[t].partitions]
while True:
    end = sum(c.get_watermark_offsets(tp, timeout=5)[1] for tp in tps)
    done = sum(max(x.offset, 0) for x in c.committed(tps, timeout=5))
    print(json.dumps(dict(t=time.time(), end=end, done=done)), flush=True)
    time.sleep(0.5)
"""


def travellers(*args):
    out = sh("docker", "compose", "run", "--rm", "--no-deps", "-T", "-v", f"{HERE}:/t:ro", "--entrypoint", "python", "search", "/t/loadgen.py", *map(str, args))
    return json.loads(out.strip().splitlines()[-1])


def calls():
    return sum(http(SITE + "/api/status")["supplier_calls"].values())


def warm():
    for c in http(SITE + "/api/status")["cities"]:
        http(f"{SITE}/api/search?city={quote(c['city'])}")


def row(label, r, c):
    st = r.get("states", {})
    cached = st.get("cache", 0) / max(sum(st.values()), 1)
    print(f"{label:>14} {r['per_s']:>9,.1f} {r['p50']:>7,} {r['p95']:>7,} {r['p99']:>7,} {r['errors']:>6} {c:>9,} {c / max(r['n'], 1):>8.2f} {cached:>7.0%}")


HEAD = f"{'':>14} {'searches/s':>9} {'p50 ms':>7} {'p95 ms':>7} {'p99 ms':>7} {'errors':>6} {'sup calls':>9} {'per search':>8} {'cached':>7}"


def main():
    out = {}
    simulators(state="resume", rate=5)
    warm()

    print("\n1  Cache full, 20 s per step")
    print(HEAD)
    out["full"] = []
    for n in (1, 10, 25, 50, 100, 200, 400):
        c0 = calls()
        r = travellers("search", n, 20)
        row(f"{n} travellers", r, calls() - c0)
        out["full"].append(dict(r, travellers=n, supplier_calls=calls() - c0))

    print("\n2  Cache empty: all searches at the same moment, spread over the 16 cities (each time after emptying Redis)")
    print(HEAD)
    out["empty"] = []
    for n in (16, 160, 800, 1600):
        sh("docker", "compose", "exec", "-T", "redis", "redis-cli", "FLUSHALL")
        c0 = calls()
        r = travellers("burst", n)
        row(f"{n} at once", r, calls() - c0)
        out["empty"].append(dict(r, searches=n, supplier_calls=calls() - c0))

    print("\n3  No Redis: every search asks the suppliers, 20 s per step")
    print(HEAD)
    sh("docker", "compose", "stop", "redis")
    out["no_redis"] = []
    for n in (10, 50, 100):
        c0 = calls()
        r = travellers("search", n, 20)
        row(f"{n} travellers", r, calls() - c0)
        out["no_redis"].append(dict(r, travellers=n, supplier_calls=calls() - c0))
    sh("docker", "compose", "start", "redis")
    time.sleep(5)
    warm()

    print("\n4  Feeds flat out for 40 s, 50 travellers searching meanwhile")
    p = subprocess.Popen(["docker", "compose", "exec", "-T", "search", "python", "-c", PROBE], stdout=subprocess.PIPE, text=True)
    rows = []
    threading.Thread(target=lambda: [rows.append(json.loads(x)) for x in p.stdout], daemon=True).start()
    while not rows:
        time.sleep(0.2)
    made0 = sum(http(f"http://127.0.0.1:{q}/")["position"] for q in SUP.values())
    simulators(state="resume", rate=5000)
    c0 = calls()
    r = travellers("search", 50, 40)
    simulators(state="resume", rate=5)
    made = sum(http(f"http://127.0.0.1:{q}/")["position"] for q in SUP.values()) - made0
    time.sleep(3)
    p.terminate()
    lag = [x["end"] - x["done"] for x in rows]
    behind = [x["t"] - next((y["t"] for y in rows if y["end"] >= x["done"]), x["t"]) for x in rows]
    print(HEAD)
    row("50 travellers", r, calls() - c0)
    print(f"   suppliers made {made:,} changes ({made / 40:,.0f} per second); waiting for Redis at most {max(lag):,} changes, "
          f"at most {max(behind):.1f} s behind")
    out["feeds"] = dict(r, changes=made, max_waiting=max(lag), max_behind_s=round(max(behind), 1))

    print("\n5  Booking: check the price with the supplier, then book")
    print(f"{'':>14} {'check p50':>9} {'p95':>7} {'book p50':>9} {'p95':>7} {'bookings/s':>10}  outcome")
    out["book"] = []
    for n, m in ((10, 100), (50, 300)):
        r = travellers("book", n, m)
        print(f"{n:>3} travellers {r['check']['p50']:>9,} {r['check']['p95']:>7,} {r['book']['p50']:>9,} {r['book']['p95']:>7,} {r['book']['per_s']:>10.1f}  {r['states']}"
              + (f", {r['book']['errors']} errors" if r['book']['errors'] else ""))
        out["book"].append(dict(r, travellers=n, bookings=m))
    keys = sql("SELECT count(*) n, count(DISTINCT booking_key) k FROM booking WHERE booking_key LIKE 'load-%'")[0]
    sql("DELETE FROM booking_event WHERE event_id LIKE 'L-load-%' RETURNING 1")
    sql("DELETE FROM booking WHERE booking_key LIKE 'load-%' RETURNING 1")
    print(f"   {keys['n']} bookings written, {keys['k']} different keys; removed again from TBO")
    json.dump(out, open(os.path.join(HERE, "search_load_result.json"), "w"), indent=1)


if __name__ == "__main__":
    main()
