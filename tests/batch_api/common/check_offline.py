"""
Checks the parts of the batch API tests that need no running system, and draws every figure from made-up results.

    python3 tests/batch_api/common/check_offline.py OUT_DIR        figures, Results.md and the made-up JSON go to OUT_DIR (not the repo)
    python3 tests/batch_api/common/check_offline.py --digest       one digest of a fixed set of changes (to compare Python versions)
"""
import contextlib
import io
import json
import math
import random
import sys
import threading
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
from common.gen import CITIES, MIX, World, city_centre, digest   # noqa: E402

failures = []


def ok(name, cond, note=""):
    print(f"{'PASS' if cond else 'FAIL'}  {name}{'  (' + str(note) + ')' if note != '' else ''}")
    if not cond:
        failures.append(name)


def fixed_digest():
    w = World(7, 40)
    a = digest(w.apply(dict(seed=11, n=3000, mix="half")))
    b = digest(w.apply(dict(seed=12, n=3000, mix="normal")))
    return a + b + str(len(w.dump("LA"))) + str(len(w.dump("LB")))


def check_gen():
    w1, w2 = World(7, 60), World(7, 60)
    ok("same seed, same dumps", w1.dump("LA") == w2.dump("LA") and w1.dump("LB") == w2.dump("LB"))
    a, b = w1.apply(dict(seed=5, n=20000, mix="normal")), w2.apply(dict(seed=5, n=20000, mix="normal"))
    ok("same segments, same changes", digest(a) == digest(b))
    ok("seq numbers continue", a[0][0] == 1 and a[-1][0] == 20000 and w1.apply(dict(seed=6, n=10, mix="prices"))[0][0] == 20001)
    for mix, share in MIX.items():
        w = World(3, 60)
        ev = w.apply(dict(seed=9, n=20000, mix=mix))
        got = sum(e["kind"] == "upsert" for _, e in ev) / len(ev)
        ok(f"mix {mix}: about {share:.0%} hotel changes (returning rooms add price changes)", abs(got - share) < 0.03, f"{got:.3f}")
    w = World(3, 60)
    ev = w.apply(dict(seed=9, n=30000, mix="half"))
    cities = [w.city_of(e) for _, e in ev]
    counts = [cities.count(c) for c in range(CITIES)]
    ok("changes spread over the 16 cities", min(counts) > 0.8 * max(counts), counts)
    la_offers = {o for o, x in w.offers.items() if x["supplier"] == "LA"}
    ok("live offers = LA's offers whose room still exists", set(w.live) == la_offers and len(w.live) == len(set(w.live)))
    rooms = {r["room_listing_id"] for lid in w.la for r in w.hotels[lid]["rooms"]}
    ok("every LA offer's room exists", all(w.offers[o]["room"] in rooms for o in la_offers))
    ok("some rooms were taken away", len(la_offers) < len(w.la) * 6, f"{len(la_offers)} of {len(w.la) * 6} offers left")
    last, good = {}, True
    for _, e in ev:
        k = e.get("offer_id") or e["listing_id"]
        good &= e["version"] > last.get(k, 1)
        last[k] = e["version"]
    ok("versions only go up, from 2", good)
    names = {}
    for lid in w.la:
        names.setdefault(w.hotels[lid]["city"], []).append(w.hotels[lid]["hotel"]["name"].replace(" (new wing)", ""))
    ok("hotel names differ within a city", all(len(v) == len(set(v)) for v in names.values()))
    lb = sum(h["supplier"] == "LB" for h in w.hotels.values())
    ok("LB copies about 70% of LA", 0.65 < lb / len(w.la) < 0.75, f"{lb / len(w.la):.2f}")
    cs = [city_centre(i) for i in range(CITIES)]
    km = min(math.hypot((a[0] - b[0]) * 111, (a[1] - b[1]) * 111 * math.cos(math.radians(a[0]))) for i, a in enumerate(cs) for b in cs[i + 1:])
    ok("test cities more than 40 km apart (one new city each)", km > 40, f"closest {km:.0f} km")
    ok("test cities far from India", all(lat < -40 for lat, _ in cs))
    spread = max(abs(h["hotel"]["lat"] - city_centre(h["city"])[0]) * 111 for h in w.hotels.values())
    ok("hotels within a few km of their city", spread < 8, f"{spread:.1f} km")
    d = [json.loads(x) for x in w.dump("LA").splitlines()]
    ok("dump: header, end, counts", d[0]["type"] == "header" and d[-1]["type"] == "end" and d[0]["hotels"] == sum(x.get("kind") == "upsert" for x in d)
       and d[0]["offers"] == sum(x.get("kind") == "rate" for x in d))
    full = World(7, 250)
    ok("full size: 4,000 LA hotels, 24,000 LA offers", len(full.la) == 4000 and len(full.live) == 24000, (len(full.la), len(full.live)))


def check_server():
    import server as srv
    log = srv.Log()
    w = World(7, 20)
    seg = log.add(w.apply(dict(seed=1, n=1000, mix="normal")), None)
    ok("server digest = host digest", seg["digest"] == digest(World(7, 20).apply(dict(seed=1, n=1000, mix="normal"))))
    now = time.time()
    ok("backlog: all released at once", log.released(now) == 1000)
    log.segments[0]["t0"] = now - 10.0
    r = log.add(w.apply(dict(seed=2, n=500, mix="normal")), 100)
    r["t0"] = now - 2.0
    ok("rate: released by schedule", log.released(now) == 1000 + 201, log.released(now))
    ok("rate: nothing of it before its t0", log.released(now - 2.5) == 1000)
    p = json.loads(log.page(0, 1))
    ok("probe since=0&limit=1 gives the head", p["position"] == log.released(time.time()) and len(p["events"]) == 1 and p["has_more"])
    since, seqs = 0, []
    while True:
        b = json.loads(log.page(since, 1000))
        seqs += [e["seq"] for e in b["events"]]
        since = b["next"]
        if not b["has_more"]:
            break
    ok("pages: every released seq once, in order", seqs == list(range(1, len(seqs) + 1)) and len(seqs) >= 1201)
    ok("first and last read recorded", log.segments[0]["first_served_at"] and log.segments[0]["last_served_at"] and log.segments[0]["served"] >= 1000
       and log.segments[1]["first_served_at"] and not log.segments[1]["last_served_at"])

    srv.SPEC = dict(seed=7, per_city=10)
    srv.WORLD = World(7, 10)
    srv.DUMPS = {"/la/db": srv.WORLD.dump("LA"), "/lb/db": srv.WORLD.dump("LB")}
    srv.MAIN, srv.CHECK, srv.GEN = srv.Log(), srv.Log(), threading.Lock()
    httpd = srv.ThreadingHTTPServer(("127.0.0.1", 0), srv.H)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{httpd.server_address[1]}"
    post = lambda path, body: json.loads(urllib.request.urlopen(urllib.request.Request(base + path, data=json.dumps(body).encode(),
                                                                                       headers={"Content-Type": "application/json"})).read())
    s = post("/control/segment", dict(seed=3, n=5000, mix="normal", rate=None))
    ok("HTTP: segment made, same changes as the host", s["first"] == 1 and s["digest"] == digest(World(7, 10).apply(dict(seed=3, n=5000, mix="normal"))))
    ok("HTTP: /la/db is the dump", urllib.request.urlopen(base + "/la/db").read() == World(7, 10).dump("LA"))
    post("/control/check", dict(n=20000))
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        srv.client(base + "/check/batch", 20000)
    out = json.loads(buf.getvalue())
    ok("supplier check client reads everything", out["events"] == 20000, f"{out['per_s']:,.0f}/s on the host")
    st = json.loads(urllib.request.urlopen(base + "/control/status").read())
    ok("status: head and released", st["head"] == 5000 and st["released"] == 5000)
    httpd.shutdown()


def check_delay():
    from common.delay import Tracker, growing, verdict, window_rate
    parts = [k % 4 for k in range(100)]                       # 25 changes per partition
    tr = Tracker(parts, t0=100.0, rate=10, start={0: 50, 1: 0, 2: 7, 3: 0})
    made, saved, behind, s = tr.at(105.05, {0: 50, 1: 0, 2: 7, 3: 0})
    ok("rate: made by schedule", made == 51, made)
    ok("nothing saved: oldest is change 0", saved == 0 and behind == 51 and abs(s - 5.05) < 1e-6, (saved, behind, s))
    made, saved, behind, s = tr.at(105.05, {0: 60, 1: 10, 2: 17, 3: 10})
    ok("40 saved: oldest unsaved is change 40, made at t0 + 4 s", saved == 40 and behind == 11 and abs(s - 1.05) < 1e-6, (saved, behind, s))
    made, saved, behind, s = tr.at(105.05, {0: 63, 1: 13, 2: 20, 3: 13})
    ok("all made ones saved: 0 behind", behind == 0 and s == 0.0, (saved, behind, s))
    ok("done only when all n saved", not tr.done({0: 74, 1: 25, 2: 32, 3: 25}) and tr.done({0: 75, 1: 25, 2: 32, 3: 25}))
    tb = Tracker([0, 1] * 10, t0=50.0, rate=None, start={})
    ok("backlog: all made at t0", tb.at(52.0, {0: 3, 1: 10})[0] == 20 and tb.at(52.0, {0: 3, 1: 10})[3] == 2.0)
    ts = [i * 0.5 for i in range(41)]
    ok("10-90% rate of a straight line", abs(window_rate(ts, [int(100 * t) for t in ts], 2000) - 100) < 3)
    ok("saw-tooth under the poll floor is not growing", not growing(ts, [5 * (t % 5) / 5 for t in ts], 0, 20)[0])
    ok("rising delay is growing", growing(ts, [2 + 0.5 * t for t in ts], 0, 20)[0])
    ok("verdict: not the bottleneck", verdict(9000, 9500, 99)["verdict"] == "not the bottleneck")
    ok("verdict: CPU-bound", verdict(3000, 9000, 97)["verdict"] == "bottleneck, CPU-bound")
    ok("verdict: waiting-bound", verdict(3000, 9000, 40)["verdict"] == "bottleneck, waiting-bound")


def check_compare():
    from common.compare import compare, expected
    w = World(7, 15)
    w.apply(dict(seed=4, n=4000, mix="half"))
    eo, el = expected(w)
    orows = [(k, v[0], v[1], v[2], v[3], v[4]) for k, v in eo.items()]
    lrows = [(k, v[0], False, v[1], v[2], v[3], v[4], v[5]) for k, v in el.items()]
    c = compare(w, orows, lrows)
    ok("compare: identical data passes", c["ok"], {k: c[k]["missing"] + c[k]["extra"] + c[k]["wrong"] for k in ("offers", "hotels")})
    removed = [o for o in World(7, 15).offers if o not in w.offers]
    bad = orows[3:] + [(orows[0][0], orows[0][1] - 1, *orows[0][2:]), (removed[0], 1, 1000.0, "RO", True, 3)]
    bad_l = [(lrows[0][0], lrows[0][1], False, "Other name", *lrows[0][4:])] + lrows[1:]
    c = compare(w, [tuple(map(str, r)) for r in bad], [tuple("t" if x is True else "f" if x is False else str(x) for x in r) for r in bad_l])
    ok("compare: finds missing, extra, wrong (psql text too)", c["offers"]["missing"] == 2 and c["offers"]["extra"] == 1 and c["offers"]["wrong"] == 1
       and c["hotels"]["wrong"] == 1 and c["removed_offers_still_in_tbo"] == 1 and not c["ok"], c["offers"])


def check_plans():
    from common import suite
    mix = suite("Mix/mix.py")
    c = mix.cost([dict(hotel_share=s, n=10000, clear_s=10000 * (0.0001 + s * 0.0004)) for s in (0.0, 0.2, 0.5)])
    ok("mix: a hotel change's cost from the three mixes", abs(c["hotel_vs_price"] - 5.0) < 0.01, c)
    ra = suite("run_all.py")
    m = ra.modules()
    q = dict(_wall=dict(ceiling=90),
             ceiling=dict(settings=dict(check_n=20000, n=10000), supplier=dict(per_s=30000), ingestor=dict(ingestor_per_s=5000), workers=dict(workers_per_s=12000)),
             strong=dict(points=[dict(workers=w, per_s=800 * w ** 0.6, prep_s=15, first_read_s=3, n=5000, gen_s=0.1) for w in (1, 2, 4, 8, 16)],
                         correct=[dict(seconds=1.0)]),
             weak=dict(points=[dict(workers=w, prep_s=15, catch_up_s=5) for w in (1, 2, 4, 8, 16)]),
             mix=dict(points=[dict(mix=x, per_s=3000) for x in ("prices", "normal", "half")]))
    r = ra.rates(q)
    plans = ra.ladder(ra.full_plans(m))
    mins = [sum(ra.estimate(p, r).values()) / 60 for _, p in plans]
    ok("the ladder cuts the plan (dropping 16 workers may not save time)", all(b <= a * 1.05 for a, b in zip(mins, mins[1:])) and mins[-1] < mins[0], [round(x, 1) for x in mins])
    name, p, e, tried = ra.choose(ra.full_plans(m), r, 45 * 60, 300)
    ok("the chosen plan fits the budget (or is the smallest)", (sum(e.values()) + 300) <= 45 * 60 or name == plans[-1][0], f"{name}: {tried[-1]['minutes']} min")
    print("      plans: " + "; ".join(f"{x['name']} {x['minutes']} min" for x in tried))


# ------------------------------------------------------------------ made-up results, for the figures
def synthetic(out):
    from common import suite
    rnd = random.Random(1)
    machine = dict(cpu="12th Gen Intel(R) Core(TM) i7-12650H", threads=16, ram_gb=30.6, docker="29.1.3", python="3.14.7", db_client="psycopg")
    base = lambda test, settings: dict(test=test, quick=False, synthetic=True, started="2026-12-23T12:00:00", machine=machine, settings=settings, points=[])
    corr = lambda label: dict(ok=True, label=label, offers=dict(in_tbo=50000, expected=50000, missing=0, extra=0, wrong=0), hotels=dict(missing=0, extra=0, wrong=0),
                              damage=[], seconds=0.8)
    use = lambda cores: dict(busy_cores=cores, workers_cores=cores * 0.6)

    c = base("ceiling", dict(check_n=100000, n=100000, workers=16))
    c["supplier"] = dict(events=100000, seconds=2.5, per_s=40000, vs_ingestor=6.7, ok_vs_ingestor=True)
    c["ingestor"] = dict(ingestor_per_s=6000, first_read_s=2.0, ingested_s=18.7, wall_s=19, series=[],
                         usage=dict(ingestor_cpu_mean_pct=96, ingestor_cpu_peak_pct=104, tbo_db_cpu_mean_pct=35, kafka_cpu_mean_pct=22, supplier_cpu_mean_pct=30, busy_cores=2.1),
                         cpu_series=[dict(t=t * 2.0, ingestor=3 if t < 1 else 92 + rnd.random() * 12, supplier=1 if t < 1 else 25 + rnd.random() * 10) for t in range(11)])
    c["workers"] = dict(workers_per_s=14500, start_s=12.4, series=[], usage=use(11.5))
    c["verdict"] = dict(verdict="bottleneck, CPU-bound", why="the ingestor moves 6,000/s, below the workers' 14,500/s; it used 96% of one core (CPU-bound from 85%)")
    c["correct"] = [corr("ceiling")]

    s = base("strong", dict(n=100000, workers=[1, 2, 4, 8, 16], mix="normal"))
    for w, t in ((1, 52.0), (2, 28.5), (4, 19.0), (8, 17.4), (16, 17.1)):
        s["points"].append(dict(workers=w, clear_s=t, per_s=round(100000 / t), ingest_s=16.7, first_read_s=rnd.random() * 5, prep_s=15, usage=use(min(16, 2 + 3 * w ** 0.7))))
    s["correct"] = [corr(f"strong {w} workers") for w in (1, 2, 4, 8, 16)]

    wk = base("weak", dict(per_worker=300, workers=[1, 2, 4, 8, 16], seconds=120, warm=15, mix="normal"))
    for i, w in enumerate((1, 2, 4, 8, 16)):
        g = w == 16
        series = [dict(t=t * 0.5, behind_s=(t * 0.5 % 5) + 0.4 + 0.1 * i + (0.06 * t * 0.5 if g else 0), behind=int(300 * w * ((t * 0.5 % 5) + 0.4))) for t in range(250)]
        st = dict(median_s=2.9 + 0.1 * i + (3 if g else 0), p95_s=5.2 + 0.1 * i + (5 if g else 0), worst_s=5.6 + 0.2 * i, median_changes=900 * w, p95_changes=1600 * w,
                  worst_changes=1700 * w, floor_s=5)
        wk["points"].append(dict(workers=w, rate=300 * w, series=series, steady=st, growing=g, growth_s_per_s=0.06 if g else 0.0, catch_up_s=4 + i, usage=use(1 + w * 0.5)))
    wk["correct"] = [corr(f"weak {w} workers") for w in (1, 2, 4, 8, 16)]

    mr = base("maxrate", dict(workers=16, rates=[500, 1000, 2000, 4000, 8000], seconds=45, mix="normal", cap=9000))
    for r in (500, 1000, 2000, 4000, 8000):
        g = r >= 8000
        series = [dict(t=t * 0.5, behind_s=(t * 0.5 % 5) + 0.3 + (0.4 * t * 0.5 if g else 0), behind=0) for t in range(100 if not g else 140)]
        mr["points"].append(dict(rate=r, growing=g, growth_s_per_s=0.4 if g else 0.01, steady=dict(p95_s=5.1 + (12 if g else 0) + r / 4000),
                                 end_behind_s=4.0 + (18 if g else 0), series=series, usage=use(2 + r / 1000)))
    mr.update(keeps_up_to=4000, first_not_kept=8000, correct=[corr("max rate")])

    mx = base("mix", dict(n=50000, workers=16, mixes=["prices", "normal", "half"]))
    for m, lab, t in (("prices", "all prices", 6.1), ("normal", "80% prices / 20% hotels", 9.0), ("half", "50% / 50%", 13.6)):
        mx["points"].append(dict(mix=m, label=lab, hotel_share=MIX[m], n=50000, clear_s=t, per_s=round(50000 / t), usage=use(9)))
    mx["cost"] = suite("Mix/mix.py").cost(mx["points"])
    mx["correct"] = [corr(f"mix {m}") for m in ("prices", "normal", "half")]

    out.mkdir(parents=True, exist_ok=True)
    for d in (c, s, wk, mr, mx):
        (out / f"{d['test']}.json").write_text(json.dumps(d))
    (out / "run_all.json").write_text(json.dumps(dict(plan="full plan", estimate_s=dict(ceiling=120, strong=600, weak=700, maxrate=400, mix=200),
                                                     quick_min=6.5, full_min=38.2, restore_min=4.1, total_min=50.3)))


def main():
    if sys.argv[1:] == ["--digest"]:
        print(fixed_digest())
        return
    out = Path(sys.argv[1])
    check_gen()
    check_server()
    check_delay()
    check_compare()
    check_plans()
    synthetic(out / "json")
    from common import suite
    suite("summarize.py").main(["--results", str(out / "json"), "--out", str(out / "figures"), "--md", str(out / "Results.md")])
    print(f"\n{'all passed' if not failures else 'FAILED: ' + ', '.join(failures)}; figures in {out / 'figures'}")
    raise SystemExit(bool(failures))


if __name__ == "__main__":
    main()
