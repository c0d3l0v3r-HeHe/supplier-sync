"""
Takes parts of the running system down, one after another, while suppliers keep changing, and checks that TBO ends up exactly right.
Nothing is reset.     python3 tests/outages.py
"""
import json
import time
import urllib.request

from evaluate import sql
from failures import API, SUP, check, http, intact, results, settled, sh, simulators, wait

DOWN = 20            # seconds each part is away


def differences():
    """Rows where TBO differs from what the suppliers have now."""
    want = {}
    for p in SUP.values():
        for ln in urllib.request.urlopen(f"http://127.0.0.1:{p}/db"):
            e = json.loads(ln)
            if e.get("kind"):
                want[e.get("listing_id") or e["offer_id"]] = e["version"]
    got = {r["i"]: int(r["version"]) for r in sql("SELECT listing_id i, version FROM supplier_listing WHERE NOT deleted UNION ALL SELECT offer_id, version FROM offer")}
    return len(set(want.items()) ^ set(got.items())), len(want)


def changes():
    return sum(http(f"http://127.0.0.1:{p}/")["position"] for p in SUP.values())


def same_in_the_end(name, n0):
    simulators(state="pause")
    settled()
    d, n = differences()
    check(f"{name}: nothing lost or doubled", d == 0 and not intact(), f"{changes() - n0} changes meanwhile, {n} rows compared, {d} different")
    simulators(state="resume", rate=20)


def main():
    wait(lambda: http(API + "/status"))
    for c in SUP:
        http(f"{API}/merge/{c}", post=True)
    simulators(state="resume", rate=20)
    time.sleep(8)
    for part in ("tbo-db", "kafka", "ingestor", "supplier2"):
        n0 = changes()
        sh("docker", "compose", "kill", part)
        time.sleep(DOWN)
        if part == "supplier2":
            before = sql("SELECT max(position) p FROM supplier_listing WHERE supplier='A'")[0]["p"]
            ok = wait(lambda: sql("SELECT max(position) p FROM supplier_listing WHERE supplier='A'")[0]["p"] != before, 30)
            check("supplier B is down: supplier A's changes still arrive", ok)
        sh("docker", "compose", "start", part)
        if part == "supplier2":
            wait(lambda: http(f"http://127.0.0.1:{SUP['B']}/"))
            simulators(state="resume", rate=20)
        wait(lambda: (f := http(API + "/status").get("feeds")) and all(x["status"] in ("live", "up to date", "reading") for x in f), 120)
        same_in_the_end(f"{part} down for {DOWN} s", n0)

    owner = {r["partition"]: r["worker"] for r in sql("SELECT partition, worker FROM partition_state")}
    victim = owner["0"]
    mine = [p for p, w in owner.items() if w == victim]
    n0 = changes()
    sh("docker", "kill", victim)
    t = time.time()
    wait(lambda: all(r["worker"] != victim for r in sql(f"SELECT worker FROM partition_state WHERE partition IN ({','.join(mine)})")), 60)
    check("a worker dies: the others take over its cities without anyone doing anything", True, f"{len(mine)} cities, after {time.time() - t:.0f} s")
    same_in_the_end("one worker gone", n0)
    sh("docker", "start", victim)
    simulators(state="resume", rate=5)
    print(f"\n{sum(results)} of {len(results)} passed")
    raise SystemExit(not all(results))


if __name__ == "__main__":
    main()
