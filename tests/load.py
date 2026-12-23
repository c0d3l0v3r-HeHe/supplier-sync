"""
How many supplier changes per second the system keeps up with.     python3 tests/load.py [--backlog-only]

1  Ramp: the three suppliers change faster and faster. At each step: how many changes they made, how many reached
   Kafka, how many the workers saved to PostgreSQL, and how far behind the workers were at the end.
2  Backlog: the workers are stopped for 3 minutes while the suppliers run flat out, then started again with 1, 2, 4 and 8 workers.
   How fast they clear the backlog is what the workers can do, without the suppliers' own limit in the way.

Every change is a real one from the suppliers' simulators (80% prices, 20% hotel details), so nothing has to be undone:
at the end the simulators go back to 5 changes per second, 4 workers run, and TBO is checked against the suppliers.
The numbers belong to this computer (see the README on what laptop numbers mean).
"""
import json
import subprocess
import sys
import threading
import time

from failures import API, SUP, http, sh, simulators

STEP = 30                                   # seconds per ramp step
RATES = [5, 25, 50, 100, 200, 400, 5000]    # changes per second asked of each supplier; 5000 = as fast as it can

PROBE = r"""
import json, os, sys, time, psycopg
from confluent_kafka import Consumer, TopicPartition
c = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "load-probe"})
db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
topics = ["supplier.db", "supplier.batch", "supplier.stream"]
while True:
    end = {}
    for t in topics:
        parts = c.list_topics(t, timeout=5).topics[t].partitions
        end[t] = sum(c.get_watermark_offsets(TopicPartition(t, p), timeout=5)[1] for p in parts)
    saved = db.execute("SELECT coalesce(sum(offsets[1]),0), coalesce(sum(offsets[2]),0), coalesce(sum(offsets[3]),0) FROM tbo.partition_state").fetchone()
    print(json.dumps(dict(t=time.time(), end=sum(end.values()), live_end=end["supplier.batch"] + end["supplier.stream"], saved=int(sum(saved)))), flush=True)
    time.sleep(0.25)
"""


class Probe:
    """Kafka's end offsets and the offsets the workers saved, once a second (run inside the search container)."""
    def __init__(self):
        self.rows, self.p = [], subprocess.Popen(["docker", "compose", "exec", "-T", "search", "python", "-c", PROBE], stdout=subprocess.PIPE, text=True)
        threading.Thread(target=self.read, daemon=True).start()
        while not self.rows:
            time.sleep(0.2)

    def read(self):
        for ln in self.p.stdout:
            self.rows.append(json.loads(ln))

    def last(self):
        return self.rows[-1]

    def behind(self):
        """Seconds between a change reaching Kafka and the workers saving it, for the newest change saved."""
        now = self.last()
        first = next((r for r in self.rows if r["end"] >= now["saved"]), now)
        return now["t"] - first["t"]


def made():
    return sum(http(f"http://127.0.0.1:{p}/")["position"] for p in SUP.values())


def ramp(probe):
    print(f"\n1  Ramp: each step {STEP} s; rates are for the three suppliers together\n")
    print(f"{'asked':>8} {'made':>8} {'to Kafka':>9} {'saved':>8} {'behind at end':>14}   per second")
    out = []
    for r in RATES:
        simulators(state="resume", rate=r)
        time.sleep(3)
        m0, k0, t0 = made(), probe.last(), time.time()
        time.sleep(STEP)
        m1, k1, t1 = made(), probe.last(), time.time()
        dt = t1 - t0
        row = dict(asked=3 * r, made=(m1 - m0) / dt, kafka=(k1["end"] - k0["end"]) / dt, saved=(k1["saved"] - k0["saved"]) / dt,
                   lag=k1["end"] - k1["saved"], behind=probe.behind())
        out.append(row)
        asked = "max" if r >= 5000 else f"{3 * r:,}"
        print(f"{asked:>8} {row['made']:>8,.0f} {row['kafka']:>9,.0f} {row['saved']:>8,.0f} {row['behind']:>8.1f} s, {row['lag']:,} waiting")
    return out


def drain(probe, workers, build=180):
    """Stop the workers, let the suppliers run flat out, then time how fast `workers` workers clear the backlog."""
    sh("docker", "compose", "stop", "worker")
    simulators(state="resume", rate=5000)
    time.sleep(build)
    simulators(state="resume", rate=5)
    time.sleep(2)
    start = probe.last()
    backlog = start["end"] - start["saved"]
    sh("docker", "compose", "up", "-d", "--no-deps", "--scale", f"worker={workers}", "worker")
    t0 = time.time()
    while True:
        time.sleep(0.1)
        now = probe.last()
        if now["end"] - now["saved"] <= 20:            # 5 changes per second keep arriving
            break
        if time.time() - t0 > 900:
            print("   gave up after 15 minutes")
            break
    took = time.time() - t0
    rate = (now["saved"] - start["saved"]) / took
    print(f"{workers:>8} {backlog:>10,} {took:>8.1f} s {rate:>10,.0f}")
    return dict(workers=workers, backlog=backlog, seconds=took, rate=rate)


def main():
    http(API + "/status")
    probe = Probe()
    out = dict(ramp=[] if "--backlog-only" in sys.argv else ramp(probe))
    simulators(state="resume", rate=5)
    print("\n2  Backlog: workers stopped for 180 s while the suppliers ran flat out, then started again")
    print("   (includes the time a new worker takes to load its cities)\n")
    print(f"{'workers':>8} {'backlog':>10} {'cleared in':>10} {'per second':>10}")
    out["drain"] = [drain(probe, n) for n in (1, 2, 4, 8)]
    sh("docker", "compose", "up", "-d", "--no-deps", "--scale", "worker=4", "worker")
    probe.p.terminate()
    from outages import differences
    from failures import settled
    simulators(state="pause")
    settled()
    d, n = differences()
    print(f"\nafterwards: {n:,} rows compared with the suppliers, {d} different")
    simulators(state="resume", rate=5)
    json.dump(out, open("tests/load_result.json", "w"), indent=1)
    return d == 0


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
