"""
The comparison: ordinary workers on the same suppliers.      python3 tests/simple_workers.py       (needs the running system; writes only to its own schema)

Four workers take messages from one shared queue and write them to PostgreSQL, as a first version usually does: a message counts as done when
it is handed out, the last write wins, and a worker looks for the hotel before it creates one. While they merge all three databases, the suppliers
keep changing prices, and one worker dies half way. Afterwards every row is compared with what the suppliers have now.
The hotel rule is deliberately simple (same name and house number in the same city) and the same for one worker and for four, so the difference
between the two is the effect of working in parallel, not of the matching. The same situation for our system is in tests/failures.py.
Everything these workers get wrong can be fixed by hand (version checks, late acknowledgement, locks): this shows what has to be fixed.
"""
import json
import queue
import re
import subprocess
import sys
import threading
import time
import urllib.request

from evaluate import ROOT
from failures import SUP, simulators

CODE = r'''
import json, queue, re, sys, threading, psycopg
N = int(sys.argv[1]); KILL = len(sys.argv) > 2
q = queue.Queue(); go = threading.Event(); lost = []
db = lambda: psycopg.connect("dbname=tbo user=tbo password=" + __import__("os").environ["PW"] + " host=tbo-db", autocommit=True, options="-c search_path=simple")
with db() as c:
    c.execute("DROP SCHEMA IF EXISTS simple CASCADE"); c.execute("CREATE SCHEMA simple")
    c.execute("CREATE TABLE hotel (id bigserial PRIMARY KEY, k text); CREATE INDEX ON hotel (k); CREATE TABLE listing (id text PRIMARY KEY, version int, hotel bigint); CREATE TABLE offer (id text PRIMARY KEY, version int)")
def key(h):
    n = lambda s: re.sub(r"[^a-z0-9]+", " ", str(s or "").lower()).strip()
    return n(h["name"]) + "|" + "".join(re.findall(r"\d+", h["address"] or "")[:1]) + "|" + n(h["city"])
def work(i):
    c = db(); done = 0
    while True:
        batch = [q.get()]
        while len(batch) < 100 and not q.empty():
            try: batch.append(q.get_nowait())
            except queue.Empty: break
        for j, e in enumerate(batch):
            if e is None:
                q.put(None); return
            if KILL and i == 0 and done == 1500:
                lost.extend(batch[j:]); return
            done += 1
            if e["kind"] == "rate":
                c.execute("INSERT INTO offer VALUES (%s,%s) ON CONFLICT (id) DO UPDATE SET version=EXCLUDED.version", (e["offer_id"], e["version"]))
            elif e["kind"] == "upsert":
                k = key(e["hotel"]); r = c.execute("SELECT id FROM hotel WHERE k=%s LIMIT 1", (k,)).fetchone()
                h = r[0] if r else c.execute("INSERT INTO hotel (k) VALUES (%s) RETURNING id", (k,)).fetchone()[0]
                c.execute("INSERT INTO listing VALUES (%s,%s,%s) ON CONFLICT (id) DO UPDATE SET version=EXCLUDED.version, hotel=EXCLUDED.hotel", (e["listing_id"], e["version"], h))
            else:
                c.execute("DELETE FROM listing WHERE id=%s", (e["listing_id"],))
ts = [threading.Thread(target=work, args=(i,)) for i in range(N)]
[t.start() for t in ts]
for ln in sys.stdin: q.put(json.loads(ln))
q.put(None); [t.join() for t in ts]
with db() as c:
    out = dict(rows=c.execute("SELECT id, version FROM listing UNION ALL SELECT id, version FROM offer").fetchall(), twice=c.execute("SELECT count(*) - count(DISTINCT k) FROM hotel").fetchone()[0], lost=len(lost))
    c.execute("DROP SCHEMA simple CASCADE")
print(json.dumps(out))
'''


def run(workers, kill):
    """Feeds the workers the three dumps, mixed as they arrive, and at the same time every live change."""
    pw = re.search(r"TBO_DB_PASSWORD=(.*)", (ROOT / ".env").read_text()).group(1)
    p = subprocess.Popen(["docker", "compose", "exec", "-T", "-e", "PW=" + pw, "ingestor", "python", "-c", CODE, str(workers), *(["kill"] if kill else [])], cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    lock, out = threading.Lock(), queue.Queue()

    def put(e):
        with lock:
            p.stdin.write(json.dumps(e) + "\n")

    def one(c, port):
        base = f"http://127.0.0.1:{port}"
        rows = [json.loads(x) for x in urllib.request.urlopen(base + "/db")]
        pos, rows = rows[0]["position"], [r for r in rows if r.get("kind")]
        n = 0
        for i, r in enumerate(rows):
            put(r)
            if i % 200 == 0:                                       # live changes come in between
                b = json.load(urllib.request.urlopen(f"{base}/batch?since={pos}&limit=5000"))
                pos, n = b["next"], n + len(b["events"])
                [put(e) for e in b["events"]]
                time.sleep(.02)
        out.put((c, pos, n))
    ts = [threading.Thread(target=one, args=x) for x in SUP.items()]
    [t.start() for t in ts]
    [t.join() for t in ts]
    simulators(state="pause")
    n = 0
    while not out.empty():
        c, pos, k = out.get()
        ev = json.load(urllib.request.urlopen(f"http://127.0.0.1:{SUP[c]}/batch?since={pos}&limit=5000"))["events"]
        [put(e) for e in ev]
        n += k + len(ev)
    p.stdin.close()
    r = json.loads(p.stdout.read())
    want = {}
    for port in SUP.values():
        for ln in urllib.request.urlopen(f"http://127.0.0.1:{port}/db"):
            e = json.loads(ln)
            if e.get("kind"):
                want[e.get("listing_id") or e["offer_id"]] = e["version"]
    got = {i: v for i, v in r["rows"]}
    return dict(live_changes=n, rows=len(want), missing=len(want.keys() - got.keys()), old=sum(got[i] < v for i, v in want.items() if i in got), hotels_made_twice=r["twice"], lost_messages=r["lost"])


def main():
    try:
        for name, w, kill in (("one worker", 1, False), ("four workers", 4, False), ("four workers, one dies", 4, True)):
            simulators(state="resume", rate=100)
            time.sleep(1)
            print(f"{name:26}", run(w, kill), flush=True)
    finally:
        simulators(state="resume", rate=5)


if __name__ == "__main__":
    sys.exit(main())
