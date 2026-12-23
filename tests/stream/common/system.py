"""
The running system, as the stream tests use it: docker compose, TBO's database (one psycopg connection from the host, never
`docker compose exec psql` in a loop), Kafka's consumer group, the ingestor, the suppliers, and the load suppliers' server.

Reset (once per session, like tests/failures.py): TBO's database, Kafka and the stage storage are emptied; the models volume and the
suppliers' own databases are kept. With no row in model_activation the shipped model (version 1) is active.
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from glob import glob
from pathlib import Path

import psycopg

HERE = Path(__file__).resolve().parent
SUITE = HERE.parent                                  # tests/stream
TESTS = SUITE.parent
ROOT = TESTS.parent
RESULTS = TESTS / "results" / "stream"
LOGFILE = TESTS / "results" / "stream.log"
sys.path.insert(0, str(TESTS))
from evaluate import CHECKS, setting, url   # noqa: E402

API = url("INGESTOR_PORT", 8820)
TOURS = url("TOURS_PORT", 8850)
DB_URL = f"host=127.0.0.1 port={setting('TBO_DB_PORT', 5434)} user=tbo password={setting('TBO_DB_PASSWORD', 'tbo-local')} dbname=tbo options='-c search_path=tbo'"
SUPPLIERS = {c: int(setting(f"SUPPLIER{i}_PORT", 8200 + i)) for i, c in enumerate("ABC", 1)}
PARTITIONS = 16
TEST = "http://localhost:9300"                       # the load suppliers' server, as the ingestor sees it
IN = "/tmp/stream"                                   # its files, inside the ingestor container
DEFAULT_WORKERS = int(setting("WORKERS", 4))
STATE = {"workers": None, "server_files": set()}


def log(*a):
    line = time.strftime("%H:%M:%S ") + " ".join(map(str, a))
    print(line, flush=True)
    LOGFILE.parent.mkdir(parents=True, exist_ok=True)
    with LOGFILE.open("a") as f:
        f.write(line + "\n")


def sh(*a, check=True, input=None, timeout=600):
    r = subprocess.run(a, cwd=ROOT, capture_output=True, text=True, input=input, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(a[:6])}... failed ({r.returncode}): {(r.stderr or r.stdout).strip()[-600:]}")
    return r.stdout


def compose(*a, **k):
    return sh("docker", "compose", *a, **k)


def http(u, body=None, post=False, timeout=30):
    r = urllib.request.Request(u, data=json.dumps(body).encode() if body is not None else (b"" if post else None), headers={"Content-Type": "application/json"})
    try:
        return json.load(urllib.request.urlopen(r, timeout=timeout))
    except urllib.error.HTTPError as e:
        try:
            return json.load(e)
        except ValueError:
            raise OSError(f"HTTP {e.code} from {u}")


def wait(f, t=120, every=0.3, what="the system"):
    end, last = time.time() + t, None
    while time.time() < end:
        try:
            if x := f():
                return x
        except (OSError, RuntimeError, psycopg.Error, subprocess.SubprocessError) as e:
            last = e
        time.sleep(every)
    raise TimeoutError(f"timed out waiting for {what}" + (f" ({last})" if last else ""))


# ------------------------------------------------------------------ TBO's database: one connection, kept open
class Db:
    def __init__(self):
        self.c = None

    def conn(self):
        if self.c is None or self.c.closed or self.c.broken:
            self.c = psycopg.connect(DB_URL, autocommit=True, connect_timeout=5)
        return self.c

    def q(self, sql, args=None):
        try:
            cur = self.conn().execute(sql, args)
        except psycopg.OperationalError:
            self.c = None
            cur = self.conn().execute(sql, args)
        return cur.fetchall() if cur.description else []

    def close(self):
        if self.c is not None:
            self.c.close()
        self.c = None


DB = Db()


def offsets():
    """Next offset of supplier.stream and supplier.batch per partition, as the workers saved them with TBO's data."""
    st, ba = [0] * PARTITIONS, [0] * PARTITIONS
    for p, s, b in DB.q("SELECT partition, offsets[1], offsets[2] FROM partition_state"):
        if 0 <= p < PARTITIONS:
            st[p], ba[p] = int(s), int(b)
    return st, ba


def feed_positions(codes):
    return {(s, k): int(p) for s, k, p in DB.q("SELECT supplier, kind, position FROM feed_position WHERE supplier = ANY(%s)", (list(codes),))}


def feed_saves():
    """How many times the ingestor has saved a feed position (once per group of changes it sent to Kafka)."""
    r = DB.q("SELECT n_tup_ins + n_tup_upd FROM pg_stat_user_tables WHERE schemaname='tbo' AND relname='feed_position'")
    return int(r[0][0]) if r else None


def damage():
    """evaluate.py's consistency checks that found something (none expected)."""
    found = {n: int(DB.q(f"SELECT count(*) FROM ({q}) x")[0][0]) for n, q in CHECKS.items()}
    return {n: v for n, v in found.items() if v}


# ------------------------------------------------------------------ Kafka's consumer group and the workers
def members():
    out = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe",
                  "--group", "sync-workers", check=False)
    rows = [x.split() for x in out.splitlines() if x.startswith("sync-workers")]
    held = {}
    for r in rows:
        if len(r) > 6 and r[6] != "-":
            held[r[6]] = held.get(r[6], 0) + 1
    return held, len(rows) >= 3 * PARTITIONS and sum(held.values()) == len(rows)


def container_ids(service):
    return compose("ps", "-q", service).split()


def scale(n):
    """n workers in the consumer group, every partition held (past 16 workers, some hold none)."""
    if STATE["workers"] == n:
        return 0.0
    t = time.time()
    compose("up", "-d", "--no-recreate", "--scale", f"worker={n}", "worker")

    def ready():
        held, all_held = members()
        return all_held and len(container_ids("worker")) == n and len(held) == min(n, PARTITIONS)
    wait(ready, 240, 1.0, f"{n} workers to hold all partitions")
    STATE["workers"] = n
    return round(time.time() - t, 2)


# ------------------------------------------------------------------ the session: reset at the start, restore at the end
def simulators(state):
    for p in SUPPLIERS.values():
        http(f"http://127.0.0.1:{p}/simulator?state={state}", post=True)


def reset():
    """TBO's database, Kafka and the stage storage emptied; the ingestor started; the enricher left off (it would compete for CPU)."""
    log("reset: new TBO database, Kafka and stage volumes (the models volume and the suppliers' databases are kept)")
    t = time.time()
    DB.close()
    compose("rm", "-sf", "tbo-db", "kafka", "ingestor", "worker", "enricher")
    project = json.loads(compose("config", "--format", "json"))["name"]
    for v in ("tbo-db", "kafka", "stage"):
        sh("docker", "volume", "rm", f"{project}_{v}", check=False)
    compose("up", "-d", "--wait", "ingestor", timeout=600)
    wait(lambda: http(API + "/status", timeout=5), 180, 0.5, "the ingestor")
    STATE["workers"], STATE["server_files"] = None, set()
    start_server()
    scale(16)                                        # merges need workers too: the tests' default is 16
    return round(time.time() - t, 1)


def check_ready(force=False):
    try:
        http(API + "/status", timeout=5)
    except OSError:
        compose("up", "-d", "--no-recreate", "tbo-db", "kafka", "ingestor", timeout=300)
        wait(lambda: http(API + "/status", timeout=5), 120, 1, "the ingestor (is the system up? docker compose up -d)")
    decided = int(DB.q("SELECT count(*) FROM review_queue WHERE decision IS NOT NULL")[0][0])
    if decided and not force:
        raise SystemExit(f"{decided} reviews have been decided in TBO's database; the reset would lose them. Run again with --force to go on anyway.")


def begin(force=False):
    check_ready(force)
    simulators("pause")
    return reset()


def restore():
    """Leaves the system as fresh.sh would, without building images: TBO emptied, A, B, C and the tours merged, default workers,
    enricher on, simulators running."""
    log("restore: fresh TBO database, A, B and C merged, default workers, enricher on")
    reset()
    scale(DEFAULT_WORKERS)
    compose("up", "-d", "--no-recreate", "enricher", "search", "console", "tours", "trainer", check=False)
    for c in "ABC":
        merge([c], timeout=900)
    try:
        wait(lambda: http(TOURS + "/status", timeout=5), 120, 1, "tours")
        for c in "XYZ":
            http(f"{TOURS}/merge/{c}", post=True)
    except Exception as e:
        log("  tours not merged again:", e)
    simulators("resume")
    stop_server()
    DB.close()


# ------------------------------------------------------------------ the load suppliers' server, inside the ingestor container
def inside(*cmd, check=True, input=None, timeout=600):
    return compose("exec", "-T", "ingestor", *cmd, check=check, input=input, timeout=timeout)


def ctl(path, body=None, timeout=120):
    """One request to the server, from inside the container (its port is not published)."""
    data = "None" if body is None else repr(json.dumps(body))
    code = (f"import urllib.request,sys;d={data};r=urllib.request.Request('{TEST}{path}',data=None if d is None else d.encode(),"
            f"headers={{'Content-Type':'application/json'}});sys.stdout.write(urllib.request.urlopen(r,timeout={timeout}).read().decode())")
    out = inside("python", "-c", code, timeout=timeout + 30).strip()
    return out if path == "/health" else json.loads(out)


def start_server():
    inside("mkdir", "-p", IN)
    compose("cp", str(HERE / "server.py"), f"ingestor:{IN}/server.py")
    try:
        if ctl("/health", timeout=3) == "ok":
            return
    except RuntimeError:
        pass
    compose("exec", "-d", "ingestor", "python", f"{IN}/server.py")
    wait(lambda: ctl("/health", timeout=3) == "ok", 30, 0.3, "the load suppliers' server")


def stop_server():
    """The load suppliers' server out of the ingestor container (it is only for the tests)."""
    kill = ("import os, signal\n"                            # no pkill in the image
            "for p in [p for p in os.listdir('/proc') if p.isdigit() and int(p) != os.getpid()]:\n"
            "    try:\n"
            f"        if b'{IN}/server.py' in open(f'/proc/{{p}}/cmdline', 'rb').read():\n"
            "            os.kill(int(p), signal.SIGTERM)\n"
            "    except OSError:\n"
            "        pass\n")
    inside("python", "-c", kill, check=False)
    inside("rm", "-rf", IN, check=False)


def put(name, rows):
    """Lines -> a file in the container (docker cp, no copy through a pipe)."""
    with tempfile.NamedTemporaryFile("w", suffix=".ndjson", delete=False) as f:
        for r in rows:
            f.write(r + "\n")
        local = f.name
    try:
        compose("cp", local, f"ingestor:{IN}/{name}")
    finally:
        os.unlink(local)
    inside("chmod", "a+r", f"{IN}/{name}", check=False)
    return f"{IN}/{name}"


def selftest(n):
    """How fast the server alone hands out n changes to one reader in its own process."""
    r = ctl("/ctl/selftest", dict(n=n))
    out = inside("python", f"{IN}/server.py", "read", f"{TEST}/{r['code']}/stream?since=0", str(n), timeout=600)
    return json.loads(out.strip().splitlines()[-1])


# ------------------------------------------------------------------ test suppliers in TBO
def register(code, feeds, start=0):
    """A test supplier. feeds: kinds among db, batch, stream. Its live feeds start at `start` (a new feed would start from "now")."""
    for k in feeds:
        if k != "db":
            DB.q("INSERT INTO feed_position (supplier, kind, position) VALUES (%s,%s,%s) ON CONFLICT (supplier, kind) DO UPDATE SET position=EXCLUDED.position",
                 (code, k, start))
    f = json.dumps([{"kind": k, "url": f"{TEST}/{code}/{k}"} for k in feeds])
    DB.q("INSERT INTO supplier (code, name, base_url, feeds) VALUES (%s,%s,%s,%s) ON CONFLICT (code) DO UPDATE SET feeds=EXCLUDED.feeds, enabled=true",
         (code, f"stream test supplier {code}", f"{TEST}/{code}", f))


def enable(codes, on=True):
    """Live feeds on or off (the ingestor looks every 3 s); waits until the ingestor shows them so."""
    DB.q("UPDATE supplier SET enabled=%s WHERE code = ANY(%s)", (on, list(codes)))

    def done():
        feeds = {(f["supplier"], f["kind"]): f["status"] for f in http(API + "/status", timeout=5)["feeds"]}
        mine = {k: v for k, v in feeds.items() if k[0] in codes}
        return all(v == "live" or v == "up to date" or v == "reading" for v in mine.values()) and len(mine) > 0 if on else not mine
    wait(done, 60, 0.5, f"the feeds of {codes} to be {'on' if on else 'off'}")


def start_merge(code):
    r = wait(lambda: http(f"{API}/merge/{code}", post=True), 60, 0.5, f"merge {code} to start")
    if "job" not in r:
        raise RuntimeError(f"merge {code}: {r}")
    return r["job"]


def merge(codes, timeout=1800):
    """Press merge for each code (one after another: the first decides the order the test cities are made in), wait for every partition."""
    t0 = time.time()
    for code in codes:
        j = start_merge(code)

        def done():
            r = DB.q("SELECT state, coalesce(error,''), (SELECT count(*) FROM sync_job_part p WHERE p.job_id=j.id) FROM sync_job j WHERE id=%s", (j,))
            if r and r[0][0] in ("failed", "cancelled", "confirm_removals"):
                raise SystemExit(f"merge {code}: {r[0][0]} {r[0][1]}")
            return r and int(r[0][2]) >= PARTITIONS
        wait(done, timeout, 0.3, f"the merge of {code}")
    return round(time.time() - t0, 1)


def city_ids(names):
    return {n: int(i) for n, i in DB.q("SELECT name, city_id FROM city WHERE name = ANY(%s)", (list(names),))}


def ingestor_status():
    return http(API + "/status", timeout=5)


def restart_ingestor():
    """The ingestor container restarted (its feeds resume from their saved positions); the server inside it is started again."""
    compose("restart", "ingestor", timeout=300)
    wait(lambda: http(API + "/status", timeout=5), 180, 0.3, "the ingestor after its restart")
    start_server()


# ------------------------------------------------------------------ what the containers use: cgroup files, read every 2 s
def cgroup(cid):
    for d in glob(f"/sys/fs/cgroup/system.slice/docker-{cid}*.scope") + glob(f"/sys/fs/cgroup/docker/{cid}*"):
        return Path(d)
    return None


def cpu_s(cid):
    d = cgroup(cid)
    try:
        return int(next(x.split()[1] for x in (d / "cpu.stat").read_text().splitlines() if x.startswith("usage_usec"))) / 1e6
    except (TypeError, OSError, StopIteration):
        return None


def mem(cid):
    d = cgroup(cid)
    try:
        return int((d / "memory.current").read_text())
    except (TypeError, OSError, ValueError):
        return None
