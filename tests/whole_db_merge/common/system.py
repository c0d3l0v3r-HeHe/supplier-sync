"""
The running system, as the whole-database merge tests use it: docker compose, TBO's database, Kafka, the ingestor, the suppliers,
the test suppliers' server, and the containers' CPU and memory.

Resets. A full reset (once per session) empties TBO's database, Kafka and the stage storage the way tests/failures.py does, then keeps
a copy of the fresh database as the template "tbo_template". Every measurement then starts with a fast reset:
workers, enricher and ingestor stopped, Kafka's three topics deleted, TBO's database dropped and made again from the template, the
ingestor started (it makes the topics again), then the workers. The models volume and the suppliers' own databases are never touched,
and the template is dropped at the end. With no row in model_activation the shipped model (version 1) is active.
"""
import json
import os
import queue
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from glob import glob
from pathlib import Path

HERE = Path(__file__).resolve().parent
SUITE = HERE.parent                                  # tests/whole_db_merge
TESTS = SUITE.parent
ROOT = TESTS.parent
RESULTS = TESTS / "results" / "whole_db_merge"
LOGFILE = TESTS / "results" / "whole_db_merge.log"
sys.path.insert(0, str(TESTS))
from evaluate import CHECKS, prf, setting, sql, url   # noqa: E402,F401

API = url("INGESTOR_PORT", 8820)
TOURS = url("TOURS_PORT", 8850)
SUPPLIERS = {c: int(setting(f"SUPPLIER{i}_PORT", 8200 + i)) for i, c in enumerate("ABC", 1)}
PARTITIONS = 16
TOPICS = ("supplier.db", "supplier.batch", "supplier.stream")
TEST = "http://localhost:9100"                       # the test suppliers' server, as the ingestor sees it
IN = "/tmp/wdm"                                      # its files, inside the ingestor container
TEMPLATE = "tbo_template"
DEFAULT_WORKERS = int(setting("WORKERS", 4))
DEADLINE = {"at": None}                              # set by the runner: no merge waits past it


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
    end = time.time() + t
    last = None
    while time.time() < end:
        try:
            if x := f():
                return x
        except (OSError, RuntimeError, subprocess.SubprocessError) as e:
            last = e
        time.sleep(every)
    raise TimeoutError(f"timed out waiting for {what}" + (f" ({last})" if last else ""))


# ------------------------------------------------------------------ TBO's database
def psql(script, db="tbo", search=True, timeout=600):
    """Run a SQL script (stops at the first error); returns the rows, tab separated."""
    pre = "SET search_path=tbo;\n" if search else ""
    return compose("exec", "-T", "tbo-db", "psql", "-U", "tbo", "-d", db, "-X", "-q", "-At", "-F", "\t", "-v", "ON_ERROR_STOP=1",
                   input=pre + script, timeout=timeout)


class Session:
    """One psql kept open in the tbo-db container: cheap enough to ask several times a second while a merge runs."""

    def __init__(self):
        self.p, self.lines = None, None

    def open(self):
        self.close()
        self.p = subprocess.Popen(["docker", "compose", "exec", "-T", "tbo-db", "psql", "-U", "tbo", "-d", "tbo", "-X", "-q", "-At", "-F", "\t"],
                                  cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.lines = queue.Queue()
        threading.Thread(target=lambda p, q: [q.put(x) for x in p.stdout] + [q.put(None)], args=(self.p, self.lines), daemon=True).start()
        self.query("SET search_path=tbo")

    def close(self):
        if self.p and self.p.poll() is None:
            try:
                self.p.stdin.close()
                self.p.wait(5)
            except Exception:
                self.p.kill()
        self.p = None

    def query(self, q, timeout=60):
        if self.p is None or self.p.poll() is not None:
            self.open()
        self.p.stdin.write(q.strip().rstrip(";") + ";\n\\echo __END__\n")
        self.p.stdin.flush()
        out = []
        while True:
            x = self.lines.get(timeout=timeout)
            if x is None:
                self.p = None
                raise RuntimeError("psql closed: " + " ".join(out)[-300:])
            x = x.rstrip("\n")
            if x == "__END__":
                break
            out.append(x)
        bad = [x for x in out if "ERROR:" in x[:40]]
        if bad:
            raise RuntimeError(bad[0])
        return [x.split("\t") for x in out if x]


DB = Session()


# ------------------------------------------------------------------ Kafka and the workers
def kafka(*a, check=True):
    return compose("exec", "-T", "kafka", *a, check=check)


def delete_topics():
    """Deletes the three topics and waits until they are gone (else the ingestor would not make them again)."""
    script = ("B=/opt/kafka/bin; S=localhost:9092; $B/kafka-topics.sh --bootstrap-server $S --delete --topic 'supplier\\..*' >/dev/null 2>&1; "
              "for i in $(seq 120); do $B/kafka-topics.sh --bootstrap-server $S --list | grep -q '^supplier\\.' || exit 0; sleep 0.5; done; exit 1")
    kafka("sh", "-c", script)


def members():
    """Consumer group sync-workers: {consumer id: number of topic partitions it holds}, and whether every partition is held."""
    out = kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", "sync-workers", check=False)
    rows = [x.split() for x in out.splitlines() if x.startswith("sync-workers")]
    held = {}
    for r in rows:
        if len(r) > 6 and r[6] != "-":
            held[r[6]] = held.get(r[6], 0) + 1
    return held, len(rows) == len(TOPICS) * PARTITIONS and sum(held.values()) == len(rows)


def scale(n):
    """n workers, each holding its share of the 16 partitions."""
    compose("up", "-d", "--no-recreate", "--scale", f"worker={n}", "worker")

    def ready():
        held, all_held = members()
        return all_held and len(held) == n and len(container_ids("worker")) == n
    wait(ready, 180, 1.0, f"{n} workers to hold all partitions")


def container_ids(service):
    return compose("ps", "-q", service).split()


# ------------------------------------------------------------------ resets
def full_reset():
    log("full reset: new TBO database, Kafka and stage volumes (the models volume and the suppliers' databases are kept)")
    DB.close()
    compose("rm", "-sf", "tbo-db", "kafka", "ingestor", "worker", "enricher")
    project = json.loads(compose("config", "--format", "json"))["name"]
    for v in ("tbo-db", "kafka", "stage"):
        sh("docker", "volume", "rm", f"{project}_{v}", check=False)
    compose("up", "-d", "--wait", "tbo-db", "kafka", timeout=300)
    make = (f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='tbo' AND pid <> pg_backend_pid();\n"
            f"DROP DATABASE IF EXISTS {TEMPLATE};\nCREATE DATABASE {TEMPLATE} TEMPLATE tbo;\n")
    wait(lambda: psql(make, db="postgres", search=False) is not None, 60, 0.5, "a moment with nobody connected to tbo, to copy it")
    log("  template database made from the fresh TBO database")


def fast_reset(workers, before_ingestor=None, after_ingestor=None):
    """TBO's database back to the template, Kafka's topics empty, ingestor and n workers started. Returns its timings."""
    t = {"start": time.time()}
    DB.close()
    compose("kill", "worker", "enricher", "ingestor", check=False)
    killed = time.time()
    delete_topics()
    t["kafka"] = time.time()
    psql(f"DROP DATABASE IF EXISTS tbo WITH (FORCE);\nCREATE DATABASE tbo TEMPLATE {TEMPLATE};\n", db="postgres", search=False)
    t["database"] = time.time()
    if before_ingestor:
        before_ingestor()
    compose("up", "-d", "--no-recreate", "ingestor")
    wait(lambda: http(API + "/status", timeout=5), 180, 0.5, "the ingestor")
    t["ingestor"] = time.time()
    test_server()
    if after_ingestor:
        after_ingestor()
    t["prepared"] = time.time()
    time.sleep(max(0.0, killed + 11 - time.time()))          # killed workers leave the consumer group after 10 s (SESSION_TIMEOUT_MS)
    scale(workers)
    t["workers"] = time.time()
    return {k: round(v - t["start"], 2) for k, v in t.items() if k != "start"}


# ------------------------------------------------------------------ suppliers
def simulators(state):
    for p in SUPPLIERS.values():
        http(f"http://127.0.0.1:{p}/simulator?state={state}", post=True)


def inside(*cmd, check=True, input=None, timeout=600):
    return compose("exec", "-T", "ingestor", *cmd, check=check, input=input, timeout=timeout)


def copy_in(local, name):
    inside("mkdir", "-p", os.path.dirname(f"{IN}/{name}"))
    compose("cp", str(local), f"ingestor:{IN}/{name}")


def test_server():
    """The test suppliers' server in the ingestor container, (re)started after every ingestor start."""
    if not has_inside("server.py") or not has_inside("data.py"):
        copy_in(HERE / "server.py", "server.py")
        copy_in(HERE / "data.py", "data.py")
    try:
        if get_inside("/health", 3) == "ok":
            return
    except RuntimeError:
        pass
    compose("exec", "-d", "ingestor", "python", f"{IN}/server.py")
    wait(lambda: get_inside("/health", 3) == "ok", 30, 0.3, "the test suppliers' server")


def get_inside(path, timeout=120):
    code = f"import urllib.request;print(urllib.request.urlopen('{TEST}{path}',timeout={timeout}).read().decode())"
    return inside("python", "-c", code, timeout=timeout + 30).strip()


def has_inside(name):
    return inside("sh", "-c", f"test -s {IN}/{name} && echo y || true").strip() == "y"


def generate_inside(spec, name):
    """A load supplier's dump, made by data.py inside the ingestor container (kept there for the session)."""
    if has_inside(name):
        return None
    inside("mkdir", "-p", os.path.dirname(f"{IN}/{name}"))
    t = time.time()
    n = json.loads(inside("python", f"{IN}/data.py", "dump", json.dumps(spec), f"{IN}/{name}", timeout=1800).strip())
    return dict(n, seconds=round(time.time() - t, 2))


def register(code, feed_url, name=None):
    """A test supplier with only a whole-database feed."""
    feeds = json.dumps([{"kind": "db", "url": feed_url}])
    psql(f"INSERT INTO supplier (code, name, base_url, feeds) VALUES ('{code}', '{name or 'test supplier ' + code}', '{TEST}', '{feeds}') "
         f"ON CONFLICT (code) DO UPDATE SET feeds = EXCLUDED.feeds, enabled = true;")


def set_db_feed(code, feed_url):
    psql(f"""UPDATE supplier SET feeds = (SELECT jsonb_agg(CASE WHEN f->>'kind'='db' THEN jsonb_set(f, '{{url}}', '"{feed_url}"') ELSE f END)
             FROM jsonb_array_elements(feeds) f) WHERE code='{code}';""")


# ------------------------------------------------------------------ merging, timed
def start_merge(code):
    r = wait(lambda: http(f"{API}/merge/{code}", post=True), 60, 0.5, f"merge {code} to start")
    if "job" not in r:
        raise RuntimeError(f"merge {code}: {r}")
    return r["job"]


def watch(jobs, t0, timeout, tick=None):
    """Until every partition has applied every job's dump. Times from t0: reading ended, publishing ended, done."""
    ids, read_end = ",".join(map(str, jobs)), {}
    while True:
        rows = DB.query(f"SELECT id, state, (SELECT count(*) FROM sync_job_part p WHERE p.job_id=j.id), coalesce(extract(epoch FROM published_at), 0), "
                        f"coalesce(error, ''), coalesce(hotels, 0), coalesce(offers, 0) FROM sync_job j WHERE id IN ({ids})")
        now = time.time()
        for r in rows:
            if r[1] not in ("queued", "reading"):
                read_end.setdefault(r[0], now)
            if r[1] in ("failed", "cancelled", "confirm_removals"):
                raise RuntimeError(f"job {r[0]}: {r[1]} {r[4]}")
        if len(rows) == len(jobs) and all(int(r[2]) >= PARTITIONS for r in rows):
            break
        if tick:
            tick()
        if now - t0 > timeout:
            raise TimeoutError(f"merge not done after {timeout:.0f} s: {rows}")
        time.sleep(0.2)
    pub = [float(r[3]) for r in rows]
    return dict(seconds=round(now - t0, 3), read_s=round(max(read_end.values()) - t0, 3), publish_s=round(max(pub) - t0, 3),
                hotels=sum(int(r[5]) for r in rows), offers=sum(int(r[6]) for r in rows), jobs=[r[0] for r in rows])


def merge(codes, together=True, timeout=3600, tick=None):
    """Press merge for every code, all at once (or one after another), and wait for the end. Times in seconds from the first press."""
    DB.open()
    t0 = time.time()
    if DEADLINE["at"]:
        timeout = max(60.0, min(timeout, DEADLINE["at"] - t0))
    if together:
        r = watch([start_merge(c) for c in codes], t0, timeout, tick)
        r["codes"] = list(codes)
        return r
    steps = []
    for c in codes:
        t = time.time()
        s = watch([start_merge(c)], t, timeout, tick)
        steps.append(dict(s, code=c, started=round(t - t0, 3)))
    return dict(seconds=round(time.time() - t0, 3), steps=steps, codes=list(codes), hotels=sum(s["hotels"] for s in steps), offers=sum(s["offers"] for s in steps))


# ------------------------------------------------------------------ what the containers used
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


def mem(cid, kind="peak"):
    d = cgroup(cid)
    try:
        return int((d / f"memory.{kind}").read_text())
    except (TypeError, OSError, ValueError):
        return None


class Usage:
    """CPU seconds and memory of the workers and the other parts, over one merge. Call tick() while it runs."""

    def __init__(self):
        self.ids = {s: container_ids(s) for s in ("worker", "ingestor", "tbo-db", "kafka")}
        self.cpu0 = {c: cpu_s(c) for v in self.ids.values() for c in v}
        self.top = {c: 0 for c in self.ids["worker"]}

    def tick(self):
        for c in self.top:
            self.top[c] = max(self.top[c], mem(c, "current") or 0)

    def done(self):
        d = lambda c: None if self.cpu0[c] is None or cpu_s(c) is None else round(cpu_s(c) - self.cpu0[c], 2)
        parts = {r[0]: r[1] for r in DB.query("SELECT worker, string_agg(partition::text, ',' ORDER BY partition) FROM partition_state GROUP BY 1")}
        work = {r[0]: int(r[1]) for r in DB.query(
            "SELECT p.worker, count(*) FROM supplier_listing l JOIN city c ON c.name = l.city JOIN partition_state p ON p.partition = c.city_id % 16 GROUP BY 1")}
        workers = []
        for c in self.ids["worker"]:
            host = c[:12]
            peak = mem(c, "peak")
            workers.append(dict(id=host, cpu_s=d(c), mem_peak_mb=round(max(peak or 0, self.top[c]) / 2 ** 20, 1),
                                partitions=[int(x) for x in parts.get(host, "").split(",") if x], listings=work.get(host, 0)))
        workers.sort(key=lambda w: (w["partitions"] or [99])[0])
        return dict(workers=workers, **{s.replace("-", "_") + "_cpu_s": sum(filter(None, (d(c) for c in self.ids[s]))) for s in ("ingestor", "tbo-db", "kafka")})


# ------------------------------------------------------------------ the session around a test run
def check_ready(force=False):
    try:
        http(API + "/status", timeout=5)
    except OSError:                                  # e.g. a run stopped half way left it stopped
        compose("up", "-d", "--no-recreate", "tbo-db", "kafka", "ingestor", timeout=300)
        wait(lambda: http(API + "/status", timeout=5), 120, 1, "the ingestor (is the system up? docker compose up -d)")
    decided = DB.query("SELECT count(*) FROM review_queue WHERE decision IS NOT NULL")[0][0]
    if int(decided) and not force:
        raise SystemExit(f"{decided} reviews have been decided in TBO's database; the resets would lose them. Run again with --force to go on anyway.")


def begin(force=False):
    check_ready(force)
    simulators("pause")
    full_reset()


def restore():
    """Leaves the system as fresh.sh would: TBO from its template with A, B, C and the tours merged, default worker count, enricher on."""
    log("restore: fresh database, A, B and C merged, default workers, enricher and search running")
    fast_reset(DEFAULT_WORKERS)
    compose("up", "-d", "--no-recreate", "enricher")
    for c in "ABC":
        merge([c])
    try:
        compose("restart", "search", "console", "tours", "trainer", check=False)
        wait(lambda: http(TOURS + "/status", timeout=5), 120, 1, "tours")
        for c in "XYZ":
            http(f"{TOURS}/merge/{c}", post=True)
    except Exception as e:
        log("  tours not merged again:", e)
    inside("rm", "-rf", f"{IN}/gen", check=False)
    psql(f"DROP DATABASE IF EXISTS {TEMPLATE};", db="postgres", search=False)
    simulators("resume")
    DB.close()
