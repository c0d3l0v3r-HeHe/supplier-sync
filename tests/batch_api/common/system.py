"""
The running system as the batch API tests use it: docker compose, TBO's database, Kafka, the workers, the load suppliers' server
inside the ingestor container, and what the parts cost in CPU and memory.

TBO's database is read through ONE persistent connection from the host (psycopg, 127.0.0.1:TBO_DB_PORT), never through a new
`docker compose exec psql` per question: a spawn per sample would cost more CPU than the thing being measured. Without psycopg it
falls back to one psql kept open in the container. CPU and memory come from the containers' cgroup files and /proc: reading a file,
no process started.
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
SUITE = HERE.parent                                  # tests/batch_api
TESTS = SUITE.parent
ROOT = TESTS.parent
RESULTS = TESTS / "results" / "batch_api"
LOGFILE = TESTS / "results" / "batch_api.log"
sys.path.insert(0, str(TESTS))
from evaluate import CHECKS, setting, url   # noqa: E402

API = url("INGESTOR_PORT", 8820)
TOURS = url("TOURS_PORT", 8850)
SUPPLIERS = {c: int(setting(f"SUPPLIER{i}_PORT", 8200 + i)) for i, c in enumerate("ABC", 1)}
PARTITIONS = 16
TOPICS = ("supplier.db", "supplier.batch", "supplier.stream")
PORT = 9200
SERVER = f"http://localhost:{PORT}"                  # the load suppliers, as the ingestor sees them
IN = "/tmp/batch_api"                                # their files, inside the ingestor container
DEFAULT_WORKERS = int(setting("WORKERS", 4))
DEADLINE = {"at": None}                              # set by run_all: nothing waits past it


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
    if DEADLINE["at"]:
        end = min(end, max(DEADLINE["at"], time.time() + 30))
    last = None
    while time.time() < end:
        try:
            if x := f():
                return x
        except (OSError, RuntimeError, subprocess.SubprocessError) as e:
            last = e
        time.sleep(every)
    raise TimeoutError(f"timed out waiting for {what}" + (f" ({last})" if last else ""))


# ------------------------------------------------------------------ TBO's database: one connection per thread, kept open
class Db:
    def __init__(self):
        self.c, self.kind = None, None

    def open(self):
        self.close()
        try:
            import psycopg
            self.c = psycopg.connect(host="127.0.0.1", port=int(setting("TBO_DB_PORT", 5434)), user="tbo", password=setting("TBO_DB_PASSWORD", "tbo-local"),
                                     dbname="tbo", autocommit=True, options="-c search_path=tbo", connect_timeout=5)
            self.kind = "psycopg"
        except ImportError:
            self.c, self.kind = Psql(), "psql"
            self.c.open()

    def close(self):
        try:
            if self.c is not None:
                self.c.close()
        except Exception:
            pass
        self.c = None

    def query(self, q, args=None):
        """Rows as tuples of strings or values. Reconnects once (the database is made again by a reset)."""
        for attempt in (0, 1):
            try:
                if self.c is None:
                    self.open()
                if self.kind == "psycopg":
                    cur = self.c.execute(q, args)
                    return cur.fetchall() if cur.description else []
                return self.c.query(q if args is None else q % tuple(_lit(a) for a in args))
            except Exception:
                self.close()
                if attempt:
                    raise
                time.sleep(1)


def _lit(a):
    return "NULL" if a is None else str(a) if isinstance(a, (int, float)) else "'" + str(a).replace("'", "''") + "'"


class Psql:
    """Fallback: one psql in the tbo-db container, kept open."""

    def open(self):
        self.p = subprocess.Popen(["docker", "compose", "exec", "-T", "tbo-db", "psql", "-U", "tbo", "-d", "tbo", "-X", "-q", "-At", "-F", "\t"],
                                  cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.lines = queue.Queue()
        threading.Thread(target=lambda p, q: [q.put(x) for x in p.stdout] + [q.put(None)], args=(self.p, self.lines), daemon=True).start()
        self.query("SET search_path=tbo")

    def close(self):
        if self.p.poll() is None:
            self.p.stdin.close()
            self.p.wait(5)

    def query(self, q):
        self.p.stdin.write(q.strip().rstrip(";") + ";\n\\echo __END__\n")
        self.p.stdin.flush()
        out = []
        while (x := self.lines.get(timeout=120)) is not None and x.rstrip("\n") != "__END__":
            out.append(x.rstrip("\n"))
        if x is None or any("ERROR:" in y[:40] for y in out):
            raise RuntimeError(" ".join(out)[-300:])
        return [tuple(y.split("\t")) for y in out if y]


DB = Db()


def sql_script(script, db="tbo"):
    """For the few statements outside measurements (DDL, resets)."""
    return compose("exec", "-T", "tbo-db", "psql", "-U", "tbo", "-d", db, "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1",
                   input=("SET search_path=tbo;\n" if db == "tbo" else "") + script, timeout=600)


# ------------------------------------------------------------------ Kafka and the workers
def kafka(*a, check=True):
    return compose("exec", "-T", "kafka", *a, check=check)


def group():
    """sync-workers: rows (topic, partition, committed, end, lag, consumer)."""
    out = kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", "sync-workers", check=False)
    rows = []
    for x in out.splitlines():
        r = x.split()
        if x.startswith("sync-workers") and len(r) > 6:
            rows.append(dict(topic=r[1], partition=int(r[2]), committed=r[3], end=r[4], lag=r[5], consumer=r[6]))
    return rows


def container_ids(service):
    return compose("ps", "-q", service).split()


def scale(n):
    """n workers, all 16 partitions of the three topics held, no one else in the group."""
    compose("up", "-d", "--no-deps", "--no-recreate", "--scale", f"worker={n}", "worker")

    def ready():
        rows = group()
        held = {r["consumer"] for r in rows if r["consumer"] != "-"}
        return len(rows) == len(TOPICS) * PARTITIONS and all(r["consumer"] != "-" for r in rows) and len(held) == n and len(container_ids("worker")) == n
    wait(ready, 240, 1.0, f"{n} workers to hold all partitions")


def stop_workers():
    compose("stop", "worker")
    wait(lambda: all(r["consumer"] == "-" for r in group()), 60, 1.0, "the workers to leave the group")


# ------------------------------------------------------------------ resets: like tests/failures.py, the suppliers' databases and the models volume are kept
def check_ready(force=False):
    wait(lambda: http(API + "/status", timeout=5), 120, 1, "the ingestor (is the system up? docker compose up -d)")
    decided = DB.query("SELECT count(*) FROM review_queue WHERE decision IS NOT NULL")[0][0]
    if int(decided) and not force:
        raise SystemExit(f"{decided} reviews have been decided in TBO's database; the reset would lose them. Run again with --force to go on anyway.")


def full_reset(workers):
    """TBO's database, Kafka and the stage storage empty (as failures.py does); ingestor and n workers started. A, B, C registered, not merged."""
    log("reset: new TBO database, Kafka and stage (suppliers' databases and the models volume kept)")
    DB.close()
    compose("rm", "-sf", "tbo-db", "kafka", "ingestor", "worker", "enricher")
    project = json.loads(compose("config", "--format", "json"))["name"]
    for v in ("tbo-db", "kafka", "stage"):
        sh("docker", "volume", "rm", f"{project}_{v}", check=False)
    compose("up", "-d", "--wait", "tbo-db", "kafka", timeout=300)
    compose("up", "-d", "--no-recreate", "ingestor", timeout=300)
    wait(lambda: http(API + "/status", timeout=5), 240, 1, "the ingestor")
    scale(workers)


def simulators(state):
    for p in SUPPLIERS.values():
        http(f"http://127.0.0.1:{p}/simulator?state={state}", post=True)


def restore():
    """Leaves the system as fresh.sh does, without rebuilding: TBO fresh with A, B, C and the tours merged, default workers, enricher on."""
    log("restore: fresh database, A, B and C merged, default workers, enricher on")
    full_reset(DEFAULT_WORKERS)
    compose("up", "-d", "--no-recreate", "enricher")
    for c in "ABC":
        merge(c, timeout=1800)
    try:
        compose("restart", "search", "console", "tours", "trainer", check=False)
        wait(lambda: http(TOURS + "/status", timeout=5), 120, 1, "tours")
        for c in "XYZ":
            http(f"{TOURS}/merge/{c}", post=True)
    except Exception as e:
        log("  tours not merged again:", e)
    simulators("resume")
    DB.close()


# ------------------------------------------------------------------ the load suppliers' server in the ingestor container
def inside(*cmd, check=True, input=None, timeout=600):
    return compose("exec", "-T", "ingestor", *cmd, check=check, input=input, timeout=timeout)


def control(path, body=None, timeout=300):
    """A request to the load suppliers' server, from inside the ingestor container (its port is not published)."""
    data = "None" if body is None else repr(json.dumps(body).encode())
    code = (f"import urllib.request;r=urllib.request.Request('{SERVER}{path}',data={data},headers={{'Content-Type':'application/json'}});"
            f"print(urllib.request.urlopen(r,timeout={timeout}).read().decode())")
    return json.loads(inside("python", "-c", code, timeout=timeout + 30))


def start_server(spec):
    inside("mkdir", "-p", IN)
    for f in ("gen.py", "server.py"):
        compose("cp", str(HERE / f), f"ingestor:{IN}/{f}")
    compose("exec", "-d", "ingestor", "python", f"{IN}/server.py", str(PORT), json.dumps(spec))
    code = f"import urllib.request;print(urllib.request.urlopen('{SERVER}/health',timeout=3).read().decode())"
    wait(lambda: inside("python", "-c", code, check=False).strip() == "ok", 120, 0.5, "the load suppliers' server")


def register():
    """LA: whole database + batch feed, read from its first change; LB: whole database only."""
    la = json.dumps([{"kind": "db", "url": f"{SERVER}/la/db"}, {"kind": "batch", "url": f"{SERVER}/la/batch"}])
    lb = json.dumps([{"kind": "db", "url": f"{SERVER}/lb/db"}])
    sql_script("INSERT INTO feed_position (supplier, kind, position) VALUES ('LA', 'batch', 0) ON CONFLICT (supplier, kind) DO UPDATE SET position = 0;\n"
               f"INSERT INTO supplier (code, name, base_url, feeds) VALUES ('LA', 'load supplier LA (batch tests)', '{SERVER}/la', '{la}'), "
               f"('LB', 'load supplier LB (batch tests)', '{SERVER}/lb', '{lb}') ON CONFLICT (code) DO UPDATE SET feeds = EXCLUDED.feeds, enabled = true;")


def merge(code, timeout=900):
    j = wait(lambda: http(f"{API}/merge/{code}", post=True).get("job"), 60, 0.5, f"merge {code} to start")
    t0 = time.time()

    def finished():
        x = next((x for x in http(API + "/status")["jobs"] if x["id"] == j), None)
        if x and x["state"] in ("failed", "cancelled", "confirm_removals"):
            raise SystemExit(f"merge {code}: {x['state']} {x.get('error')}")
        return x and x["state"] == "done"
    wait(finished, timeout, 0.5, f"merge {code}")
    return round(time.time() - t0, 2)


def offsets():
    """{partition: next offset of supplier.batch} as saved by the workers."""
    return {int(p): int(o) for p, o in DB.query("SELECT partition, offsets[2] FROM partition_state")}


def feed_position():
    r = DB.query("SELECT position, extract(epoch FROM updated_at) FROM feed_position WHERE supplier='LA' AND kind='batch'")
    return (int(r[0][0]), float(r[0][1])) if r else (0, 0.0)


def settled(head, timeout=600):
    """The ingestor has read LA up to head and no worker has anything left in supplier.batch."""
    def quiet():
        if feed_position()[0] < head:
            return False
        rows = [r for r in group() if r["topic"] == "supplier.batch"]
        return rows and all(r["lag"] in ("0", "-") and r["consumer"] != "-" for r in rows)
    wait(quiet, timeout, 1.0, "the batch feed and the workers to catch up")


# ------------------------------------------------------------------ CPU and memory, read from files
CLK = os.sysconf("SC_CLK_TCK")


def cgroup(cid):
    for d in glob(f"/sys/fs/cgroup/system.slice/docker-{cid}*.scope") + glob(f"/sys/fs/cgroup/docker/{cid}*"):
        return Path(d)
    try:
        pid = sh("docker", "inspect", "-f", "{{.State.Pid}}", cid).strip()
        rel = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::", 1)[1]
        return Path("/sys/fs/cgroup" + rel)
    except Exception:
        return None


def cg_cpu(d):
    try:
        return int(next(x.split()[1] for x in (d / "cpu.stat").read_text().splitlines() if x.startswith("usage_usec"))) / 1e6
    except (TypeError, OSError, StopIteration):
        return None


def cg_mem(d):
    try:
        return int((d / "memory.current").read_text())
    except (TypeError, OSError, ValueError):
        return None


def host_pid(service, needle):
    """The host pid of a process inside a service's container (its main process, or e.g. the load suppliers' server)."""
    for cid in container_ids(service):
        for ln in sh("docker", "top", cid, "-eo", "pid,args", check=False).splitlines()[1:]:
            pid, _, args = ln.strip().partition(" ")
            if needle in args:
                return int(pid)
    return None


def proc_cpu(pid):
    try:
        f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(f[11]) + int(f[12])) / CLK
    except (TypeError, OSError, IndexError, ValueError):
        return None


def machine():
    info = dict(threads=os.cpu_count())
    try:
        info["cpu"] = next(x.split(":", 1)[1].strip() for x in open("/proc/cpuinfo") if x.startswith("model name"))
        info["ram_gb"] = round(int(next(x.split()[1] for x in open("/proc/meminfo") if x.startswith("MemTotal"))) / 2 ** 20, 1)
        info["kernel"] = os.uname().release
        info["docker"] = sh("docker", "version", "--format", "{{.Server.Version}}", check=False).strip()
    except Exception:
        pass
    info["python"] = sys.version.split()[0]
    info["db_client"] = DB.kind
    return info


def intact():
    """evaluate.py's damage checks that fail now (unreadable messages included)."""
    return [n for n, q in CHECKS.items() if int(DB.query(f"SELECT count(*) FROM ({q}) x")[0][0])]
