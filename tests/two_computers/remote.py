"""
The other computer's workers, as the two-computer test sees them: asked for through the console (the node agent applies it at its
next call, within a few seconds), and counted in Kafka's consumer group (a member whose address is not one of this computer's worker
containers is on the other computer).
"""
import json
import subprocess
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONSOLE = "http://127.0.0.1:8830"
WANT = {"remote": 0}                     # how many workers the other computer should run now
REJOIN = []                              # every wait for the group: seconds, and whether the other computer's workers were all there


def sh(*a, check=True, timeout=120):
    r = subprocess.run(a, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(a[:5])}... failed: {(r.stderr or r.stdout).strip()[-400:]}")
    return r.stdout


def api(path, body=None, method="GET", timeout=30):
    req = urllib.request.Request(CONSOLE + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def computer():
    """The paired computer that calls in (there is one in this test)."""
    cs = [c for c in api("/api/computers")["computers"] if c.get("token") or c.get("mode") == "outbound"]
    if not cs:
        raise SystemExit("no other computer is paired in the console (Settings > Computers)")
    return cs[0]


def running(c):
    return sum(1 for w in (c.get("status") or {}).get("workers", []) if w.get("state") == "running")


def info():
    c = computer()
    st = c.get("status") or {}
    return dict(name=c.get("name"), info=c.get("info"), limits=st.get("limits"), workers_running=running(c))


def set_remote(n, log=print, timeout=120):
    """Ask the other computer for n workers and wait until it runs them (its owner's limit may allow fewer: then that many)."""
    c = computer()
    r = api(f"/api/computers/{c['id']}/workers", {"count": n}, "PUT")
    allowed = int(r.get("allowed", n))
    WANT["remote"] = allowed
    t0 = time.time()
    while time.time() - t0 < timeout:
        if running(computer()) == allowed:
            break
        time.sleep(1)
    got = running(computer())
    log(f"   other computer: asked {n}, allowed {allowed}, running {got} after {time.time() - t0:.0f} s")
    WANT["remote"] = got
    return dict(asked=n, allowed=allowed, running=got, seconds=round(time.time() - t0, 1))


def reassert(n):
    """A reset that copies TBO's database from a template also brings back the computer row as it was when the template was made
    (with its old worker count): ask again for n."""
    c = computer()
    if int(c.get("workers") or 0) != n:
        api(f"/api/computers/{c['id']}/workers", {"count": n}, "PUT")


def kafka(*a):
    return sh("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", *a, check=False)


def local_ips():
    ids = sh("docker", "compose", "ps", "-q", "worker").split()
    if not ids:
        return set()
    out = sh("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", *ids)
    return set(out.split())


def members():
    """[(consumer, host, partitions held)] of sync-workers."""
    rows = []
    for x in kafka("--describe", "--group", "sync-workers", "--members").splitlines():
        r = x.split()
        if x.startswith("sync-workers") and len(r) >= 5:
            rows.append((r[1], r[2].lstrip("/"), int(r[4])))
    return rows


def all_held():
    rows = [x.split() for x in kafka("--describe", "--group", "sync-workers").splitlines() if x.startswith("sync-workers")]
    return len(rows) == 48 and all(len(r) > 6 and r[6] != "-" for r in rows)


def split():
    """Members on this computer and on the other one, with the partitions (of the three topics) they hold."""
    mine = local_ips()
    out = dict(local=0, remote=0, local_parts=0, remote_parts=0, remote_hosts=set())
    for _, host, n in members():
        k = "local" if host in mine else "remote"
        out[k] += 1
        out[k + "_parts"] += n
        if k == "remote":
            out["remote_hosts"].add(host)
    out["remote_hosts"] = sorted(out["remote_hosts"])
    return out


def wait_group(n_local, n_remote=None, log=print, timeout=300, remote_grace=120):
    """All 48 topic partitions held by n_local workers here and n_remote there. If the other computer's workers have not rejoined
    after remote_grace seconds (they reconnect by themselves after Kafka or the database were made again), go on with who is there
    and record it."""
    n_remote = WANT["remote"] if n_remote is None else n_remote
    reassert(n_remote)
    t0 = time.time()
    s = {}
    while time.time() - t0 < timeout:
        s = split()
        if all_held() and s["local"] == n_local and s["remote"] == n_remote:
            REJOIN.append(dict(local=n_local, remote=n_remote, seconds=round(time.time() - t0, 1), complete=True))
            return s
        if time.time() - t0 > remote_grace and all_held() and s["local"] == n_local and s["remote"] < n_remote:
            log(f"   the other computer's workers did not all rejoin within {remote_grace} s: {s['remote']} of {n_remote}; going on")
            REJOIN.append(dict(local=n_local, remote=n_remote, got_remote=s["remote"], seconds=round(time.time() - t0, 1), complete=False))
            return s
        time.sleep(1)
    raise TimeoutError(f"group not ready: wanted {n_local} here + {n_remote} there, have {s}")
