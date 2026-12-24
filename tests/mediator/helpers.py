"""Shared by the mediator's tests: addresses from the top folder's .env, HTTP, SQL, Kafka, and timing."""
import json
import os
import statistics
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENV = dict(os.environ)
if (ROOT / ".env").is_file():
    for line in (ROOT / ".env").read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            ENV.setdefault(k.strip(), v.strip())

MED = f"http://127.0.0.1:{ENV.get('MEDIATOR_PORT', 8870)}"
STUB = {c: f"http://127.0.0.1:{ENV.get(f'STUB_{c[-1]}_PORT', d)}" for c, d in (("STUB-P", 8891), ("STUB-Q", 8892), ("STUB-R", 8893))}
HOTEL = {c: f"http://127.0.0.1:{ENV.get(f'SUPPLIER{i}_PORT', 8200 + i)}" for i, c in ((1, "A"), (2, "B"), (3, "C"))}
INGESTOR = f"http://127.0.0.1:{ENV.get('INGESTOR_PORT', 8820)}"
DB = f"postgresql://tbo:{ENV.get('TBO_DB_PASSWORD', 'tbo-local')}@127.0.0.1:{ENV.get('TBO_DB_PORT', 5434)}/tbo"
KAFKA = ENV.get("KAFKA_EXTERNAL", "localhost:29092")


def http(url, body=None, timeout=60):
    """-> (status, JSON answer)."""
    req = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json"},
                                 method="GET" if body is None else "POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def get_raw(path, **q):
    """-> (status, bytes, ms): timed to the last byte, without reading the JSON, so that a test client with many threads measures the server."""
    t = time.monotonic()
    url = MED + path + ("?" + "&".join(f"{k}={v}" for k, v in q.items() if v is not None) if q else "")
    try:
        with urllib.request.urlopen(url, timeout=60) as r:
            body, s = r.read(), r.status
    except urllib.error.HTTPError as e:
        body, s = e.read(), e.code
    return s, body, (time.monotonic() - t) * 1000


def get(path, **q):
    t = time.monotonic()
    s, a = http(MED + path + ("?" + "&".join(f"{k}={v}" for k, v in q.items() if v is not None) if q else ""))
    return s, a, (time.monotonic() - t) * 1000


def sql(query, args=()):
    import psycopg
    with psycopg.connect(DB, connect_timeout=5) as c:
        cur = c.execute(query, args)
        return cur.fetchall() if cur.description else cur.rowcount


def stub(code, path, body=None):
    return http(STUB[code] + path, body)[1]


def stub_calls():
    return {c: stub(c, "/stats")["quote_calls"] for c in STUB}


def status():
    return http(MED + "/status")[1]


def flush_mediator_cache():
    """Only the mediator's keys (prefix med:, Redis database 1); the search service's keys are left alone."""
    import subprocess
    subprocess.run(["docker", "compose", "exec", "-T", "redis", "sh", "-c", "redis-cli -n 1 --scan --pattern 'med:*' | xargs -r redis-cli -n 1 DEL"],
                   cwd=ROOT, check=True, capture_output=True)


def publish(topic, events):
    """Events to Kafka, wrapped as the ingestor wraps them ({"e": event})."""
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": KAFKA})
    for e in events:
        p.produce(topic, key=str(e.get("listing_id", "")).encode(), value=json.dumps({"ts": time.time(), "e": e}).encode())
    p.flush(10)


def wait(cond, timeout=60, every=0.5):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if v := cond():
                return v
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(every)
    return None


def pct(xs, p):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(len(xs) * p))], 1) if xs else None


def median(xs):
    return round(statistics.median(xs), 1) if xs else None


class Results:
    """Pass or fail per check, and the measured numbers, for Results.md."""

    def __init__(self):
        self.checks, self.numbers = [], {}

    def check(self, section, name, ok, detail=""):
        self.checks.append((section, name, bool(ok), str(detail)))
        print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""), flush=True)
        return ok

    def number(self, key, value):
        self.numbers[key] = value
        print(f"    {key}: {value}", flush=True)
