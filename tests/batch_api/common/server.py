"""
The load suppliers LA and LB for the batch API tests. Runs inside the ingestor container (python server.py PORT '{"seed":7,"per_city":250}'),
so the ingestor reaches it at http://localhost:PORT. Standard library only.

  GET  /la/db  /lb/db                 the whole database (LB never changes)
  GET  /la/batch?since=S&limit=L      LA's changes after S that have been made by now, as the real suppliers serve them
  GET  /check/batch?since=S&limit=L   a separate log for the supplier check, never read by the ingestor
  POST /control/segment               {"seed", "n", "mix", "rate"}: make n changes; rate null = all at once (a backlog), else
                                      change k is made at t0 + k / rate. Returns first and last seq and t0.
  POST /control/check                 {"n", "mix"}: fill the check log
  GET  /control/status                head, released, and per segment when the ingestor first and last read from it
  GET  /health

python server.py client URL N         the supplier check: read N changes page by page, decoding each page like the ingestor does
"""
import hashlib
import json
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gen import World, encode   # noqa: E402


class Log:
    def __init__(self):
        self.events, self.segments, self.lock = [], [], threading.Lock()

    def add(self, items, rate):
        data = [encode(s, e) for s, e in items]
        digest = hashlib.sha1(b"\n".join(data)).hexdigest()       # the host makes the same changes and checks this
        with self.lock:
            first = len(self.events) + 1
            self.events.extend(data)
            seg = dict(first=first, last=first + len(data) - 1, n=len(data), rate=rate, t0=time.time(), first_served_at=None, last_served_at=None,
                       served=0, digest=digest)
            self.segments.append(seg)
        return seg

    def released(self, now):
        n = 0
        for s in self.segments:
            if now < s["t0"]:
                break
            k = s["n"] if not s["rate"] else min(s["n"], int((now - s["t0"]) * s["rate"]) + 1)
            n = s["first"] - 1 + k
            if k < s["n"]:
                break
        return n

    def page(self, since, limit):
        now = time.time()
        head = self.released(now)
        lo, hi = since, min(since + limit, head)
        body = b",".join(self.events[lo:hi]) if hi > lo else b""
        if hi > lo:
            for s in self.segments:
                if s["last"] > lo and s["first"] <= hi:
                    s["first_served_at"] = s["first_served_at"] or now
                    s["served"] += min(hi, s["last"]) - max(lo, s["first"] - 1)
                    if hi >= s["last"]:
                        s["last_served_at"] = s["last_served_at"] or now
        nxt = max(since, hi)
        return b'{"events":[' + body + b'],"next":' + str(nxt).encode() + b',"has_more":' + (b"true" if nxt < head else b"false") + b',"position":' + str(head).encode() + b"}"


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def out(self, b, ctype="application/json"):
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        path, _, query = self.path.partition("?")
        q = dict(x.split("=", 1) for x in query.split("&") if "=" in x)
        if path == "/health":
            return self.out(b"ok", "text/plain")
        if path in DUMPS:
            return self.out(DUMPS[path], "application/x-ndjson")
        if path == "/la/batch":
            return self.out(MAIN.page(int(q.get("since", 0)), int(q.get("limit", 1000))))
        if path == "/check/batch":
            return self.out(CHECK.page(int(q.get("since", 0)), int(q.get("limit", 1000))))
        if path == "/control/status":
            now = time.time()
            return self.out(json.dumps(dict(head=len(MAIN.events), released=MAIN.released(now), now=now, segments=MAIN.segments)).encode())
        self.send_error(404)

    def do_POST(self):
        b = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        if self.path == "/control/segment":
            t = time.time()
            with GEN:
                items = WORLD.apply(dict(seed=b["seed"], n=b["n"], mix=b["mix"]))
                seg = MAIN.add(items, b.get("rate"))
            return self.out(json.dumps(dict(seg, gen_s=round(seg["t0"] - t, 3))).encode())
        if self.path == "/control/check":
            w = World(SPEC.get("seed", 7) + 1000, SPEC.get("per_city", 250))
            CHECK.events, CHECK.segments = [], []
            seg = CHECK.add(w.apply(dict(seed=99, n=b["n"], mix=b.get("mix", "normal"))), None)
            return self.out(json.dumps(seg).encode())
        self.send_error(404)


def client(url, n):
    """Like the ingestor's batch feed: one page after the other, each decoded."""
    since, got, t0 = 0, 0, time.time()
    while got < n:
        b = json.loads(urllib.request.urlopen(f"{url}?since={since}&limit=1000", timeout=60).read())
        got += len(b["events"])
        since = b["next"]
        if not b["events"]:
            break
    s = time.time() - t0
    print(json.dumps(dict(events=got, seconds=round(s, 3), per_s=round(got / max(s, 1e-9), 1))))


if __name__ == "__main__":
    if sys.argv[1] == "client":
        client(sys.argv[2], int(sys.argv[3]))
        sys.exit()
    PORT, SPEC = int(sys.argv[1]), json.loads(sys.argv[2])
    WORLD = World(SPEC.get("seed", 7), SPEC.get("per_city", 250), SPEC.get("overlap", 0.7))
    DUMPS = {"/la/db": WORLD.dump("LA"), "/lb/db": WORLD.dump("LB")}
    MAIN, CHECK, GEN = Log(), Log(), threading.Lock()
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()
