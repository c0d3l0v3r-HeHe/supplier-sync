"""
The stream tests' load suppliers. Runs inside the ingestor container (python /tmp/stream/server.py), on port 9300, only during the tests.
Every change is made on the host beforehand; this only hands them out, at the time the host planned for each.

  GET  /<code>/db                   the supplier's starting hotels (a dump file the host copied to /tmp/stream/dump_<code>.ndjson)
  GET  /<code>/batch?since=N&limit=M  the released changes after N, in the same shape as the mock suppliers' /batch
  GET  /<code>/stream?since=N       Server-Sent Events, id = the change's number; Last-Event-ID wins over since; ": ping" every 10 s
  POST /ctl/load   {"code", "file"} append the changes in that file ([seq, seconds after start, kind, event] per line) to the log
  POST /ctl/start  {"code" or "codes", "t0", "drops": [unix times], "half": bool}   release the loaded changes at t0 + their seconds; drop every
                   open stream connection once at each of the drop times (half: in the middle of an event, else between events)
  POST /ctl/trim   {"code", "upto"} forget the changes up to that number (they are in TBO)
  POST /ctl/selftest {"n"}          n changes released at once under a new code, for `python server.py read <url> <n>` (a separate
                                    process) to measure how fast this server hands them out with nothing else in the way
  GET  /ctl/state                   per supplier: released, loaded, connections (opened, since, closed, how far it was sent) and this
                                    process's CPU time
  GET  /health
"""
import bisect
import json
import os
import socket
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE = Path(os.environ.get("STREAM_TEST_DIR", "/tmp/stream"))
PORT = int(os.environ.get("STREAM_TEST_PORT", 9300))
INF = float("inf")


class Log:
    def __init__(self, code):
        self.code, self.lock = code, threading.Lock()
        self.base = 0                     # changes up to this number are released and forgotten
        self.at, self.kind, self.data = [], [], []       # per change after base: release time (unix; inf until started), kind, JSON bytes
        self.pending = []                 # [(first index, relative times)] loaded but not started
        self.drops, self.half = [], False
        self.conns = []

    def load(self, rows):
        with self.lock:
            if not self.at and not self.data and rows:
                self.base = rows[0][0] - 1
            first = len(self.at)
            for seq, rel, kind, e in rows:
                if seq != self.base + len(self.at) + 1:
                    raise ValueError(f"{self.code}: change {seq} does not follow {self.base + len(self.at)}")
                self.at.append(INF)
                self.kind.append(kind.encode())
                self.data.append(json.dumps(e, separators=(",", ":"), ensure_ascii=False).encode())
            self.pending.append((first, [r[1] for r in rows]))

    def start(self, t0, drops, half):
        with self.lock:
            for first, rel in self.pending:
                for i, r in enumerate(rel):
                    self.at[first + i] = t0 + r
            self.pending = []
            self.drops, self.half = sorted(drops), half

    def trim(self, upto):
        with self.lock:
            n = max(0, min(upto - self.base, self.released(time.time()) - self.base))
            del self.at[:n], self.kind[:n], self.data[:n]
            self.base += n

    def released(self, now):
        """The number of the last change released by now."""
        return self.base + bisect.bisect_right(self.at, now)

    def next_release(self, head):
        i = head - self.base
        return self.at[i] if 0 <= i < len(self.at) else INF

    def sse(self, a, b):
        """Changes a..b (numbers) as Server-Sent Events."""
        out = []
        for s in range(a, b + 1):
            i = s - self.base - 1
            if i < 0:
                continue                      # forgotten: already in TBO (only a reader far behind asks for those)
            out.append(b"id: %d\nevent: %s\ndata: %s\n\n" % (s, self.kind[i], self.data[i]))
        return b"".join(out)

    def batch(self, since, limit):
        now = time.time()
        head = self.released(now)
        start = max(since, self.base)                  # changes up to base are forgotten (in TBO already)
        a, b = start + 1, min(head, start + limit)
        items = [b'{"seq":%d,' % s + self.data[s - self.base - 1][1:] for s in range(a, b + 1)]
        return (b'{"since":%d,"next":%d,"count":%d,"has_more":%s,"position":%d,"events":[' % (since, max(since, b), len(items),
                b"true" if b < head else b"false", head) + b",".join(items) + b"]}")


LOGS = {}
GLOBAL = threading.Lock()


def log_of(code):
    with GLOBAL:
        if code not in LOGS:
            LOGS[code] = Log(code)
        return LOGS[code]


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def out(self, body, code=200, ctype="application/json"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def args(self):
        path, _, query = self.path.partition("?")
        return path, dict(x.split("=", 1) for x in query.split("&") if "=" in x)

    def do_POST(self):
        path, _ = self.args()
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        if path == "/ctl/load":
            rows = [json.loads(x) for x in Path(body["file"]).read_text().splitlines() if x]
            log_of(body["code"]).load(rows)
            return self.out(json.dumps(dict(loaded=len(rows))).encode())
        if path == "/ctl/start":                   # one code, or several at the same t0
            for code in body.get("codes") or [body["code"]]:
                log_of(code).start(body["t0"], body.get("drops") or [], body.get("half", False))
            return self.out(b"{}")
        if path == "/ctl/trim":
            log_of(body["code"]).trim(body["upto"])
            return self.out(b"{}")
        if path == "/ctl/selftest":
            return self.out(json.dumps(selftest(int(body.get("n", 100000)))).encode())
        self.out(b'{"error":"not found"}', 404)

    def do_GET(self):
        path, q = self.args()
        if path == "/health":
            return self.out(b"ok", ctype="text/plain")
        if path == "/ctl/state":
            now = time.time()
            st = {c: dict(released=L.released(now), loaded=L.base + len(L.at), base=L.base, connections=L.conns[-50:]) for c, L in list(LOGS.items())}
            return self.out(json.dumps(dict(suppliers=st, cpu_s=round(time.process_time(), 3), at=now)).encode())
        parts = path.strip("/").split("/")
        if len(parts) != 2:
            return self.out(b'{"error":"not found"}', 404)
        code, what = parts
        if what == "db":
            f = BASE / f"dump_{code}.ndjson"
            if not f.is_file():
                return self.out(b'{"error":"no dump"}', 404)
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.send_header("Content-Length", str(f.stat().st_size))
            self.end_headers()
            with f.open("rb") as fh:
                while chunk := fh.read(1 << 20):
                    self.wfile.write(chunk)
            return
        L = log_of(code)
        if what == "batch":
            return self.out(L.batch(int(q.get("since", 0)), max(1, min(int(q.get("limit", 1000)), 5000))))
        if what == "stream":
            return self.stream(L, q)
        self.out(b'{"error":"not found"}', 404)

    def stream(self, L, q):
        last = self.headers.get("Last-Event-ID")
        now = time.time()
        since = int(last) if last and last.strip().isdigit() else int(q.get("since", L.released(now)))
        c = dict(opened=round(now, 4), since=since, last_event_id=last, sent=since, closed=None, reason=None, sent_at=[])
        L.conns.append(c)
        self.close_connection = True
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        try:
            self.wfile.write(f": {L.code} stream from position {since}\n\n".encode())
            self.wfile.flush()
            ping, mark = now + 10, 0.0
            while True:
                now = time.time()
                drop = next((d for d in L.drops if c["opened"] < d <= now), None)
                if drop is not None:
                    L.drops.remove(drop)
                    if L.half:                               # cut in the middle of the next event
                        nxt = L.sse(c["sent"] + 1, c["sent"] + 1)
                        if nxt:
                            self.wfile.write(nxt[:len(nxt) // 2])
                            self.wfile.flush()
                    c["reason"] = "dropped by the test" + (" (half an event sent)" if L.half else "")
                    self.connection.shutdown(socket.SHUT_RDWR)
                    break
                head = L.released(now)
                if head > c["sent"]:
                    b = min(head, c["sent"] + 2000)
                    self.wfile.write(L.sse(c["sent"] + 1, b))
                    self.wfile.flush()
                    c["sent"] = b
                    if now - mark >= 0.1:
                        c["sent_at"].append((round(now, 3), b))
                        mark = now
                    ping = now + 10
                    continue
                if now >= ping:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    ping = now + 10
                wake = min([L.next_release(head), ping] + [d for d in L.drops if d > c["opened"]])
                time.sleep(min(0.05, max(0.0005, wake - time.time())))
        except (BrokenPipeError, ConnectionResetError, OSError) as e:
            c["reason"] = c["reason"] or f"closed by the reader ({type(e).__name__})"
        finally:
            c["closed"] = round(time.time(), 4)
            c["sent_at"].append((c["closed"], c["sent"]))


def selftest(n):
    """n changes, all released already, under a new code; a separate reader process (read below) then takes them as fast as it can."""
    code = f"_self{int(time.time() * 1000)}"
    L = log_of(code)
    e = dict(kind="rate", offer_id="X-O00000011", room_listing_id="X-000000-R1", supplier="X", version=1,
             offer=dict(board="RO", price=4500.0, currency="INR", price_basis="total stay", taxes="included", cancellation="Non-refundable",
                        payment="prepaid", availability="ALLOT 3"))
    L.load([[i + 1, 0.0, "rate", dict(e, version=i + 1)] for i in range(n)])
    L.start(time.time(), [], False)
    return dict(code=code, n=n)


def read(url, n):
    """The reader of the self-test: its own process, so that it does not share this server's interpreter."""
    t, got = time.time(), 0
    with urllib.request.urlopen(url, timeout=120) as r:
        for line in r:
            if line.startswith(b"id: "):
                got += 1
                if got >= n:
                    break
    s = time.time() - t
    return dict(changes=got, seconds=round(s, 3), per_s=round(got / s, 1))


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64


if __name__ == "__main__":
    if sys.argv[1:2] == ["read"]:
        print(json.dumps(read(sys.argv[2], int(sys.argv[3]))))
        raise SystemExit
    BASE.mkdir(parents=True, exist_ok=True)
    print(f"stream test suppliers on {PORT}", file=sys.stderr, flush=True)
    Server(("0.0.0.0", PORT), H).serve_forever()
