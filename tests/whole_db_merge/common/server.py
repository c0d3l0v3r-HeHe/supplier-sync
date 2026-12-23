"""
The test suppliers' server. Runs inside the ingestor container (python /tmp/wdm/server.py), on port 9100, only during the tests.

  GET /f/<path>       a dump file under /tmp/wdm (D, E, F, and the load suppliers' dumps made there by data.py)
  GET /changed/db     supplier A's live dump with 100 hotels changed: version + 1, another phone and star rating
  GET /changed/ids    which 100
  GET /health
"""
import json
import random
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE = Path("/tmp/wdm")
CHANGED = {"ids": []}


def changed_dump(n=100, seed=5):
    lines = urllib.request.urlopen("http://supplier1:8000/db", timeout=60).read().splitlines()
    rows = [json.loads(x) for x in lines]
    ids = sorted(r["listing_id"] for r in rows if r.get("kind") == "upsert")
    pick = set(random.Random(seed).sample(ids, n))
    for r in rows:
        if r.get("kind") == "upsert" and r["listing_id"] in pick:
            h = r["hotel"]
            r["version"] += 1
            digits = "".join(c for c in (h.get("phone") or "") if c.isdigit())
            h["phone"] = (h["phone"][:-4] + str((int(digits[-4:]) + 1234) % 10000).zfill(4)) if len(digits) >= 4 else "+91 22 5550 0100"
            h["stars"] = 3.0 if h.get("stars") is None else float(int(h["stars"]) % 5 + 1)
    CHANGED["ids"] = sorted(pick)
    return b"\n".join(json.dumps(r).encode() for r in rows) + b"\n"


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def out(self, b, code=200):
        self.send_response(code)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/health":
            return self.out(b"ok")
        if path == "/changed/db":
            return self.out(changed_dump())
        if path == "/changed/ids":
            return self.out(json.dumps(CHANGED["ids"]).encode())
        if path.startswith("/f/"):
            f = (BASE / path[3:]).resolve()
            if BASE not in f.parents or not f.is_file():
                return self.out(b"not found", 404)
            self.send_response(200)
            self.send_header("Content-Length", str(f.stat().st_size))
            self.end_headers()
            with f.open("rb") as fh:
                while chunk := fh.read(1 << 20):
                    self.wfile.write(chunk)
            return
        self.out(b"not found", 404)


ThreadingHTTPServer(("0.0.0.0", 9100), H).serve_forever()
