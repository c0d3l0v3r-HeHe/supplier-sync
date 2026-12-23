"""A supplier that misbehaves on request; runs inside the ingestor container during tests/failures.py.
/cut/db      supplier 1's dump, cut off halfway        /few/db    without 10 hotels       /half/db   without half of its hotels
/t/db        an empty dump                             /t/batch   events added with POST /t/add"""
import json
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOG = []


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def out(self, b):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b)

    def do_POST(self):
        for e in json.loads(self.rfile.read(int(self.headers["Content-Length"]))):
            LOG.append(dict(e, supplier="T", seq=len(LOG) + 1))
        self.out(b"{}")

    def do_GET(self):
        path, _, query = self.path.partition("?")
        if path == "/t/db":
            h = dict(position=len(LOG), hotels=0, offers=0)
            return self.out((json.dumps(dict(h, type="header")) + "\n" + json.dumps(dict(h, type="end")) + "\n").encode())
        if path.endswith("/batch"):
            q = dict(x.split("=") for x in query.split("&"))
            ev = LOG[int(q["since"]):][:int(q["limit"])]
            return self.out(json.dumps(dict(events=ev, next=int(q["since"]) + len(ev), has_more=False, position=len(LOG))).encode())
        lines = urllib.request.urlopen("http://supplier1:8000/db").read().splitlines()
        if path == "/cut/db":
            return self.out(b"\n".join(lines[:len(lines) // 2]) + b"\n")
        rows = [json.loads(x) for x in lines]
        hotels = [r["listing_id"] for r in rows if r.get("kind") == "upsert"]
        drop = set(hotels[:10] if path == "/few/db" else hotels[::2])
        rows = [r for r in rows if r.get("listing_id") not in drop and str(r.get("room_listing_id", "")).rsplit("-", 1)[0] not in drop]
        n = dict(hotels=sum(r.get("kind") == "upsert" for r in rows), offers=sum(r.get("kind") == "rate" for r in rows))
        rows[0].update(n)
        self.out(b"\n".join(json.dumps(r).encode() for r in rows) + b"\n")


ThreadingHTTPServer(("0.0.0.0", 9000), H).serve_forever()
