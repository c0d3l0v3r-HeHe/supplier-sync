"""
One supplier service: its own database, a change simulator, and three ways to hand data out.

  GET  /db                       full dump (NDJSON): a header line with the change-log position it was taken at,
                                 then every live hotel (with rooms, photos, amenities), then every live offer
  GET  /batch?since=N&limit=M    changes after position N (JSON), oldest first, with the next position to ask from
  GET  /stream?since=N           live changes (Server-Sent Events); each event's id is its position, so a client that
                                 reconnects with Last-Event-ID (or ?since=) misses nothing
  GET  /                         who this supplier is, counts, current position, simulator settings
  GET  /health                   liveness
  GET  /images/<file>            photo files referenced by hotels
  POST /rates {"listings": [...]} or {"offers": [...]}   live prices, asked for while a traveller waits: takes LIVE_MS (median), and some
                                 calls fail or take far too long, as real suppliers' do
  POST /book {"key", "offer_id", "version"}   book; the same key again returns the first answer. GET /book?key= asks what became of it
  POST /simulator?state=pause|resume&rate=<events/s>&live_ms=&live_fail=&live_slow=&book_fail=   control the simulator (demo use)

All three modes read one numbered change log, so they agree: take /db (position P), then /batch or /stream from P,
and every change is seen exactly once. Messages use the format the system's consumers already read:
  {"kind": "upsert", "listing_id", "supplier", "version", "hotel": {...}, "rooms": [...], "photos": [...], "amenities": [...]}
  {"kind": "delete", "listing_id", "supplier", "version"}
  {"kind": "rate",   "offer_id", "room_listing_id", "supplier", "version", "offer": {...}}
Python standard library only (no packages to install).
"""
import json
import os
import random
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse


def env(name, default, cast=str):
    v = os.environ.get(name)
    return default if v in (None, "") else cast(v)


CFG = dict(
    code=env("SUPPLIER_CODE", "A"),
    name=env("SUPPLIER_NAME", "Supplier"),
    port=env("PORT", 8000, int),
    data=Path(env("DATA_DIR", "/app/data")),
    db=Path(env("DB_PATH", "/var/lib/supplier/supplier.db")),
    simulator=env("SIMULATOR", "on") == "on",
    rate=env("EVENTS_PER_SEC", 5.0, float),
    price_share=env("PRICE_SHARE", 0.80, float),
    new_share=env("NEW_HOTEL_SHARE", 0.10, float),          # of content events
    delete_share=env("DELETE_SHARE", 0.02, float),          # of content events
    min_live_share=env("MIN_LIVE_SHARE", 0.90, float),
    geo_fix_share=env("GEO_FIX_SHARE", 0.10, float),        # of content events (only where fixes exist)
    seed=env("SEED", 7, int),
    batch_default=env("BATCH_DEFAULT_LIMIT", 1000, int),
    batch_max=env("BATCH_MAX_LIMIT", 5000, int),
    live_ms=env("LIVE_MS", 300.0, float),                   # median answer time of /rates and /book
    live_fail=env("LIVE_FAIL_SHARE", 0.01, float),          # /rates calls answered with an error
    live_slow=env("LIVE_SLOW_SHARE", 0.01, float),          # /rates calls that take 9 to 12 s
    book_fail=env("BOOK_FAIL_SHARE", 0.03, float),          # bookings the supplier turns down
    heartbeat=env("STREAM_HEARTBEAT_S", 15.0, float),
)

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS hotel  (listing_id TEXT PRIMARY KEY, version INT, deleted INT DEFAULT 0, msg TEXT);
CREATE TABLE IF NOT EXISTS offer  (offer_id TEXT PRIMARY KEY, listing_id TEXT, version INT, msg TEXT);
CREATE TABLE IF NOT EXISTS pending(listing_id TEXT PRIMARY KEY, ord INT, item TEXT);     -- new hotels not yet released
CREATE TABLE IF NOT EXISTS geo_fix(listing_id TEXT PRIMARY KEY, lat REAL, lon REAL);
CREATE TABLE IF NOT EXISTS rate_change(ord INTEGER PRIMARY KEY, item TEXT);
CREATE TABLE IF NOT EXISTS changelog(seq INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, kind TEXT, msg TEXT);
CREATE TABLE IF NOT EXISTS meta   (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS booking(key TEXT PRIMARY KEY, offer_id TEXT, answer TEXT);
CREATE INDEX IF NOT EXISTS offer_listing ON offer(listing_id);
"""


def connect():
    c = sqlite3.connect(CFG["db"], timeout=30, isolation_level=None, check_same_thread=False)
    c.execute("PRAGMA busy_timeout=30000")
    return c


def dumps(x):
    return json.dumps(x, separators=(",", ":"), ensure_ascii=False)


def jsonl(path):
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def seed_if_empty():
    """First start: load the seed files into this supplier's database. Later starts keep what is there."""
    CFG["db"].parent.mkdir(parents=True, exist_ok=True)
    c = connect()
    c.executescript(SCHEMA)
    if c.execute("SELECT v FROM meta WHERE k='seeded'").fetchone():
        return c
    s = CFG["data"] / "seed"
    t = time.time()
    c.execute("BEGIN")
    c.executemany("INSERT INTO hotel VALUES (?,?,0,?)", [(m["listing_id"], 1, dumps(m)) for m in jsonl(s / "listings.jsonl")])
    c.executemany("INSERT INTO offer VALUES (?,?,?,?)",
                  [(m["offer_id"], m["room_listing_id"].rsplit("-", 1)[0], 1, dumps(m)) for m in jsonl(s / "offers.jsonl")])
    c.executemany("INSERT INTO pending VALUES (?,?,?)",
                  [(x["listing"]["listing_id"], i, dumps(x)) for i, x in enumerate(jsonl(s / "new_listings.jsonl"))])
    c.executemany("INSERT INTO geo_fix VALUES (?,?,?)", [(x["listing_id"], x["lat"], x["lon"]) for x in jsonl(s / "geo_fixes.jsonl")])
    c.executemany("INSERT INTO rate_change VALUES (?,?)", [(i, dumps(x)) for i, x in enumerate(jsonl(s / "rate_changes.jsonl"))])
    c.execute("INSERT INTO meta VALUES ('seeded', ?), ('rate_pos', '0')", (str(t),))
    c.execute("COMMIT")
    n = c.execute("SELECT count(*) FROM hotel").fetchone()[0]
    print(f"[{CFG['name']}] seeded {n} hotels in {time.time() - t:.1f}s", flush=True)
    return c


# ------------------------------------------------------------------ change simulator
class Simulator(threading.Thread):
    """Writes realistic changes into the database and the change log, at EVENTS_PER_SEC.
    rate (PRICE_SHARE): the supplier's own next price / availability change, replayed in order (looping)
    content: new hotel (a held-back listing appears, then its offers) | delete | location fix | cosmetic edit"""

    def __init__(self, new_event):
        super().__init__(daemon=True)
        self.c = connect()
        self.rnd = random.Random(CFG["seed"])
        self.new_event = new_event
        self.running = CFG["simulator"]
        self.rate = CFG["rate"]
        self.n_rate = self.c.execute("SELECT count(*) FROM rate_change").fetchone()[0]

    def log(self, kind, msg):
        self.c.execute("INSERT INTO changelog (ts, kind, msg) VALUES (?,?,?)", (time.time(), kind, dumps(msg)))

    def run(self):
        while True:
            if not self.running or self.rate <= 0:
                time.sleep(0.2)
                continue
            t = time.time()
            try:
                self.c.execute("BEGIN IMMEDIATE")
                (self.rate_change if self.rnd.random() < CFG["price_share"] else self.content_change)()
                self.c.execute("COMMIT")
            except Exception as e:                                   # never let one bad event stop the supplier
                self.c.execute("ROLLBACK")
                print(f"[{CFG['name']}] simulator error: {e!r}", flush=True)
            self.new_event()
            time.sleep(max(0.0, 1.0 / self.rate - (time.time() - t)))

    def rate_change(self):
        for _ in range(50):                                          # skip changes for offers that are not live
            pos = int(self.c.execute("SELECT v FROM meta WHERE k='rate_pos'").fetchone()[0])
            self.c.execute("UPDATE meta SET v=? WHERE k='rate_pos'", (str((pos + 1) % max(self.n_rate, 1)),))
            ch = json.loads(self.c.execute("SELECT item FROM rate_change WHERE ord=?", (pos,)).fetchone()[0])
            row = self.c.execute("SELECT o.version, o.msg FROM offer o JOIN hotel h ON h.listing_id=o.listing_id "
                                 "WHERE o.offer_id=? AND h.deleted=0", (ch["offer_id"],)).fetchone()
            if row:
                m = json.loads(row[1])
                m["version"] = row[0] + 1
                m["offer"].update({k: ch[k] for k in ("price", "currency", "price_basis", "availability")})
                self.c.execute("UPDATE offer SET version=?, msg=? WHERE offer_id=?", (m["version"], dumps(m), m["offer_id"]))
                self.log("rate", m)
                return

    def content_change(self):
        r = self.rnd.random()
        if r < CFG["new_share"] and self.new_hotel():
            return
        r -= CFG["new_share"]
        if r < CFG["delete_share"] and self.delete():
            return
        r -= CFG["delete_share"]
        if r < CFG["geo_fix_share"] and self.geo_fix():
            return
        self.edit()

    def pick_live(self):
        n = self.c.execute("SELECT count(*) FROM hotel WHERE deleted=0").fetchone()[0]
        row = self.c.execute("SELECT listing_id, version, msg FROM hotel WHERE deleted=0 LIMIT 1 OFFSET ?",
                             (self.rnd.randrange(n),)).fetchone() if n else None
        return (row[0], row[1], json.loads(row[2])) if row else None

    def new_hotel(self):
        row = self.c.execute("SELECT listing_id, item FROM pending ORDER BY ord LIMIT 1").fetchone()
        if not row:
            return False
        item = json.loads(row[1])
        m = item["listing"]
        self.c.execute("DELETE FROM pending WHERE listing_id=?", (row[0],))
        self.c.execute("INSERT INTO hotel VALUES (?,?,0,?)", (m["listing_id"], m["version"], dumps(m)))
        self.log("upsert", m)
        for o in item["offers"]:                                    # a new hotel arrives with its prices
            self.c.execute("INSERT INTO offer VALUES (?,?,?,?)", (o["offer_id"], m["listing_id"], o["version"], dumps(o)))
            self.log("rate", o)
        return True

    def delete(self):
        # Keep at least MIN_LIVE_SHARE of the hotels: held-back hotels run out, deletions would not, and a supplier left
        # running overnight would end up empty.
        live, every = self.c.execute("SELECT count(*) FILTER (WHERE deleted=0), count(*) FROM hotel").fetchone()
        if live <= CFG["min_live_share"] * every:
            return False
        h = self.pick_live()
        if not h:
            return False
        lid, ver, _ = h
        msg = dict(kind="delete", listing_id=lid, supplier=CFG["code"], version=ver + 1)
        self.c.execute("UPDATE hotel SET deleted=1, version=?, msg=? WHERE listing_id=?", (ver + 1, dumps(msg), lid))
        self.c.execute("DELETE FROM offer WHERE listing_id=?", (lid,))       # its rooms and prices go with it
        self.log("delete", msg)
        return True

    def geo_fix(self):
        row = self.c.execute("SELECT g.listing_id, g.lat, g.lon, h.version, h.msg FROM geo_fix g JOIN hotel h "
                             "ON h.listing_id=g.listing_id WHERE h.deleted=0 LIMIT 1").fetchone()
        if not row:
            return False
        m = json.loads(row[4])
        m["hotel"]["lat"], m["hotel"]["lon"], m["version"] = row[1], row[2], row[3] + 1
        self.c.execute("DELETE FROM geo_fix WHERE listing_id=?", (row[0],))
        self.c.execute("UPDATE hotel SET version=?, msg=? WHERE listing_id=?", (m["version"], dumps(m), row[0]))
        self.log("upsert", m)
        return True

    def edit(self):
        """A cosmetic edit in this supplier's own style: the hotel stays the same hotel."""
        h = self.pick_live()
        if not h:
            return
        lid, ver, m = h
        hotel = m["hotel"]
        if self.rnd.random() < 0.5 and hotel.get("phone") and " " in hotel["phone"]:
            hotel["phone"] = hotel["phone"].replace(" ", "")          # phone reformatted
        elif CFG["code"] == "C" and hotel.get("name"):
            n = hotel["name"]
            hotel["name"] = n.title() if n.isupper() else n.upper()  # C switches between upper and title case
        # otherwise the hotel is re-sent unchanged with a new version, as real feeds often do
        m["version"] = ver + 1
        self.c.execute("UPDATE hotel SET version=?, msg=? WHERE listing_id=?", (m["version"], dumps(m), lid))
        self.log("upsert", m)


# ------------------------------------------------------------------ HTTP
class Hub:
    """Wakes /stream connections when the simulator writes."""

    def __init__(self):
        self.cv = threading.Condition()
        self.tick = 0

    def notify(self):
        with self.cv:
            self.tick += 1
            self.cv.notify_all()

    def wait(self, tick, timeout):
        with self.cv:
            self.cv.wait_for(lambda: self.tick != tick, timeout=timeout)
            return self.tick


HUB = Hub()
SIM = None


def position(c):
    return c.execute("SELECT coalesce(max(seq), 0) FROM changelog").fetchone()[0]


class Handler(BaseHTTPRequestHandler):
    server_version = "SupplierService/1.0"

    def log_message(self, fmt, *args):
        if os.environ.get("ACCESS_LOG") == "on":
            super().log_message(fmt, *args)

    def send_json(self, obj, status=200):
        body = dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def query(self):
        u = urlparse(self.path)
        return u.path.rstrip("/") or "/", {k: v[-1] for k, v in parse_qs(u.query).items()}

    def int_arg(self, q, name, default):
        try:
            return int(q.get(name, default))
        except ValueError:
            raise ValueError(f"'{name}' must be an integer")

    def do_GET(self):
        path, q = self.query()
        self.c = connect()                     # one connection per request (each request runs in its own thread)
        try:
            if path == "/":
                return self.info()
            if path == "/health":
                return self.send_json({"ok": True})
            if path == "/db":
                return self.dump()
            if path == "/batch":
                return self.batch(q)
            if path == "/stream":
                return self.stream(q)
            if path == "/book":
                row = self.c.execute("SELECT answer FROM booking WHERE key=?", (q.get("key"),)).fetchone()
                return self.send_json(json.loads(row[0]) if row else {"status": "unknown"})
            if path.startswith("/images/"):
                return self.image(path[len("/images/"):])
            self.send_json({"error": "not found", "endpoints": ["/", "/db", "/batch", "/stream", "/rates", "/book", "/images/<file>"]}, 404)
        except ValueError as e:
            self.send_json({"error": str(e)}, 400)
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            self.c.close()

    def do_POST(self):
        path, q = self.query()
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if path in ("/rates", "/book"):
            self.c = connect()
            try:
                return (self.rates if path == "/rates" else self.book)(json.loads(body))
            except (BrokenPipeError, ConnectionResetError):
                return None
            except (ValueError, KeyError, TypeError) as e:
                return self.send_json({"error": f"bad request: {e!r}"}, 400)
            finally:
                self.c.close()
        if path != "/simulator":
            return self.send_json({"error": "not found"}, 404)
        for k in ("live_ms", "live_fail", "live_slow", "book_fail"):
            if k in q:
                CFG[k] = float(q[k])
        if q.get("state") in ("pause", "resume"):
            SIM.running = q["state"] == "resume"
        if "rate" in q:
            try:
                SIM.rate = max(0.0, float(q["rate"]))
            except ValueError:
                return self.send_json({"error": "'rate' must be a number"}, 400)
        self.send_json({"running": SIM.running, "events_per_sec": SIM.rate, **{k: CFG[k] for k in ("live_ms", "live_fail", "live_slow", "book_fail")}})

    def think(self):
        """The time a supplier's own system takes. False: it answered with an error."""
        slow = random.random() < CFG["live_slow"]
        time.sleep(random.uniform(9, 12) if slow else CFG["live_ms"] / 1000 * random.lognormvariate(0, 0.35))
        if random.random() < CFG["live_fail"]:
            self.send_json({"error": "temporarily unavailable"}, 503)
            return False
        return True

    def rates(self, b):
        if not self.think():
            return
        col, ids = ("offer_id", b["offers"]) if "offers" in b else ("listing_id", b["listings"])
        out = []
        for i in range(0, len(ids), 500):
            part = ids[i:i + 500]
            out += [m for (m,) in self.c.execute(f"SELECT msg FROM offer WHERE {col} IN ({','.join('?' * len(part))})", part)]
        body = ('{"position":%d,"offers":[%s]}' % (position(self.c), ",".join(out))).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def book(self, b):
        time.sleep(CFG["live_ms"] / 1000 * random.lognormvariate(0, 0.35))
        c = self.c
        c.execute("BEGIN IMMEDIATE")
        done = c.execute("SELECT answer FROM booking WHERE key=?", (b["key"],)).fetchone()
        if done:
            c.execute("COMMIT")
            return self.send_json(json.loads(done[0]))
        row = c.execute("SELECT msg FROM offer WHERE offer_id=?", (b["offer_id"],)).fetchone()
        offer = json.loads(row[0]) if row else None
        if not offer or str(offer["offer"]["availability"]).upper() in ("SOLD OUT", "SOLD_OUT", "STOP SALE", "ALLOT 0"):
            a = {"status": "sold_out"}
        elif offer["version"] != b["version"]:
            a = {"status": "changed", "offer": offer}                # not the price the traveller agreed to
        elif random.random() < CFG["book_fail"]:
            a = {"status": "failed"}
        else:
            a = {"status": "confirmed", "ref": f"{CFG['code']}{random.randrange(16 ** 8):08X}"}
        if a["status"] in ("confirmed", "failed"):
            c.execute("INSERT INTO booking VALUES (?,?,?)", (b["key"], b["offer_id"], dumps(a)))
        c.execute("COMMIT")
        self.send_json(a)

    def info(self):
        c = self.c
        self.send_json(dict(
            supplier=CFG["name"], code=CFG["code"], position=position(c),
            hotels=c.execute("SELECT count(*) FROM hotel WHERE deleted=0").fetchone()[0],
            deleted_hotels=c.execute("SELECT count(*) FROM hotel WHERE deleted=1").fetchone()[0],
            offers=c.execute("SELECT count(*) FROM offer").fetchone()[0],
            new_hotels_waiting=c.execute("SELECT count(*) FROM pending").fetchone()[0],
            simulator=dict(running=SIM.running, events_per_sec=SIM.rate, price_share=CFG["price_share"],
                           new_hotel_share=CFG["new_share"], delete_share=CFG["delete_share"], geo_fix_share=CFG["geo_fix_share"]),
            endpoints={"/db": "full dump, NDJSON", "/batch?since=N&limit=M": "changes after N, JSON",
                       "/stream?since=N": "live changes, Server-Sent Events"}))

    def dump(self):
        """One read transaction, so the dump and its position match exactly."""
        c = self.c
        c.execute("BEGIN")
        try:
            pos = position(c)
            n_h = c.execute("SELECT count(*) FROM hotel WHERE deleted=0").fetchone()[0]
            n_o = c.execute("SELECT count(*) FROM offer").fetchone()[0]
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.end_headers()
            head = dict(type="header", supplier=CFG["name"], code=CFG["code"], position=pos, hotels=n_h, offers=n_o,
                        note="continue with /batch?since=position or /stream?since=position")
            self.wfile.write((dumps(head) + "\n").encode())
            buf = []
            for sql in ("SELECT msg FROM hotel WHERE deleted=0 ORDER BY listing_id", "SELECT msg FROM offer ORDER BY offer_id"):
                for (m,) in c.execute(sql):
                    buf.append(m)
                    if len(buf) >= 500:
                        self.wfile.write(("\n".join(buf) + "\n").encode())
                        buf = []
            if buf:
                self.wfile.write(("\n".join(buf) + "\n").encode())
            self.wfile.write((dumps(dict(type="end", position=pos, hotels=n_h, offers=n_o)) + "\n").encode())
        finally:
            c.execute("COMMIT")

    def batch(self, q):
        since = self.int_arg(q, "since", 0)
        limit = min(max(self.int_arg(q, "limit", CFG["batch_default"]), 1), CFG["batch_max"])
        c = self.c
        rows = c.execute("SELECT seq, msg FROM changelog WHERE seq > ? ORDER BY seq LIMIT ?", (since, limit + 1)).fetchall()
        more = len(rows) > limit
        rows = rows[:limit]
        events = [dict(json.loads(m), seq=s) for s, m in rows]
        self.send_json(dict(since=since, next=rows[-1][0] if rows else since, count=len(events), has_more=more,
                            position=position(c), events=events))

    def stream(self, q):
        c = self.c
        last = self.headers.get("Last-Event-ID")
        since = int(last) if last and last.isdigit() else self.int_arg(q, "since", position(c))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(f": {CFG['name']} stream from position {since}\n\n".encode())
        self.wfile.flush()
        tick = HUB.tick
        while True:
            rows = c.execute("SELECT seq, kind, msg FROM changelog WHERE seq > ? ORDER BY seq LIMIT 500", (since,)).fetchall()
            if rows:
                out = "".join(f"id: {s}\nevent: {k}\ndata: {m}\n\n" for s, k, m in rows)
                self.wfile.write(out.encode())
                self.wfile.flush()
                since = rows[-1][0]
                continue
            new = HUB.wait(tick, CFG["heartbeat"])
            if new == tick:
                self.wfile.write(b": ping\n\n")                      # keeps proxies from closing an idle stream
                self.wfile.flush()
            tick = new

    def image(self, name):
        f = (CFG["data"] / "images" / name).resolve()
        if f.parent != (CFG["data"] / "images").resolve() or not f.is_file():
            return self.send_json({"error": "no such image"}, 404)
        body = f.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "image/jpeg")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "max-age=86400")
        self.end_headers()
        self.wfile.write(body)


def main():
    global SIM
    seed_if_empty()
    SIM = Simulator(HUB.notify)
    SIM.start()
    srv = ThreadingHTTPServer(("0.0.0.0", CFG["port"]), Handler)
    srv.daemon_threads = True
    print(f"[{CFG['name']}] ({CFG['code']}) on port {CFG['port']}; simulator {'on' if SIM.running else 'off'} "
          f"at {SIM.rate}/s", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
