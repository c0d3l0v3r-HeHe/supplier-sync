"""
One sightseeing supplier (P, Q or R): its own database, a change simulator, the same three feeds as the hotel suppliers, and
live quotes and bookings. A copy of ../suppliers/common/supplier_service.py, changed for tours.

  GET  /db                       full dump (NDJSON): a header line with the change-log position it was taken at, then every live
                                 tour, then every rate plan, then an end line
  GET  /batch?since=N&limit=M    changes after position N (JSON), oldest first, with the next position to ask from
  GET  /stream?since=N           live changes (Server-Sent Events); each event's id is its position, so a client that reconnects
                                 with Last-Event-ID (or ?since=) misses nothing
  GET  /                         who this supplier is, counts, current position, simulator settings
  GET  /health                   liveness
  POST /quote  {"listing_ids": [...], "date": "YYYY-MM-DD", "adults": n, "children": n}
               -> {"supplier", "quotes": [{"listing_id", "option_id", "slot", "seats_left", "price", "currency", "price_basis": "total",
                                           "cancellation", "payment": "prepaid" | "pay later", "available", "reason"}]}
  POST /book   {"listing_id", "option_id", "date", "slot", "adults", "children", "ref"} -> {"status": "confirmed" | "declined", "ref"}
               the same ref again gives the first answer and books nothing more. GET /book?ref= asks what became of a ref
  POST /simulator?state=pause|resume&rate=<events/s>&live_ms=   control the simulator (tests and demos)

Messages (the contract is in sightseeing/CONTRACT.md):
  {"kind": "upsert",   "listing_id", "supplier", "version", "tour": {...}, "options": [{"option_id", "name"}]}
  {"kind": "delete",   "listing_id", "supplier", "version"}
  {"kind": "rateplan", "plan_id", "listing_id", "option_id", "supplier", "version", "priority", "from", "to", "plan": {...}}
A rate plan covers the dates from..to. Each option has a base plan for the whole year (priority 0) and up to three changes on top of
it, each for a date range; on a date, the plan with the highest priority that covers it counts. Only bookings are kept per date.
Python standard library only.
"""
import datetime as dt
import json
import os
import random
import re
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
    code=env("SUPPLIER_CODE", "P"),
    name=env("SUPPLIER_NAME", "Sightseeing supplier"),
    port=env("PORT", 8000, int),
    data=Path(env("DATA_DIR", "/app/data")),
    db=Path(env("DB_PATH", "/var/lib/supplier/supplier.db")),
    simulator=env("SIMULATOR", "on") == "on",
    rate=env("EVENTS_PER_SEC", 2.0, float),
    plan_share=env("RATEPLAN_SHARE", 0.80, float),             # of all changes: rate plan changes; the rest change tours
    new_share=env("NEW_TOUR_SHARE", 0.15, float),               # of tour changes: a held-back tour appears
    delete_share=env("DELETE_SHARE", 0.03, float),              # of tour changes: a tour is removed
    min_live_share=env("MIN_LIVE_SHARE", 0.90, float),
    seed=env("SEED", 7, int),
    batch_default=env("BATCH_DEFAULT_LIMIT", 1000, int),
    batch_max=env("BATCH_MAX_LIMIT", 5000, int),
    live_ms=env("LIVE_MS", 150.0, float),                       # median answer time of /quote and /book
    heartbeat=env("STREAM_HEARTBEAT_S", 15.0, float),
)
OVERRIDES = 3                                                    # changes on top of an option's base plan, at most
YEAR = (dt.date(2027, 1, 1), dt.date(2027, 12, 31))
DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS tour    (listing_id TEXT PRIMARY KEY, version INT, deleted INT DEFAULT 0, msg TEXT);
CREATE TABLE IF NOT EXISTS rateplan(plan_id TEXT PRIMARY KEY, listing_id TEXT, option_id TEXT, version INT, msg TEXT);
CREATE TABLE IF NOT EXISTS pending (listing_id TEXT PRIMARY KEY, ord INT, item TEXT);      -- new tours not yet released
CREATE TABLE IF NOT EXISTS changelog(seq INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, kind TEXT, msg TEXT);
CREATE TABLE IF NOT EXISTS meta    (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS booking (ref TEXT PRIMARY KEY, listing_id TEXT, option_id TEXT, day TEXT, slot TEXT, pax INT, answer TEXT);
CREATE INDEX IF NOT EXISTS rateplan_listing ON rateplan(listing_id);
CREATE INDEX IF NOT EXISTS booking_slot ON booking(option_id, day, slot);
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
    s = CFG["data"] / CFG["code"]
    c.execute("BEGIN")
    c.executemany("INSERT INTO tour VALUES (?,?,0,?)", [(m["listing_id"], 1, dumps(m)) for m in jsonl(s / "listings.jsonl")])
    c.executemany("INSERT INTO rateplan VALUES (?,?,?,?,?)", [(m["plan_id"], m["listing_id"], m["option_id"], 1, dumps(m)) for m in jsonl(s / "rateplans.jsonl")])
    c.executemany("INSERT INTO pending VALUES (?,?,?)", [(x["listing"]["listing_id"], i, dumps(x)) for i, x in enumerate(jsonl(s / "new_listings.jsonl"))])
    c.execute("INSERT INTO meta VALUES ('seeded', ?)", (str(time.time()),))
    c.execute("COMMIT")
    print(f"[{CFG['name']}] seeded {c.execute('SELECT count(*) FROM tour').fetchone()[0]} tours", flush=True)
    return c


# ------------------------------------------------------------------ rate plans
def day_of(s):
    if not isinstance(s, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        raise ValueError("date must be YYYY-MM-DD")
    return dt.date.fromisoformat(s)


def plan_for(plans, day):
    """The plan that counts on this day: the highest priority among those whose range covers it."""
    d = day.isoformat()
    on = [p for p in plans if p["from"] <= d <= p["to"]]
    return max(on, key=lambda p: (p["priority"], p["plan_id"])) if on else None


def factor(plan, day):
    d = day.isoformat()
    return max([s["factor"] for s in plan["seasons"] if s["from"] <= d <= s["to"]], default=1.0)


def payment_word(text):
    return "pay later" if "later" in str(text).lower() else "prepaid"


def booked(c, option_id, day, slot):
    return c.execute("SELECT coalesce(sum(pax), 0) FROM booking WHERE option_id=? AND day=? AND slot=? AND answer LIKE '%confirmed%'",
                     (option_id, day.isoformat(), slot)).fetchone()[0]


def quotes_for(c, listing, day, adults, children, only_option=None, only_slot=None):
    """Every option and slot of one tour on one day, with the price for these travellers and whether it can be booked."""
    out = []
    by_option = {}
    for (m,) in c.execute("SELECT msg FROM rateplan WHERE listing_id=?", (listing["listing_id"],)):
        p = json.loads(m)
        by_option.setdefault(p["option_id"], []).append(p)
    for o in listing["options"]:
        if only_option and o["option_id"] != only_option:
            continue
        plans = by_option.get(o["option_id"], [])
        p = plan_for(plans, day)
        shown = p or min(plans, key=lambda x: x["priority"], default=None)      # outside every range: the base plan, not bookable
        if not shown:
            continue
        plan = shown["plan"]
        for slot in plan["slots"]:
            if only_slot and slot != only_slot:
                continue
            left = max(0, plan["seats"] - booked(c, o["option_id"], day, slot))
            reason = None
            if p is None:
                reason = "no rate plan for this date"
            elif DAYS[day.weekday()] not in plan["weekdays"]:
                reason = f"does not run on {DAYS[day.weekday()]}"
            elif day.isoformat() in plan["closed_dates"]:
                reason = "closed on this date"
            elif left < adults + children:
                reason = f"only {left} seats left" if left else "sold out"
            out.append(dict(listing_id=listing["listing_id"], option_id=o["option_id"], slot=slot, seats_left=left,
                            price=round((plan["adult_price"] * adults + plan["child_price"] * children) * factor(plan, day), 2),
                            currency=plan["currency"], price_basis="total", cancellation=plan["cancellation"],
                            payment=payment_word(plan["payment"]), available=reason is None, reason=reason))
    return out


# ------------------------------------------------------------------ change simulator
class Simulator(threading.Thread):
    """Writes changes into the database and the change log, at EVENTS_PER_SEC.
    rate plan (RATEPLAN_SHARE): a price change for some weeks, a new season factor, closed dates, fewer or more seats, or a new
        base price for the whole year. One event covers a date range.
    tour: a held-back tour appears with its rate plans | a tour is removed | a cosmetic edit (R switches the title's case)"""

    def __init__(self, new_event):
        super().__init__(daemon=True)
        self.c = connect()
        self.rnd = random.Random(CFG["seed"])
        self.new_event = new_event
        self.running = CFG["simulator"]
        self.rate = CFG["rate"]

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
                (self.plan_change if self.rnd.random() < CFG["plan_share"] else self.tour_change)()
                self.c.execute("COMMIT")
            except Exception as e:                                   # never let one bad event stop the supplier
                self.c.execute("ROLLBACK")
                print(f"[{CFG['name']}] simulator error: {e!r}", flush=True)
            self.new_event()
            time.sleep(max(0.0, 1.0 / self.rate - (time.time() - t)))

    def position(self):
        return self.c.execute("SELECT coalesce(max(seq), 0) FROM changelog").fetchone()[0]

    def plan_change(self):
        n = self.c.execute("SELECT count(*) FROM rateplan r JOIN tour t USING (listing_id) WHERE t.deleted=0 AND r.plan_id LIKE '%-base'").fetchone()[0]
        if not n:
            return
        base = json.loads(self.c.execute("SELECT r.msg FROM rateplan r JOIN tour t USING (listing_id) WHERE t.deleted=0 AND r.plan_id LIKE '%-base' "
                                         "LIMIT 1 OFFSET ?", (self.rnd.randrange(n),)).fetchone()[0])
        r = self.rnd
        if r.random() < 0.15:                                    # a new price for the whole year
            m = dict(base, version=base["version"] + 1)
            k = round(r.uniform(0.92, 1.10), 3)
            m["plan"] = dict(base["plan"], adult_price=round(base["plan"]["adult_price"] * k, 2), child_price=round(base["plan"]["child_price"] * k, 2))
        else:                                                    # a change for a few days or weeks, on top of the base plan
            start = YEAR[0] + dt.timedelta(days=r.randrange(0, 350))
            end = min(YEAR[1], start + dt.timedelta(days=r.randint(2, 28)))
            plan = dict(base["plan"])
            what = r.random()
            if what < 0.45:
                k = round(r.uniform(0.85, 1.25), 3)
                plan.update(adult_price=round(plan["adult_price"] * k, 2), child_price=round(plan["child_price"] * k, 2))
            elif what < 0.65:
                plan["seasons"] = [{"from": start.isoformat(), "to": end.isoformat(), "factor": round(r.uniform(1.05, 1.4), 2)}]
            elif what < 0.85:
                plan["closed_dates"] = sorted({(start + dt.timedelta(days=i)).isoformat() for i in range(r.randint(1, 3))} | set(plan["closed_dates"]))
            else:
                plan["seats"] = max(1, int(plan["seats"] * r.uniform(0.3, 1.5)))
            slot = r.randint(1, OVERRIDES)
            pid = f"{base['option_id']}-o{slot}"
            old = self.c.execute("SELECT version FROM rateplan WHERE plan_id=?", (pid,)).fetchone()
            m = dict(kind="rateplan", plan_id=pid, listing_id=base["listing_id"], option_id=base["option_id"], supplier=CFG["code"],
                     version=(old[0] + 1) if old else 1, priority=self.position() + 1, plan=plan, **{"from": start.isoformat(), "to": end.isoformat()})
        self.c.execute("INSERT INTO rateplan VALUES (?,?,?,?,?) ON CONFLICT (plan_id) DO UPDATE SET version=excluded.version, msg=excluded.msg",
                       (m["plan_id"], m["listing_id"], m["option_id"], m["version"], dumps(m)))
        self.log("rateplan", m)

    def tour_change(self):
        x = self.rnd.random()
        if x < CFG["new_share"] and self.new_tour():
            return
        if x < CFG["new_share"] + CFG["delete_share"] and self.delete():
            return
        self.edit()

    def pick_live(self):
        n = self.c.execute("SELECT count(*) FROM tour WHERE deleted=0").fetchone()[0]
        row = self.c.execute("SELECT listing_id, version, msg FROM tour WHERE deleted=0 LIMIT 1 OFFSET ?", (self.rnd.randrange(n),)).fetchone() if n else None
        return (row[0], row[1], json.loads(row[2])) if row else None

    def new_tour(self):
        row = self.c.execute("SELECT listing_id, item FROM pending ORDER BY ord LIMIT 1").fetchone()
        if not row:
            return False
        item = json.loads(row[1])
        m = item["listing"]
        self.c.execute("DELETE FROM pending WHERE listing_id=?", (row[0],))
        self.c.execute("INSERT INTO tour VALUES (?,?,0,?)", (m["listing_id"], m["version"], dumps(m)))
        self.log("upsert", m)
        for p in item["rateplans"]:                             # a new tour arrives with its rate plans
            self.c.execute("INSERT INTO rateplan VALUES (?,?,?,?,?)", (p["plan_id"], p["listing_id"], p["option_id"], p["version"], dumps(p)))
            self.log("rateplan", p)
        return True

    def delete(self):
        live, every = self.c.execute("SELECT count(*) FILTER (WHERE deleted=0), count(*) FROM tour").fetchone()
        if live <= CFG["min_live_share"] * every:
            return False
        t = self.pick_live()
        if not t:
            return False
        lid, ver, _ = t
        msg = dict(kind="delete", listing_id=lid, supplier=CFG["code"], version=ver + 1)
        self.c.execute("UPDATE tour SET deleted=1, version=?, msg=? WHERE listing_id=?", (ver + 1, dumps(msg), lid))
        self.c.execute("DELETE FROM rateplan WHERE listing_id=?", (lid,))      # its rate plans go with it
        self.log("delete", msg)
        return True

    def edit(self):
        """A cosmetic edit in this supplier's own style: the tour stays the same tour."""
        t = self.pick_live()
        if not t:
            return
        lid, ver, m = t
        if CFG["code"] == "R":
            s = m["tour"]["title"]
            m["tour"]["title"] = s.title() if s.isupper() else s.upper()
        # otherwise the tour is re-sent unchanged with a new version, as real feeds often do
        m["version"] = ver + 1
        self.c.execute("UPDATE tour SET version=?, msg=? WHERE listing_id=?", (m["version"], dumps(m), lid))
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


def whole(x, name):
    if not isinstance(x, int) or isinstance(x, bool) or x < 0:
        raise ValueError(f"'{name}' must be a whole number, 0 or more")
    return x


class Handler(BaseHTTPRequestHandler):
    server_version = "SightseeingSupplier/1.0"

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
                row = self.c.execute("SELECT answer FROM booking WHERE ref=?", (q.get("ref"),)).fetchone()
                return self.send_json(json.loads(row[0]) if row else {"status": "unknown", "ref": q.get("ref")})
            self.send_json({"error": "not found", "endpoints": ["/", "/db", "/batch", "/stream", "/quote", "/book"]}, 404)
        except ValueError as e:
            self.send_json({"error": str(e)}, 400)
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            self.c.close()

    def do_POST(self):
        path, q = self.query()
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if path in ("/quote", "/book"):
            self.c = connect()
            try:
                b = json.loads(body or b"null")
                if not isinstance(b, dict):
                    raise ValueError("a JSON object is expected")
                time.sleep(CFG["live_ms"] / 1000 * random.lognormvariate(0, 0.35))      # the time a supplier's own system takes
                return (self.quote if path == "/quote" else self.book)(b)
            except (BrokenPipeError, ConnectionResetError):
                return None
            except (ValueError, KeyError, TypeError) as e:
                return self.send_json({"error": f"bad request: {e}"}, 400)
            finally:
                self.c.close()
        if path != "/simulator":
            return self.send_json({"error": "not found"}, 404)
        if "live_ms" in q:
            CFG["live_ms"] = float(q["live_ms"])
        if q.get("state") in ("pause", "resume"):
            SIM.running = q["state"] == "resume"
        if "rate" in q:
            try:
                SIM.rate = max(0.0, float(q["rate"]))
            except ValueError:
                return self.send_json({"error": "'rate' must be a number"}, 400)
        self.send_json({"running": SIM.running, "events_per_sec": SIM.rate, "live_ms": CFG["live_ms"]})

    def listing(self, lid):
        row = self.c.execute("SELECT msg FROM tour WHERE listing_id=? AND deleted=0", (lid,)).fetchone()
        return json.loads(row[0]) if row else None

    def quote(self, b):
        ids = b["listing_ids"]
        if not isinstance(ids, list) or not all(isinstance(i, str) for i in ids):
            raise ValueError("'listing_ids' must be a list of strings")
        day, a, ch = day_of(b["date"]), whole(b["adults"], "adults"), whole(b.get("children", 0), "children")
        if a + ch == 0:
            raise ValueError("at least one traveller")
        out = []
        for lid in dict.fromkeys(ids):                          # unknown or removed listings are simply absent
            if t := self.listing(lid):
                out += quotes_for(self.c, t, day, a, ch)
        self.send_json({"supplier": CFG["code"], "quotes": out})

    def book(self, b):
        ref = b["ref"]
        if not isinstance(ref, str) or not ref:
            raise ValueError("'ref' must be a non-empty string")
        day, a, ch = day_of(b["date"]), whole(b["adults"], "adults"), whole(b.get("children", 0), "children")
        c = self.c
        c.execute("BEGIN IMMEDIATE")                             # one booking at a time: two cannot take the last seat
        try:
            done = c.execute("SELECT answer FROM booking WHERE ref=?", (ref,)).fetchone()
            if done:
                c.execute("COMMIT")
                return self.send_json(json.loads(done[0]))
            t = self.listing(b["listing_id"])
            q = quotes_for(c, t, day, a, ch, b["option_id"], b["slot"]) if t else []
            if a + ch == 0:
                reason = "at least one traveller"
            elif not q:
                reason = "unknown tour, option or time slot"
            else:
                reason = q[0]["reason"]
            ans = {"status": "confirmed" if reason is None else "declined", "ref": ref}
            if reason:
                ans["reason"] = reason
            else:
                ans.update(price=q[0]["price"], currency=q[0]["currency"])
            c.execute("INSERT INTO booking VALUES (?,?,?,?,?,?,?)", (ref, b["listing_id"], b["option_id"], day.isoformat(), b["slot"], a + ch, dumps(ans)))
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise
        self.send_json(ans)

    def info(self):
        c = self.c
        self.send_json(dict(
            supplier=CFG["name"], code=CFG["code"], position=position(c),
            tours=c.execute("SELECT count(*) FROM tour WHERE deleted=0").fetchone()[0],
            deleted_tours=c.execute("SELECT count(*) FROM tour WHERE deleted=1").fetchone()[0],
            rateplans=c.execute("SELECT count(*) FROM rateplan").fetchone()[0],
            new_tours_waiting=c.execute("SELECT count(*) FROM pending").fetchone()[0],
            bookings=c.execute("SELECT count(*) FROM booking").fetchone()[0],
            simulator=dict(running=SIM.running, events_per_sec=SIM.rate, rateplan_share=CFG["plan_share"], new_tour_share=CFG["new_share"],
                           delete_share=CFG["delete_share"]),
            endpoints={"/db": "full dump, NDJSON", "/batch?since=N&limit=M": "changes after N, JSON", "/stream?since=N": "live changes, Server-Sent Events",
                       "/quote": "POST: prices and seats for a date", "/book": "POST: book a slot"}))

    def dump(self):
        """One read transaction, so the dump and its position match exactly."""
        c = self.c
        c.execute("BEGIN")
        try:
            pos = position(c)
            n_t = c.execute("SELECT count(*) FROM tour WHERE deleted=0").fetchone()[0]
            n_p = c.execute("SELECT count(*) FROM rateplan").fetchone()[0]
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.end_headers()
            head = dict(type="header", supplier=CFG["name"], code=CFG["code"], position=pos, tours=n_t, rateplans=n_p,
                        note="continue with /batch?since=position or /stream?since=position")
            self.wfile.write((dumps(head) + "\n").encode())
            buf = []
            for sql in ("SELECT msg FROM tour WHERE deleted=0 ORDER BY listing_id", "SELECT msg FROM rateplan ORDER BY plan_id"):
                for (m,) in c.execute(sql):
                    buf.append(m)
                    if len(buf) >= 500:
                        self.wfile.write(("\n".join(buf) + "\n").encode())
                        buf = []
            if buf:
                self.wfile.write(("\n".join(buf) + "\n").encode())
            self.wfile.write((dumps(dict(type="end", position=pos, tours=n_t, rateplans=n_p)) + "\n").encode())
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
        self.send_json(dict(since=since, next=rows[-1][0] if rows else since, count=len(events), has_more=more, position=position(c), events=events))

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
                self.wfile.write("".join(f"id: {s}\nevent: {k}\ndata: {m}\n\n" for s, k, m in rows).encode())
                self.wfile.flush()
                since = rows[-1][0]
                continue
            new = HUB.wait(tick, CFG["heartbeat"])
            if new == tick:
                self.wfile.write(b": ping\n\n")                      # keeps proxies from closing an idle stream
                self.wfile.flush()
            tick = new


def main():
    global SIM
    seed_if_empty()
    SIM = Simulator(HUB.notify)
    SIM.start()
    srv = ThreadingHTTPServer(("0.0.0.0", CFG["port"]), Handler)
    srv.daemon_threads = True
    print(f"[{CFG['name']}] ({CFG['code']}) on port {CFG['port']}; simulator {'on' if SIM.running else 'off'} at {SIM.rate}/s", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
