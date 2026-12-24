"""
Sightseeing supplier feeds -> Kafka. A copy of ingestor/ingestor.py, changed for tours; the only producer of the tour topics.

  tour.db      rows of a full dump, started by the "Merge" button of the sightseeing console
  tour.batch   changes pulled every BATCH_EVERY seconds
  tour.stream  live changes

Every message is keyed by city, and a city always goes to the same partition number in all three topics, so one sightseeing worker
sees everything about a city. Rate plans and deletes carry no city: it is looked up from the tour they belong to (listing_route). An
event for a tour not seen yet waits in held_event until the tour arrives.

Order of saving: Kafka has the messages first, then routes, held events and the feed position go to PostgreSQL (schema sightseeing)
in one transaction. After a crash in between, the feed is read again from the old position: the workers ignore versions they already
have. Read-ahead works as on the hotel side (meta key feed_read_ahead, 1-8).

At start it creates the schema sightseeing (../db/schema.sql) and the three topics, and registers the suppliers in suppliers.json.

HTTP API (bound to 127.0.0.1 by docker-compose):
  POST /merge/{code}                  read the supplier's whole database and merge it
  POST /jobs/{id}/cancel              stop a merge that is still being read or published; nothing is removed
  POST /jobs/{id}/confirm-removals    a merge that would remove many tours waits for this
  GET  /status                        feeds, jobs with progress, totals, workers
  GET  /reviews                       matches a person has to decide
  POST /reviews                       {"listing_id", "product_id", "decision": "same" | "different"}
"""
import asyncio
import json
import math
import os
import re
import threading
import time
from difflib import SequenceMatcher
from pathlib import Path

import psycopg
from aiohttp import ClientSession, ClientTimeout, web
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg.types.json import Jsonb


DB = os.environ["DATABASE_URL"]
KAFKA = os.environ.get("KAFKA", "kafka:9092")
PARTITIONS = int(os.environ.get("PARTITIONS", 16))
RETENTION_H = int(os.environ.get("RETENTION_HOURS", 168))
BATCH_EVERY = float(os.environ.get("BATCH_EVERY", 5))
REMOVAL_LIMIT = float(os.environ.get("REMOVAL_LIMIT", 0.2))      # more than this share of a supplier's tours missing: ask first
STAGE = Path(os.environ.get("STAGE_DIR", "/data/stage"))
TOPIC = {"db": "tour.db", "batch": "tour.batch", "stream": "tour.stream"}
SCHEMA_SQL = Path(os.environ.get("SCHEMA_SQL", "schema.sql"))
CHUNK = 1000
NEAR_KM = float(os.environ.get("CITY_NEAR_KM", 40))              # how far a tour may be from the centre of the city it goes to
READ_AHEAD = int(os.environ.get("READ_AHEAD", 4))                # default for "Changes read ahead per feed"; Settings override it.
# 4: measured best on the test laptop (batch backlog through the ingestor 40,300/s vs 37,700/s at 1, three runs each; the stream kept up
# at 8,000 and 16,000/s at 1, 2 and 4 alike). 1 = no overlap within a feed.


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def simple(s):
    return re.sub(r"[^a-z0-9]+", " ", str(s or "").lower()).strip()


def km(lat, lon, a, b):
    return math.hypot((lat - a) * 111, (lon - b) * 111 * math.cos(math.radians(a)))


def same_spelling(a, b):
    """Two city names written slightly differently ("bengaluru" / "bengluru"). Numbers must agree ("city 03" is not "city 07"),
    and short names must be equal: too little to judge a misspelling by."""
    if a == b:
        return True
    if re.findall(r"\d+", a) != re.findall(r"\d+", b):
        return False
    la, lb = re.sub(r"[^a-z]", "", a), re.sub(r"[^a-z]", "", b)
    if min(len(la), len(lb)) < 5:
        return la == lb
    return SequenceMatcher(None, la, lb).ratio() >= 0.85


class Restart(Exception):
    """The ingestor dropped what it had sent but not saved: a feed reads again from its saved position."""


class Group:
    """One publish: its messages, then its rows in PostgreSQL. Groups are saved one at a time, in the order they were made."""

    def __init__(self, gen, save, loop):
        self.gen, self.save, self.out, self.err, self.lock = gen, save, 0, None, threading.Lock()
        self.cities, self.routes, self.held, self.released = [], {}, [], []
        self.done = loop.create_future()
        self.done.add_done_callback(lambda f: f.cancelled() or f.exception())     # a dropped group nobody waits for is not an error

    def sending(self, n=1):
        with self.lock:
            self.out += n

    def delivered(self, err, _):
        with self.lock:
            self.out -= 1
            if err and self.err is None:
                self.err = err

    def finish(self, err=None):
        if not self.done.done():
            self.done.set_exception(err) if err else self.done.set_result(None)


class Router:
    """Finds the city of every event and sends it. One lock: Kafka order and the saved state always agree."""

    def __init__(self):
        self.lock = asyncio.Lock()
        self.p = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "acks": "all", "linger.ms": 5, "compression.type": "lz4"})
        self.db = self.cdb = None
        self.gen, self.ahead = 0, max(1, min(8, READ_AHEAD))       # gen: +1 whenever unsaved groups are dropped
        self.load()

    async def start(self):
        """The saver: one group at a time, in order. Started from the event loop (the router itself is made in a thread)."""
        self.loop, self.queue, self.saving = asyncio.get_running_loop(), asyncio.Queue(), asyncio.Lock()
        self.saver = asyncio.create_task(self.save_groups())

    def connect(self):
        if self.db is None or self.db.closed:
            self.db = psycopg.connect(DB, autocommit=True, options="-c search_path=sightseeing")
        return self.db

    def connect_saver(self):
        if self.cdb is None or self.cdb.closed:
            self.cdb = psycopg.connect(DB, autocommit=True, options="-c search_path=sightseeing")
        return self.cdb

    def load(self):
        c = self.connect()
        self.city, self.alias, self.spelled = {}, {}, {}
        for cid, name, aliases, lat, lon in c.execute("SELECT city_id, name, aliases, lat, lon FROM city"):
            self.city[name] = (cid, lat, lon)
            for a in [name, *aliases]:
                self.alias[simple(a)] = name
                self.spelled.setdefault(name, []).append(simple(a))
        self.route = {}                                         # listing -> [supplier, city, version, position, deleted]
        for lid, *r in c.execute("SELECT listing_id, supplier, city, version, position, deleted FROM listing_route"):
            self.route[lid] = r
        self.held = {}
        for hid, sup, w, kind, pos, msg in c.execute("SELECT id, supplier, waiting_for, kind, position, msg FROM held_event ORDER BY id"):
            self.held.setdefault(w, []).append((kind, pos, msg))

    def city_of(self, tour, new):
        """The city for a supplier's tour (the hotel side's rules, unchanged).
        1. The city it names, when that is a TBO city or one of its other spellings (city.aliases: also towns of the same region).
        2. A name TBO does not know: the same city only if it is a misspelling of a TBO city within NEAR_KM; otherwise a new city.
        3. No city name: the nearest TBO city within NEAR_KM. Neither a name nor a location: None (the event waits)."""
        text, key = tour.get("city"), simple(tour.get("city"))
        if key in self.alias:
            return self.alias[key]
        lat, lon = tour.get("lat"), tour.get("lon")
        near = []
        if lat is not None and lon is not None:
            near = sorted((km(lat, lon, a, b), n) for n, (_, a, b) in self.city.items() if a is not None)
            near = [x for x in near if x[0] <= NEAR_KM]
        if not key:
            return near[0][1] if near else None
        for d, n in near:
            if any(same_spelling(key, a) for a in self.spelled.get(n, [simple(n)])):
                self.alias[key] = n                              # remembered while running; add it to city.aliases to keep it
                log(f"city {str(text).strip()!r} read as {n!r} ({d:.0f} km): a different spelling")
                return n
        name, cid = str(text).strip(), max((c[0] for c in self.city.values()), default=-1) + 1
        self.city[name], self.alias[key], self.spelled[name] = (cid, lat, lon), name, [key]
        new.append((cid, name, lat, lon))
        log(f"new city {name!r} -> partition {cid % PARTITIONS}" + (f"; {near[0][1]!r} is {near[0][0]:.0f} km away: if it belongs there, "
            f"add {key!r} to that city's aliases" if near else ""))
        return name

    def send(self, feed, city, e, pos=None, job=None, partition=None, group=None):
        part = self.city[city][0] % PARTITIONS if partition is None else partition
        v = json.dumps({"city": city, "pos": pos, "job": job, "ts": time.time(), "e": e}, separators=(",", ":"), ensure_ascii=False).encode()
        while True:
            try:
                if group:
                    group.sending()
                return self.p.produce(TOPIC[feed], value=v, key=(city or "").encode(), partition=part,
                                      on_delivery=group.delivered if group else self.delivered)
            except BufferError:
                if group:
                    group.sending(-1)
                self.p.poll(0.05)

    def delivered(self, err, _):
        if err:
            self.failed = err

    def _route(self, feed, events, job, g):
        """Find each event's city and send it. What must be saved goes into the group g; memory is updated at once, so the next
        group (perhaps routed before this one is saved) sees this one."""
        routes, held, released, cities, waiting = g.routes, g.held, g.released, g.cities, {}
        for pos, e in events:
            kind, lid = e.get("kind"), e.get("listing_id")
            if kind == "upsert":
                known = self.route.get(lid)
                city = self.city_of(e.get("tour") or {}, cities)
                if known and known[2] >= e["version"]:
                    city = known[1]                              # an old version must not move the tour back
                if city is None:
                    held.append((e["supplier"], lid, feed, pos, e))          # neither a city name nor a location
                    continue
                if not known or known[2] < e["version"]:
                    if known and known[1] != city:
                        self.send(feed, known[1], dict(kind="move_out", listing_id=lid, version=e["version"]), pos, group=g)
                    self.route[lid] = routes[lid] = [e["supplier"], city, e["version"], pos or 0, False]
                self.send(feed, city, e, pos, job, group=g)
                for k, hp, m in self.held.pop(lid, []) + waiting.pop(lid, []):        # what was waiting for this tour
                    self.send(k, city, m, hp, group=g)
                    released.append(lid)
                    if m["kind"] == "delete" and m["version"] > self.route[lid][2]:
                        self.route[lid][2], self.route[lid][4] = m["version"], True
            elif kind in ("rateplan", "delete"):
                w = lid
                r = self.route.get(w)
                if r is None:
                    held.append((e["supplier"], w, feed, pos, e))
                    waiting.setdefault(w, []).append((feed, pos, e))
                    continue
                self.send(feed, r[1], e, pos, group=g)
                if kind == "delete" and e["version"] > r[2]:
                    r[2], r[3], r[4] = e["version"], max(r[3], pos or 0), True
                    routes[lid] = r
        for w, xs in waiting.items():
            self.held.setdefault(w, []).extend(xs)
        self.p.poll(0)

    def _sent(self, g, timeout=60):
        """Wait until Kafka has confirmed every message of the group."""
        end = time.time() + timeout
        while True:
            with g.lock:
                out, err = g.out, g.err
            if err:
                raise KafkaException(err)
            if out <= 0:
                return
            if time.time() > end:
                raise KafkaException("messages not delivered in 60 s")
            self.p.poll(0.05)

    def _save(self, g):
        with self.connect_saver().transaction():
            c = self.cdb.cursor()
            if g.cities:
                c.executemany("INSERT INTO city (city_id, name, lat, lon) VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING", g.cities)
            if g.routes:
                c.executemany("INSERT INTO listing_route VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (listing_id) DO UPDATE SET city=EXCLUDED.city, version=EXCLUDED.version, "
                              "position=EXCLUDED.position, deleted=EXCLUDED.deleted", [(k, *v) for k, v in g.routes.items()])
            if g.held:
                c.executemany("INSERT INTO held_event (supplier, waiting_for, kind, position, msg) VALUES (%s,%s,%s,%s,%s)", [(*h[:4], Jsonb(h[4])) for h in g.held])
            if g.released:
                c.execute("DELETE FROM held_event WHERE waiting_for = ANY(%s)", (g.released,))
            if g.save:
                g.save(c)

    async def save_groups(self):
        """The saver: waits for Kafka to confirm a group, then saves it; one group at a time, in order."""
        while True:
            g = await self.queue.get()
            err = None
            async with self.saving:
                if g.gen != self.gen:
                    g.finish(Restart("dropped: an earlier group failed"))
                    continue
                try:
                    await asyncio.to_thread(self._sent, g)
                    await asyncio.to_thread(self._save, g)
                    g.finish()
                except Exception as e:
                    err = e
                    self.cdb = None
                    g.finish(e)
            if err:
                log(f"saving a group failed, dropping the groups after it: {type(err).__name__}: {err}")
                await self.reset(err)

    async def reset(self, err):
        """Drop every group not saved yet and reload the routes from PostgreSQL: memory may be ahead of what was saved.
        Feeds notice the new gen and read again from their saved positions."""
        async with self.lock:
            async with self.saving:
                self.gen += 1
                while not self.queue.empty():
                    self.queue.get_nowait().finish(Restart(f"dropped after an error: {type(err).__name__}: {err}"))
                await asyncio.to_thread(self.reload)

    async def publish(self, feed, events, job=None, save=None, ahead=1, inflight=None, gen=None):
        """Route and send a group of events; save its routes, held events and `save` (a feed position) once Kafka has them.
        ahead: how many of the caller's groups may be sent but not yet saved when this returns, counting this one; with 1 it returns
        after this group is saved. inflight: the caller's list of unsaved groups. gen: the router's gen when the caller (re)started."""
        async with self.lock:
            if gen is not None and gen != self.gen:
                raise Restart("unsaved groups were dropped: reading again from the saved position")
            g = Group(self.gen, save, self.loop)
            try:
                await asyncio.to_thread(self._route, feed, events, job, g)
                self.queue.put_nowait(g)
            except Exception as e:
                failed = e
            else:
                failed = None
        if failed:
            g.finish(failed)
            await self.reset(failed)
            raise failed
        mine = [] if inflight is None else inflight
        mine.append(g)
        while mine and (mine[0].done.done() or len(mine) > max(0, ahead - 1)):
            await mine.pop(0).done                               # raises if that group was dropped or failed

    def reload(self):
        while True:
            try:
                self.p.purge()
                self.p.poll(0)
                return self.load()
            except Exception as e:
                log("reload:", e)
                self.db = None
                time.sleep(2)

    async def mark(self, job, supplier, position):
        """End of a dump: every partition is told, also those that got no rows."""
        def f():
            self.failed = None
            for p in range(PARTITIONS):
                self.send("db", "", dict(kind="dump_end", supplier=supplier), position, job, partition=p)
            self.p.flush(60)
            if self.failed or len(self.p):
                raise KafkaException(self.failed or "end markers not delivered")
        async with self.lock:
            await asyncio.to_thread(f)

    async def forget_held(self, supplier, position):
        """Events from before the dump whose tour is not in the dump: that tour is gone, nothing to wait for."""
        def f():
            self.connect().execute("DELETE FROM held_event WHERE supplier=%s AND position <= %s", (supplier, position))
            for w in list(self.held):
                self.held[w] = [x for x in self.held[w] if not (x[2]["supplier"] == supplier and (x[1] or 0) <= position)]
                if not self.held[w]:
                    del self.held[w]
        async with self.lock:
            await asyncio.to_thread(f)

    def missing(self, supplier, position, seen):
        mine = [i for i, r in self.route.items() if r[0] == supplier and not r[4]]
        return sum(1 for i in mine if i not in seen and self.route[i][3] <= position), len(mine)


def q(sql, args=(), one=False):
    with psycopg.connect(DB, options="-c search_path=sightseeing", row_factory=psycopg.rows.dict_row) as c:
        cur = c.execute(sql, args)
        if cur.description is None:
            return cur.rowcount
        return cur.fetchone() if one else cur.fetchall()


async def aq(*a, **k):
    return await asyncio.to_thread(q, *a, **k)


def brief(e):
    p = e.get("plan") or {}
    text = f"{e.get('option_id')} · {e.get('from')}..{e.get('to')} · {p.get('adult_price')} {p.get('currency')}" if p else (e.get("tour") or {}).get("title") or ""
    return dict(kind=e["kind"], id=e.get("plan_id") or e.get("listing_id"), text=text)


# ------------------------------------------------------------------ batch and stream feeds
class Feed:
    def __init__(self, router, code, kind, url):
        self.router, self.code, self.kind, self.url = router, code, kind, url
        self.position, self.read, self.status, self.error, self.gap = None, 0, "starting", None, None
        self.counts, self.tail, self.times, self.last_event_at, self.started_at = {}, [], [], None, time.time()     # for the console
        self.inflight, self.gen = [], router.gen                     # groups sent but not saved yet; the router's gen at (re)start
        self.task = asyncio.create_task(self.run())

    def save(self, pos):
        def f(c):
            c.execute("INSERT INTO feed_position VALUES (%s,%s,%s,now()) ON CONFLICT (supplier, kind) DO UPDATE SET position=EXCLUDED.position, updated_at=now()", (self.code, self.kind, pos))
            c.execute("INSERT INTO sync_state (supplier, mode, position) VALUES (%s,%s,%s) ON CONFLICT (supplier) DO UPDATE SET mode=EXCLUDED.mode, "
                      "position=greatest(sync_state.position, EXCLUDED.position), updated_at=now()", (self.code, self.kind, pos))
        return f

    async def take(self, events, nxt):
        """events: [(position, event)] in order."""
        if events and events[0][0] > self.position + 1:
            self.gap = f"changes {self.position + 1} to {events[0][0] - 1} are no longer in the supplier's log: merge its whole database"
            log(f"{self.code} {self.kind}: {self.gap}")
        ours = [(p, e) for p, e in events if e.get("kind") in ("upsert", "delete", "rateplan")]
        await self.router.publish(self.kind, ours, save=self.save(nxt), ahead=self.router.ahead, inflight=self.inflight, gen=self.gen)
        self.position, self.read = nxt, self.read + len(events)          # read so far; feed_position is what is saved
        for _, e in ours:
            self.counts[e["kind"]] = self.counts.get(e["kind"], 0) + 1
        if ours:
            self.last_event_at = now = time.time()
            self.times = [x for x in self.times if now - x[0] < 60] + [(now, len(ours))]
            self.tail = ([brief(e) for _, e in ours[-6:]][::-1] + self.tail)[:6]

    def unsaved(self):
        self.inflight = [g for g in self.inflight if not g.done.done()]
        return len(self.inflight)

    def rate(self):
        now = time.time()
        return round(sum(n for t, n in self.times if now - t < 60) / max(10, min(60, now - self.started_at)), 2)

    async def run(self):
        fails = 0
        while True:
            try:
                self.inflight, self.gen = [], self.router.gen             # anything not saved is read again from the saved position
                async with ClientSession(timeout=ClientTimeout(total=None, sock_connect=5, sock_read=60)) as s:
                    r = await aq("SELECT position FROM feed_position WHERE supplier=%s AND kind=%s", (self.code, self.kind), one=True)
                    base = self.url.rsplit("/", 1)[0]
                    async with s.get(base + "/batch?since=0&limit=1") as resp:
                        latest = (await resp.json(content_type=None))["position"]
                    self.position = r["position"] if r else latest         # first start: from now on; the dump brings what is older
                    if self.position > latest:
                        self.gap = "the supplier's change log was reset: merge its whole database"
                        log(f"{self.code} {self.kind}: {self.gap}")
                        self.position = latest
                    fails, self.error = 0, None
                    await (self.batch if self.kind == "batch" else self.stream)(s)
            except asyncio.CancelledError:
                raise
            except Restart as e:
                self.status, self.error = "reading again", str(e)
                log(f"{self.code} {self.kind}: {e}")
                await asyncio.sleep(0.2)
            except Exception as e:
                fails += 1
                self.status, self.error = "retrying", f"{type(e).__name__}: {e}"
                log(f"{self.code} {self.kind}: {self.error}")
                await asyncio.sleep(min(30, 2 ** fails))

    async def fetch(self, s, since):
        async with s.get(f"{self.url}?since={since}&limit={CHUNK}") as resp:
            resp.raise_for_status()
            return await resp.json(content_type=None)

    async def batch(self, s):
        """With read-ahead above 1 the next chunk is fetched while this one is routed and sent (its start, `next`, is only known
        from this chunk's answer), and up to that many chunks wait for Kafka and their save at a time."""
        ahead = None
        try:
            while True:
                b = await (ahead or self.fetch(s, self.position))
                ahead = asyncio.create_task(self.fetch(s, b["next"])) if b["has_more"] and self.router.ahead > 1 else None
                if b["events"]:
                    await self.take([(e.pop("seq"), e) for e in b["events"]], b["next"])
                self.status = "reading" if b["has_more"] else "up to date"
                if not b["has_more"]:
                    await asyncio.sleep(BATCH_EVERY)
                    if self.gen != self.router.gen:
                        raise Restart("unsaved groups were dropped: reading again from the saved position")
        finally:
            if ahead:
                ahead.cancel()

    async def stream(self, s):
        async with s.get(f"{self.url}?since={self.position}", headers={"Accept": "text/event-stream", "Last-Event-ID": str(self.position)}) as resp:
            resp.raise_for_status()
            self.status = "live"
            queue = asyncio.Queue(5000)

            async def read():
                eid, buf = None, b""
                async for chunk in resp.content.iter_any():
                    buf += chunk
                    *lines, buf = buf.split(b"\n")
                    for ln in lines:
                        if ln.startswith(b"id: "):
                            eid = int(ln[4:])
                        elif ln.startswith(b"data: "):
                            await queue.put((eid, json.loads(ln[6:])))
                raise ConnectionError("stream closed by the supplier")

            reader, get = asyncio.create_task(read()), None
            try:
                while True:                                      # with read-ahead, the next group is taken while earlier ones are saved
                    get = get or asyncio.create_task(queue.get())
                    done, _ = await asyncio.wait([get, reader], timeout=1, return_when=asyncio.FIRST_COMPLETED)
                    if self.gen != self.router.gen:              # also when idle: what was dropped is read again
                        raise Restart("unsaved groups were dropped: reading again from the saved position")
                    if not done:
                        continue
                    if not get.done():
                        await reader                             # the connection ended: raises
                    ev, get = [get.result()], None
                    while not queue.empty() and len(ev) < CHUNK:         # whatever else has arrived goes along
                        ev.append(queue.get_nowait())
                    await self.take(ev, ev[-1][0])
            finally:
                reader.cancel()
                if get:
                    get.cancel()


# ------------------------------------------------------------------ "merge database" jobs
class Jobs:
    """queued -> reading (to a file, checked) -> publishing -> [confirm_removals] -> merging -> done.
    A dump that is cut off, or cancelled, never gets its end markers, and only those let a worker remove tours."""

    def __init__(self, router):
        self.router, self.tasks, self.sent = router, {}, {}         # sent: job -> rows already in Kafka
        STAGE.mkdir(parents=True, exist_ok=True)

    async def resume(self):
        """After a restart: a dump that was not completely published starts again from the beginning (repeating it changes nothing)."""
        for j in await aq("SELECT id, supplier FROM sync_job WHERE state IN ('queued','reading','publishing','confirm_removals')"):
            log(f"job {j['id']} ({j['supplier']}): restarting")
            self.start(j["id"], j["supplier"])

    def start(self, jid, code):
        t = self.tasks[jid] = asyncio.create_task(self.run(jid, code))
        t.add_done_callback(lambda _: self.tasks.pop(jid, None))

    async def set(self, jid, state, **kw):
        cols = "".join(f", {k}=%s" for k in kw)
        await aq(f"UPDATE sync_job SET state=%s{cols} WHERE id=%s AND state <> 'cancelled'", (state, *kw.values(), jid))

    async def run(self, jid, code):
        f = STAGE / f"job-{jid}.ndjson"
        try:
            s = await aq("SELECT feeds FROM supplier WHERE code=%s", (code,), one=True)
            url = next(x["url"] for x in s["feeds"] if x["kind"] == "db")
            await self.set(jid, "reading")
            head = await self.read(url, f)
            await self.set(jid, "publishing", position=head["position"], tours=head["tours"], rateplans=head["rateplans"])
            seen, self.sent[jid] = set(), 0
            with f.open() as fh:
                next(fh)
                rows = []
                for line in fh:
                    e = json.loads(line)
                    if e.get("type") == "end":
                        break
                    if e["kind"] == "upsert":
                        seen.add(e["listing_id"])
                    rows.append((head["position"], e))
                    if len(rows) >= CHUNK:
                        await self.router.publish("db", rows, jid)
                        self.sent[jid] += len(rows)
                        rows = []
                if rows:
                    await self.router.publish("db", rows, jid)
            gone, mine = self.router.missing(code, head["position"], seen)
            if gone > max(20, REMOVAL_LIMIT * mine):
                return await self.set(jid, "confirm_removals", removals=gone)
            await self.finish(jid, code, head["position"], gone)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log(f"job {jid} ({code}) failed: {type(e).__name__}: {e}")
            await self.set(jid, "failed", error=f"{type(e).__name__}: {e}")
            await aq("UPDATE sync_job SET finished_at=now() WHERE id=%s", (jid,))
        finally:
            f.unlink(missing_ok=True)

    async def finish(self, jid, code, position, gone):
        await self.router.mark(jid, code, position)
        await self.router.forget_held(code, position)
        await self.set(jid, "merging", removals=gone, error=None)
        await aq("UPDATE sync_job SET published_at=now() WHERE id=%s", (jid,))

    async def read(self, url, f):
        """The whole dump to a file, then check it is complete, before anything reaches Kafka."""
        n, end = {"upsert": 0, "rateplan": 0}, None
        async with ClientSession(timeout=ClientTimeout(total=None, sock_connect=5, sock_read=60), read_bufsize=2 ** 22) as s:
            async with s.get(url) as resp:
                resp.raise_for_status()
                head = json.loads(await resp.content.readline() or b"null")
                if not isinstance(head, dict) or head.get("type") != "header":
                    raise ValueError("the dump does not start with a header")
                with f.open("wb") as out:
                    out.write(json.dumps(head).encode() + b"\n")
                    async for line in resp.content:
                        e = json.loads(line)
                        if e.get("type") == "end":
                            end = e
                        elif e.get("kind") not in n:
                            raise ValueError("its records are not in the sightseeing message format (sightseeing/CONTRACT.md)")
                        else:
                            n[e["kind"]] += 1
                        out.write(line)
        if end is None:
            raise ValueError("the dump was cut off (no end line): nothing was merged or removed")
        if (n["upsert"], n["rateplan"]) != (head["tours"], head["rateplans"]):
            raise ValueError(f"the dump is incomplete: {n['upsert']} tours and {n['rateplan']} rate plans, announced {head['tours']} and {head['rateplans']}")
        return head

    async def watch(self):
        while True:
            try:
                await aq("UPDATE sync_job j SET state='done', finished_at=now() WHERE state='merging' AND (SELECT count(*) FROM sync_job_part p WHERE p.job_id=j.id) >= %s", (PARTITIONS,))
            except Exception as e:
                log("jobs:", e)
            await asyncio.sleep(0.5)


# ------------------------------------------------------------------ service
class Service:
    async def start(self, app):
        await asyncio.to_thread(self.prepare)
        self.router = await asyncio.to_thread(Router)
        await self.router.start()
        self.jobs, self.feeds = Jobs(self.router), {}
        await self.jobs.resume()
        self.bg = [asyncio.create_task(self.reconcile()), asyncio.create_task(self.jobs.watch())]

    def prepare(self):
        for i in range(60):                                      # the schema first: TBO's database may still be starting
            try:
                with psycopg.connect(DB) as c:
                    c.execute(SCHEMA_SQL.read_text())
                break
            except psycopg.OperationalError as e:
                log("waiting for TBO's database:", e)
                time.sleep(2)
        a = AdminClient({"bootstrap.servers": KAFKA})
        have = a.list_topics(timeout=30).topics
        new = [NewTopic(t, PARTITIONS, 1, config={"retention.ms": str(RETENTION_H * 3600_000)}) for t in TOPIC.values() if t not in have]
        for t, r in (a.create_topics(new) if new else {}).items():
            r.result()
            log("created topic", t)
        for t in TOPIC.values():
            if t in have and len(have[t].partitions) != PARTITIONS:
                raise SystemExit(f"{t} has {len(have[t].partitions)} partitions, PARTITIONS is {PARTITIONS}: cities would change workers")
        if q("SELECT count(*) n FROM supplier", one=True)["n"] == 0:
            for s in json.loads(Path("suppliers.json").read_text()):
                q("INSERT INTO supplier (code, name, base_url, feeds) VALUES (%s,%s,%s,%s)",
                  (s["code"], s["name"], s["base_url"], Jsonb([{"kind": k, "url": f"{s['base_url']}/{k}"} for k in s["feeds"]])))

    async def reconcile(self):
        """Batch and stream feeds of every enabled supplier run all the time. Also reads "Changes read ahead per feed"."""
        while True:
            try:
                r = await aq("SELECT v FROM meta WHERE k='feed_read_ahead'", one=True)
                ahead = max(1, min(8, int(r["v"]))) if r and str(r["v"]).isdigit() else max(1, min(8, READ_AHEAD))
                if ahead != self.router.ahead:
                    log(f"changes read ahead per feed: {self.router.ahead} -> {ahead}")
                    self.router.ahead = ahead
                want = {(s["code"], f["kind"]): (f["url"], None) for s in await aq("SELECT code, feeds FROM supplier WHERE enabled") for f in s["feeds"] if f["kind"] != "db"}
                for k in [k for k, f in self.feeds.items() if want.get(k) != f.source]:
                    self.feeds.pop(k).task.cancel()
                for k, source in want.items():                       # a new address restarts the feed where it was
                    if k not in self.feeds:
                        self.feeds[k] = Feed(self.router, *k, source[0])
                        self.feeds[k].source = source
            except Exception as e:
                log("suppliers:", e)
            await asyncio.sleep(3)

    async def merge(self, req):
        code = req.match_info["code"]
        s = await aq("SELECT feeds FROM supplier WHERE code=%s AND enabled", (code,), one=True)
        if not s or not any(f["kind"] == "db" for f in s["feeds"]):
            return web.json_response({"error": f"{code} has no whole-database feed"}, status=404)
        try:
            j = await aq("INSERT INTO sync_job (supplier) VALUES (%s) RETURNING id", (code,), one=True)
        except psycopg.errors.UniqueViolation:
            return web.json_response({"error": f"a merge of {code} is already running"}, status=409)
        self.jobs.start(j["id"], code)
        return web.json_response({"job": j["id"], "supplier": code, "state": "queued"}, status=202)

    async def cancel(self, req):
        jid = int(req.match_info["id"])
        n = await aq("UPDATE sync_job SET state='cancelled', finished_at=now() WHERE id=%s AND state IN ('queued','reading','publishing','confirm_removals')", (jid,))
        if t := self.jobs.tasks.get(jid):
            t.cancel()
        return web.json_response({"cancelled": bool(n)}, status=200 if n else 409)

    async def confirm(self, req):
        jid = int(req.match_info["id"])
        j = await aq("SELECT supplier, position, removals FROM sync_job WHERE id=%s AND state='confirm_removals'", (jid,), one=True)
        if not j:
            return web.json_response({"error": "this job is not waiting for a confirmation"}, status=409)
        await self.jobs.finish(jid, j["supplier"], j["position"], j["removals"])
        return web.json_response({"job": jid, "state": "merging"})

    async def reviews(self, _):
        """Each unsure match: the supplier's tour, the product it may be, and the listing of that product it is most like."""
        rows = await aq("SELECT r.listing_id, l.supplier, l.data->'tour' tour, l.parsed, r.product_id, p.name product_name, p.attraction_ids, p.inclusions, p.private, "
                        "p.access, p.minutes, r.other_listing_id, o.supplier other_supplier, o.data->'tour' other_tour, o.parsed other_parsed, round(r.prob::numeric,3)::float8 prob "
                        "FROM review_queue r JOIN supplier_listing l USING (listing_id) JOIN product p ON p.product_id=r.product_id "
                        "LEFT JOIN supplier_listing o ON o.listing_id=r.other_listing_id WHERE r.decision IS NULL ORDER BY r.listing_id, r.prob DESC LIMIT 500")
        return web.json_response(rows)

    async def decide(self, req):
        b = await req.json()
        lid, pid, d = b.get("listing_id"), b.get("product_id"), b.get("decision")
        r = self.router.route.get(lid)
        if d not in ("same", "different") or r is None:
            return web.json_response({"error": "needs a known listing_id, a product_id and decision = same | different"}, status=400)
        n = await aq("UPDATE review_queue SET decision=%s, decided_at=now() WHERE listing_id=%s AND product_id=%s AND decision IS NULL", (d, lid, pid))
        if not n:
            return web.json_response({"error": "no open review for this pair"}, status=404)

        def f():
            self.router.send("stream", r[1], dict(kind="decision", listing_id=lid, product_id=pid, decision=d))
            self.router.p.flush(30)
        async with self.router.lock:
            await asyncio.to_thread(f)
        return web.json_response({"ok": True})

    async def status(self, _):
        t = await aq("SELECT (SELECT count(*) FROM product WHERE active) products, (SELECT count(*) FROM (SELECT product_id FROM supplier_listing WHERE NOT deleted "
                     "AND product_id IS NOT NULL GROUP BY 1 HAVING count(*) > 1) x) sold_by_several, "
                     "(SELECT count(*) FROM supplier_listing WHERE NOT deleted) listings, (SELECT count(*) FROM supplier_listing WHERE NOT deleted AND product_id IS NOT NULL) linked, "
                     "(SELECT count(DISTINCT listing_id) FROM review_queue WHERE decision IS NULL) in_review, (SELECT count(*) FROM rate_plan) rate_plans, "
                     "(SELECT count(*) FROM held_event) held_events, (SELECT count(*) FROM dead_event) unreadable_events", one=True)
        jobs = await aq("SELECT id, supplier, state, position, tours, rateplans, removals, error, round(extract(epoch FROM coalesce(finished_at, now())-created_at)::numeric,2)::float8 seconds, "
                        "extract(epoch FROM finished_at)::float8 finished_at, (SELECT count(*) FROM sync_job_part p WHERE p.job_id=sync_job.id) parts_done "
                        "FROM sync_job ORDER BY id DESC LIMIT 20")
        workers = await aq("SELECT worker, array_agg(partition ORDER BY partition) partitions FROM partition_state GROUP BY 1 ORDER BY 1")
        for j in jobs:
            j["rows_sent"], j["parts"] = self.jobs.sent.get(j["id"]), PARTITIONS
        feeds = [dict(supplier=f.code, kind=f.kind, status=f.status, position=f.position, read=f.read, error=f.error, needs_full_merge=f.gap,
                      counts=f.counts, tail=f.tail, per_sec=f.rate(), last_event_at=f.last_event_at, unsaved_groups=f.unsaved()) for _, f in sorted(self.feeds.items())]
        return web.json_response(dict(totals=t, feeds=feeds, jobs=jobs, workers=workers, read_ahead=self.router.ahead))


@web.middleware
async def unavailable(req, handler):
    try:
        return await handler(req)
    except psycopg.OperationalError:
        return web.json_response({"error": "TBO's database is not reachable; feeds and merges continue when it is back"}, status=503)


def main():
    s, app = Service(), web.Application(middlewares=[unavailable])
    app.on_startup.append(s.start)
    app.router.add_routes([web.post("/merge/{code}", s.merge), web.post(r"/jobs/{id:\d+}/cancel", s.cancel), web.post(r"/jobs/{id:\d+}/confirm-removals", s.confirm),
                           web.get("/status", s.status), web.get("/reviews", s.reviews), web.post("/reviews", s.decide)])
    web.run_app(app, port=8820, print=None)


if __name__ == "__main__":
    main()
