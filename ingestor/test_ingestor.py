"""
Offline tests of the ingestor's ordered pipeline (read-ahead) and of the city rule. No Kafka, no PostgreSQL: both are faked.
    python3 -m unittest ingestor/test_ingestor.py            (from supplier-sync/, with common/ on the path: done below)

Fake Kafka: produce() keeps the message; confirmations come later, in a shuffled order, when poll() is called (as Kafka's do across
partitions). The log a topic would hold is the order of produce() calls. Fake PostgreSQL: _save() appends the group to `saved`;
reload() puts memory back to what was saved, as the real one does after a failure.
"""
import asyncio
import os
import random
import sys
import threading
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "common")]
os.environ.setdefault("DATABASE_URL", "postgresql://unused")
import ingestor as ing                                             # noqa: E402


class FakeProducer:
    def __init__(self, rng, fail_message=None):
        self.rng, self.fail_message, self.lock = rng, fail_message, threading.Lock()
        self.log, self.pending, self.n = [], [], 0                  # log: (topic, partition, value) in produce order

    def produce(self, topic, value, key, partition, on_delivery):
        with self.lock:
            self.n += 1
            self.log.append((topic, partition, value))
            self.pending.append((self.n, on_delivery))

    def poll(self, timeout=0):
        with self.lock:
            self.rng.shuffle(self.pending)                          # confirmations arrive in any order
            k = self.rng.randint(0, len(self.pending))
            take, self.pending = self.pending[:k], self.pending[k:]
        for n, cb in take:
            cb("delivery failed" if n == self.fail_message else None, None)
        return len(take)

    def purge(self):
        with self.lock:
            dropped, self.pending = self.pending, []
        for _, cb in dropped:
            cb("purged", None)

    def flush(self, timeout=0):
        while self.pending:
            self.poll(0)
        return 0

    def __len__(self):
        return len(self.pending)


class FakeRouter(ing.Router):
    """The real routing, sending and ordering; Kafka and PostgreSQL faked."""

    def __init__(self, rng, fail_message=None, fail_save=None):
        self.lock = asyncio.Lock()
        self.p = FakeProducer(rng, fail_message)
        self.db = self.cdb = None
        self.gen, self.ahead = 0, 1
        self.saved, self.fail_save = [], fail_save                  # saved: [(feed position, routes)] in save order
        self.city = {"Pune": (0, 18.52, 73.85), "Goa": (1, 15.5, 73.8)}
        self.alias = {"pune": "Pune", "goa": "Goa"}
        self.spelled = {"Pune": ["pune"], "Goa": ["goa"]}
        self.load()

    def load(self):                                                # memory = what was saved
        self.route, self.room, self.held = {}, {}, {}
        for _, routes in self.saved:
            for lid, r in routes.items():
                self.route[lid] = list(r)
                for x in r[5]:
                    self.room[x] = lid

    def _save(self, g):
        if self.fail_save is not None and len(self.saved) == self.fail_save:
            self.fail_save = None
            raise RuntimeError("PostgreSQL said no")
        pos = []
        g.save(pos) if g.save else None
        self.saved.append((pos[0] if pos else None, {k: list(v) for k, v in g.routes.items()}))


def upsert(i, version=1, city="Pune"):
    return dict(kind="upsert", listing_id=f"L{i}", supplier="S", version=version,
                hotel=dict(name=f"Hotel {i}", city=city, lat=18.5, lon=73.8), rooms=[dict(room_listing_id=f"L{i}-R")])


def rate(i, version):
    return dict(kind="rate", offer_id=f"O{i}", room_listing_id=f"L{i}-R", supplier="S", version=version, offer=dict(price=100 + version))


class FakeFeed:
    """Feed.take's part that matters here: publish groups in order with the router's read-ahead, save the position."""

    def __init__(self, router, ahead):
        self.router, self.ahead, self.inflight, self.gen = router, ahead, [], router.gen

    async def take(self, events, nxt):
        await self.router.publish("batch", events, save=lambda pos, n=nxt: pos.append(n), ahead=self.ahead, inflight=self.inflight, gen=self.gen)

    async def drain(self):
        while self.inflight:
            await self.inflight.pop(0).done


def changes(n_hotels=20, n_rates=200, seed=0):
    """A supplier's change log: hotels first, then price changes for them; positions 1..N."""
    rng = random.Random(seed)
    ev = [upsert(i) for i in range(n_hotels)] + [rate(rng.randrange(n_hotels), v) for v in range(2, n_rates + 2)]
    return [(p, e) for p, e in enumerate(ev, 1)]


def groups(log, size):
    return [(log[i:i + size], log[min(i + size, len(log)) - 1][0]) for i in range(0, len(log), size)]


def sent_positions(router):
    import json
    return [json.loads(v)["pos"] for _, _, v in router.p.log]


class Pipeline(unittest.TestCase):
    def run_feed(self, router, ahead, log, size=7):
        async def go():
            await router.start()
            f = FakeFeed(router, ahead)
            for evs, nxt in groups(log, size):
                await f.take(evs, nxt)
            await f.drain()
            router.saver.cancel()
        asyncio.run(go())

    def test_order_and_positions(self):
        """Out-of-order confirmations: Kafka still gets the changes in order, saves happen in order, positions only go up."""
        for ahead in (1, 2, 4, 8):
            r, log = FakeRouter(random.Random(ahead)), changes()
            self.run_feed(r, ahead, log)
            self.assertEqual(sent_positions(r), [p for p, _ in log], f"ahead={ahead}: Kafka order")
            pos = [p for p, _ in r.saved]
            self.assertEqual(pos, sorted(pos), f"ahead={ahead}: saved in order")
            self.assertEqual(pos[-1], log[-1][0], f"ahead={ahead}: everything saved")

    def test_ahead_one_waits_for_its_save(self):
        """Read-ahead 1 is today's behaviour: publish returns only once its group is saved."""
        async def go():
            r = FakeRouter(random.Random(1))
            await r.start()
            f = FakeFeed(r, 1)
            for k, (evs, nxt) in enumerate(groups(changes(), 7), 1):
                await f.take(evs, nxt)
                self.assertEqual(len(r.saved), k)
                self.assertEqual(r.saved[-1][0], nxt)
            r.saver.cancel()
        asyncio.run(go())

    def test_ahead_limits_unsaved_groups(self):
        """With read-ahead N, at most N-1 of the feed's groups are unsaved when publish returns."""
        async def go():
            r = FakeRouter(random.Random(2))
            await r.start()
            f = FakeFeed(r, 3)
            for evs, nxt in groups(changes(), 5):
                await f.take(evs, nxt)
                self.assertLessEqual(sum(not g.done.done() for g in f.inflight), 2)
            await f.drain()
            r.saver.cancel()
        asyncio.run(go())

    def fail_then_restart(self, **fail):
        """A failure mid-way: nothing after it is saved, the feed reads again from the saved position (as Feed.run does), and
        that gives the full result. Sent twice is fine: workers keep the newest version they have seen."""
        async def go():
            r, log = FakeRouter(random.Random(3), **fail), changes()
            await r.start()
            f, todo, k, restarts = FakeFeed(r, 4), groups(log, 6), 0, 0
            while True:
                try:
                    while k < len(todo):
                        await f.take(*todo[k])
                        k += 1
                    await f.drain()
                    break
                except Exception:
                    restarts += 1
                    await asyncio.sleep(0.05)                       # Feed.run waits before reading again
                    f.inflight, f.gen = [], r.gen
                    saved = r.saved[-1][0] if r.saved else 0
                    k = next(i for i, (evs, _) in enumerate(todo) if evs[-1][0] > saved)
            r.saver.cancel()
            return r, log, restarts
        r, log, restarts = asyncio.run(go())
        self.assertGreater(restarts, 0, "the failure was noticed")
        pos = [p for p, _ in r.saved]
        self.assertEqual(pos, sorted(pos), "positions never go back")
        self.assertEqual(pos[-1], log[-1][0], "everything saved in the end")
        self.assertTrue(set(p for p, _ in log) <= set(sent_positions(r)), "every change reached Kafka")
        import json
        seen = {}                                                   # what a worker ends with: the newest version per offer
        for _, _, v in r.p.log:
            e = json.loads(v)["e"]
            if e["kind"] == "rate":
                seen[e["offer_id"]] = max(seen.get(e["offer_id"], 0), e["version"])
        newest = {}
        for _, e in log:
            if e["kind"] == "rate":
                newest[e["offer_id"]] = max(newest.get(e["offer_id"], 0), e["version"])
        self.assertEqual(seen, newest)
        self.assertEqual(set(r.route), {f"L{i}" for i in range(20)}, "every hotel routed after the restart")

    def test_kafka_failure_midway(self):
        self.fail_then_restart(fail_message=40)

    def test_save_failure_midway(self):
        self.fail_then_restart(fail_save=5)

    def test_router_restart_from_saved_state(self):
        """A crash: a new router knows only what was saved, and reading again from the saved position completes the routes."""
        r1, log = FakeRouter(random.Random(4)), changes()
        self.run_feed(r1, 4, log[:100])
        r2 = FakeRouter(random.Random(5))
        r2.saved = r1.saved[:-2]                                   # the last two saves never happened
        r2.load()
        saved = r2.saved[-1][0]
        self.run_feed(r2, 4, [x for x in log if x[0] > saved])
        self.assertEqual(r2.saved[-1][0], log[-1][0])
        self.assertEqual(set(r2.route), {f"L{i}" for i in range(20)})


class CityRule(unittest.TestCase):
    def router(self, cities):
        r = ing.Router.__new__(ing.Router)
        r.city, r.alias, r.spelled = {}, {}, {}
        for i, (name, lat, lon, aliases) in enumerate(cities):
            r.city[name] = (i, lat, lon)
            for a in [name, *aliases]:
                r.alias[ing.simple(a)] = name
                r.spelled.setdefault(name, []).append(ing.simple(a))
        return r

    def test_neighbouring_city_is_not_taken(self):
        """Gurgaon is about 25 km from Delhi. Without an alias saying it belongs to Delhi, it is its own city (before: Delhi)."""
        r, new = self.router([("Delhi", 28.61, 77.21, [])]), []
        self.assertEqual(r.city_of(dict(city="Gurgaon", lat=28.46, lon=77.03), new), "Gurgaon")
        self.assertEqual([n[1] for n in new], ["Gurgaon"])
        self.assertEqual(r.city_of(dict(city="Gurgaon", lat=28.47, lon=77.02), new), "Gurgaon")     # and stays one city
        self.assertEqual(len(new), 1)

    def test_alias_still_wins(self):
        """Bangalore and Bengaluru are one city: by TBO's alias list. Shipped aliases also put Gurgaon in New Delhi's region."""
        r, new = self.router([("Bengaluru", 12.97, 77.59, ["bangalore", "bengalooru"]), ("New Delhi", 28.61, 77.21, ["delhi", "gurgaon"])]), []
        self.assertEqual(r.city_of(dict(city="Bangalore", lat=12.93, lon=77.62), new), "Bengaluru")
        self.assertEqual(r.city_of(dict(city="BENGALURU ", lat=None, lon=None), new), "Bengaluru")
        self.assertEqual(r.city_of(dict(city="Gurgaon", lat=28.46, lon=77.03), new), "New Delhi")
        self.assertEqual(new, [])

    def test_misspelling_nearby(self):
        r, new = self.router([("Bengaluru", 12.97, 77.59, [])]), []
        self.assertEqual(r.city_of(dict(city="Bengluru", lat=12.95, lon=77.6), new), "Bengaluru")
        self.assertEqual(new, [])
        r2, new2 = self.router([("Bengaluru", 12.97, 77.59, [])]), []            # the same misspelling 800 km away: its own city
        self.assertEqual(r2.city_of(dict(city="Bengluru", lat=19.0, lon=72.8), new2), "Bengluru")

    def test_numbered_cities_stay_apart(self):
        """The stream run's case: test cities about 40 km apart whose names differ only by a number."""
        r, new = self.router([("Streamcity 03", -76.0, 10.0, [])]), []
        self.assertEqual(r.city_of(dict(city="Streamcity 07", lat=-76.2, lon=10.5), new), "Streamcity 07")
        self.assertEqual([n[1] for n in new], ["Streamcity 07"])

    def test_no_name(self):
        r, new = self.router([("Pune", 18.52, 73.85, [])]), []
        self.assertEqual(r.city_of(dict(city="", lat=18.6, lon=73.8), new), "Pune")                 # nearest within 40 km
        self.assertIsNone(r.city_of(dict(city=None, lat=21.0, lon=79.0), new))                     # nothing near: waits
        self.assertIsNone(r.city_of(dict(city=None, lat=None, lon=None), new))
        self.assertEqual(new, [])

    def test_same_spelling(self):
        s = ing.same_spelling
        self.assertTrue(s("bengaluru", "bengluru"))
        self.assertFalse(s("streamcity 03", "streamcity 07"))
        self.assertFalse(s("goa", "gya"))
        self.assertFalse(s("delhi", "new delhi"))
        self.assertFalse(s("gurgaon", "goa"))


if __name__ == "__main__":
    unittest.main()
