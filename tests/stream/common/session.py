"""
The test worlds and suppliers of one session, made once and shared by every test that runs in it (run_all runs them all in one session).

  main      16 cities "Streamcity 01..16", H hotels each. Q: catalogue companion (dump only). S0: the live supplier (stream), all 16 cities.
  levels    for the number-of-suppliers test: n suppliers P<n><k> over 16 cities of their own per level (16/n each, so no two share a partition)
  big       16 cities "Streamcity B01..B16" with more hotels each: QB (companion) and SB (stream), for the catalogue-size test
  sc        SC: the main cities through both batch and stream (the same change log), like supplier C

Only the suppliers of the running measurement have their live feeds on: the others are switched off, so a partition only ever carries the
changes of one test supplier, in order.
"""
from . import gen, system
from .system import PARTITIONS, log


class Session:
    def __init__(self):
        self.worlds, self.sups, self.feeds, self.part = {}, {}, {}, {}
        self.live = set()
        self.setup_s = {}

    def world(self, key, prefix, hotels_per_city, seed, lat0):
        if key not in self.worlds:
            self.worlds[key] = gen.World(key, prefix, hotels_per_city, seed, lat0=lat0)
        return self.worlds[key]

    def add(self, code, world, feeds, cities=None, noise=0.3):
        if code in self.sups:
            return False
        s = gen.Supplier(code, world, cities, noise)
        system.put(f"dump_{code}.ndjson", s.dump())
        system.register(code, feeds)
        self.sups[code], self.feeds[code] = s, [k for k in feeds if k != "db"]
        if self.feeds[code]:
            self.live.add(code)
        return True

    def partitions(self, world):
        ids = system.city_ids(world.cities)
        missing = [c for c in world.cities if c not in ids]
        if missing:
            raise RuntimeError(f"cities not made by the merge: {missing}")
        parts = [ids[c] % PARTITIONS for c in world.cities]
        if len(set(parts)) != PARTITIONS:
            raise RuntimeError(f"the 16 test cities of {world.name} did not land on 16 different partitions: {parts}")
        for c, p in zip(world.cities, parts):
            self.part[c] = p
        return parts

    def partition(self, code, c):
        return self.part[self.sups[code].world.cities[c]]

    # ---------------------------------------------------------------- what the tests need
    def main(self, H):
        w = self.world("main", "Streamcity", H, 1, -40.0)
        if "S0" in self.sups:
            return w
        log(f"setup: main world, 16 cities x {H} hotels, suppliers Q (companion) and S0 (stream)")
        self.add("Q", w, ["db"], noise=0.0)
        self.add("S0", w, ["db", "stream"])
        self.setup_s["main"] = system.merge(["Q", "S0"])
        self.partitions(w)
        return w

    @staticmethod
    def level_codes(n):
        return ["S0"] if n == 1 else [f"P{n}{k + 1}" for k in range(n)]

    def level(self, n):
        """n suppliers live at once; level 1 is S0 itself. Each level n > 1 has its own 16 cities (shared out, 16/n each), so the
        setup merges do not pile ever more listings onto the same hotels (that made each level's merge slower than the last)."""
        if n == 1:
            return ["S0"]
        w = self.world(f"level{n}", f"Streamcity L{n}", self.worlds["main"].H, 10 + n, {2: -46.0, 4: -58.0, 8: -64.0}[n])
        codes = self.level_codes(n)
        new = [c for k, c in enumerate(codes) if self.add(c, w, ["db", "stream"], cities=[i for i in range(PARTITIONS) if i % n == k])]
        if new:
            log(f"setup: {n} suppliers {codes}")
            self.setup_s[f"level{n}"] = system.merge(new)
            self.partitions(w)
        return codes

    def big(self, H):
        w = self.world("big", "Streamcity B", H, 2, -52.0)
        if "SB" in self.sups:
            return w
        log(f"setup: big world, 16 cities x {H} hotels, suppliers QB and SB")
        self.add("QB", w, ["db"], noise=0.0)
        self.add("SB", w, ["db", "stream"])
        self.setup_s["big"] = system.merge(["QB", "SB"])
        self.partitions(w)
        return w

    def sc(self):
        if "SC" not in self.sups:
            log("setup: SC, the main cities through batch and stream")
            self.add("SC", self.worlds["main"], ["db", "batch", "stream"])
            self.setup_s["sc"] = system.merge(["SC"])
        return "SC"

    def only(self, codes):
        """Live feeds on for these codes only."""
        off = [c for c in self.live if c not in codes]
        on = [c for c in codes if c not in self.live]
        if off:
            system.enable(off, False)
        if on:
            system.enable(on, True)
        self.live = set(codes)
        busy = {}
        for c in codes:
            for i in self.sups[c].cities:
                p = self.partition(c, i)
                if p in busy and busy[p] != c:
                    raise RuntimeError(f"{c} and {busy[p]} share partition {p}: the delays could not be told apart")
                busy[p] = c


SESSION = Session()
