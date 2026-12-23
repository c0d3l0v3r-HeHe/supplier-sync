"""
One test session: the system reset once, the load suppliers merged, then segments of LA's changes, each measured.

A segment = n changes from LA's batch API, all made at once (a backlog) or at a set rate. Times, all on the host clock:
  t0          the changes are made (backlog) or start being made (rate)
  first_read  the ingestor's first request that got one of them (recorded by the load suppliers' server)
  ingested    the ingestor saved the feed position after the last of them (feed_position.updated_at: after Kafka has them)
  saved       the workers saved the last of them (the latest partition_state.updated_at among the partitions they went to)
"""
import json
import time

from . import system as S
from .delay import BATCH_EVERY, Tracker, percentile
from .gen import World, digest
from .results import thin
from .sampler import Sampler

SPEC = dict(seed=7, per_city=250, overlap=0.7)


class Session:
    def __init__(self, spec=None, force=False):
        self.spec, self.force = dict(SPEC, **(spec or {})), force
        self.world, self.part, self.seed, self.ready = None, {}, 1000, False
        self.setup_s = None

    # ------------------------------------------------------------ once
    def setup(self, workers=S.DEFAULT_WORKERS):
        t = time.time()
        S.check_ready(self.force)
        S.simulators("pause")
        S.full_reset(workers)
        S.log("load suppliers: server in the ingestor container, LA and LB registered and merged")
        self.world = World(self.spec["seed"], self.spec["per_city"], self.spec["overlap"])
        S.start_server(self.spec)
        S.register()
        self.merge_s = dict(LA=S.merge("LA"), LB=S.merge("LB"))
        S.settled(0)
        rows = S.DB.query("SELECT name, city_id FROM city WHERE name LIKE 'Batchcity %'")
        names = {n: int(c) % S.PARTITIONS for n, c in rows}
        self.part = {i: names[f"Batchcity {i + 1:02d}"] for i in range(16)}
        self.partitions_used = len(set(self.part.values()))
        if self.partitions_used < 16:
            S.log(f"  note: the 16 test cities are on {self.partitions_used} partitions only")
        self.ready, self.setup_s = True, round(time.time() - t, 1)
        S.log(f"  set up in {self.setup_s} s: {len(self.world.la)} LA hotels, {sum(h['supplier'] == 'LB' for h in self.world.hotels.values())} LB hotels, "
              f"{len(self.world.offers)} offers, merges {self.merge_s}")
        return self

    def save_state(self):
        """What correct.py needs to make the suppliers' data again on its own: the spec and every segment, in order."""
        S.RESULTS.mkdir(parents=True, exist_ok=True)
        (S.RESULTS / "state.json").write_text(json.dumps(dict(spec=self.spec, segments=self.world.segments, part=self.part)))

    def wait_saved(self, smp, timeout=900, since=None):
        """After the workers were stopped: until they have saved the last segment. Series of saved from `since` (default now)."""
        tr, t = self.last["tracker"], since or time.time()
        end = t + timeout
        if S.DEADLINE["at"]:
            end = min(end, max(S.DEADLINE["at"], t + 60))
        while time.time() < end and not ((x := last_row(smp, t)) and tr.done(x["offsets"])):
            time.sleep(0.25)
        rows = [x for x in smp.rows if "offsets" in x and x["t"] >= t - 1]
        series = [dict(t=round(x["t"] - t, 3), saved=tr.at(x["t"], x["offsets"])[1]) for x in rows]
        ok = bool(rows) and tr.done(rows[-1]["offsets"])
        touched = sorted(set(self.last["parts"]))
        saved_at = S.DB.query(f"SELECT max(extract(epoch FROM updated_at)) FROM partition_state WHERE partition IN ({','.join(map(str, touched))})")[0][0]
        return dict(ok=ok, wall_s=round(time.time() - t, 3), saved_s=None if saved_at is None else round(float(saved_at) - t, 3), series=thin(series, 1200)), t

    def info(self):
        return dict(spec=self.spec, setup_s=self.setup_s, merge_s=getattr(self, "merge_s", None), partitions_used=getattr(self, "partitions_used", None),
                    la_hotels=len(self.world.la), offers=len(self.world.offers))

    # ------------------------------------------------------------ one measurement
    def segment(self, n, mix="normal", rate=None, timeout=900, label="", until_ingested=False, sampler=None, keep=600):
        """Make n changes, wait until the workers saved them all (or, with until_ingested, until the ingestor has read them all)."""
        self.seed += 1
        seg = dict(seed=self.seed, n=int(n), mix=mix, rate=rate)
        start, fp0 = S.offsets(), S.feed_position()[0]
        own = sampler is None
        smp = sampler or Sampler().__enter__()
        try:
            r = S.control("/control/segment", seg, timeout=600)
            items = self.world.apply(seg)
            if r["first"] != items[0][0] or digest(items) != r["digest"]:
                raise SystemExit("the host and the load suppliers' server made different changes (gen.py differs?)")
            parts = [self.part[self.world.city_of(e)] for _, e in items]
            hotel_share = round(sum(e["kind"] == "upsert" for _, e in items) / len(items), 4)
            tr = Tracker(parts, r["t0"], rate, start)
            end = time.time() + timeout + (n / rate if rate else 0)
            if S.DEADLINE["at"]:
                end = min(end, max(S.DEADLINE["at"], time.time() + 60))
            self.last = dict(tracker=tr, t0=r["t0"], fp0=fp0, n=n, parts=parts)
            self.save_state()
            done = lambda row: (row["feed"] - fp0 >= n) if until_ingested else tr.done(row["offsets"])
            while time.time() < end and not ((x := last_row(smp, r["t0"])) and done(x)):
                time.sleep(0.25)
            t_end = time.time()
            timed_out = not ((x := last_row(smp, r["t0"])) and done(x))
        finally:
            if own:
                smp.__exit__(None, None, None)
        st = next((s for s in S.control("/control/status")["segments"] if s["first"] == r["first"]), {})
        pos, ing_at = S.feed_position()
        touched = sorted(set(parts))
        saved_at = S.DB.query(f"SELECT max(extract(epoch FROM updated_at)) FROM partition_state WHERE partition IN ({','.join(map(str, touched))})")[0][0]
        rows = [x for x in smp.rows if "offsets" in x and x["t"] >= r["t0"] - 1]
        series = []
        for x in rows:
            made, saved, behind, behind_s = tr.at(x["t"], x["offsets"])
            series.append(dict(t=round(x["t"] - r["t0"], 3), made=made, saved=saved, behind=behind, behind_s=round(behind_s, 3), ingested=max(0, x["feed"] - fp0)))
        t0 = r["t0"]
        first_read = st.get("first_served_at")
        out = dict(label=label, n=n, mix=mix, hotel_share_actual=hotel_share, rate=rate, seed=self.seed, first_seq=r["first"], gen_s=r.get("gen_s"), timed_out=timed_out,
                   first_read_s=None if first_read is None else round(first_read - t0, 3),
                   ingested_s=round(ing_at - t0, 3) if pos - fp0 >= n else None,
                   saved_s=None if timed_out or saved_at is None else round(float(saved_at) - t0, 3),
                   wall_s=round(t_end - t0, 3), partitions=len(touched), sampler_cpu_s=smp.cpu_s if own else None, series=thin(series, keep))
        if first_read is not None and out["saved_s"] is not None:
            out["clear_s"] = round(out["saved_s"] - out["first_read_s"], 3)                  # from the ingestor's first read to the last save
            out["per_s"] = round(n / max(out["clear_s"], 1e-6), 1)
        if out["ingested_s"] is not None and first_read is not None:
            out["ingest_s"] = round(out["ingested_s"] - out["first_read_s"], 3)
        if own:                                                    # over the busy part: first read to last save, or the rate's duration
            a = t0 + (out["first_read_s"] or 0) if not rate else t0
            b = t0 + (out["saved_s"] or out["wall_s"]) if not rate else t0 + n / rate
            if b - a < 1.0:
                a, b = a - 0.5, b + 0.5
            out["usage"] = usage_summary(smp, a, b)
        return out


def last_row(smp, after):
    for x in reversed(smp.rows[-5:]):
        if "offsets" in x and x["t"] > after:
            return x
    return None


def usage_summary(smp, t_from, t_to):
    """Mean CPU (% of one core) of each part over a window, and busy cores: 100% = one hardware thread kept busy (16 on the test machine)."""
    keys = ("workers_pct", "ingestor_pct", "ingestor_container_pct", "supplier_pct", "tbo_db_pct", "kafka_pct")
    u = {k.replace("_pct", "_cpu_mean_pct"): smp.mean(k, t_from, t_to) for k in keys}
    parts = [u[k] for k in ("workers_cpu_mean_pct", "ingestor_container_cpu_mean_pct", "tbo_db_cpu_mean_pct", "kafka_cpu_mean_pct") if u[k] is not None]
    return dict(**u, busy_cores=round(sum(parts) / 100, 2) if parts else None,
                workers_cores=None if u["workers_cpu_mean_pct"] is None else round(u["workers_cpu_mean_pct"] / 100, 2),
                ingestor_cpu_peak_pct=smp.peak("ingestor_pct", t_from, t_to), supplier_cpu_peak_pct=smp.peak("supplier_pct", t_from, t_to),
                workers_mem_peak_mb=smp.peak("workers_mem_mb", t_from, t_to), worker_mem_peak_mb=smp.peak("workers_mem_max_mb", t_from, t_to))


def steady(series, t_from, t_to):
    """Delay over a window (seconds after t0): median, 95% and worst, in seconds and in changes."""
    s = [x["behind_s"] for x in series if t_from <= x["t"] <= t_to]
    c = [x["behind"] for x in series if t_from <= x["t"] <= t_to]
    if not s:
        return {}
    return dict(median_s=round(percentile(s, 0.5), 2), p95_s=round(percentile(s, 0.95), 2), worst_s=round(max(s), 2),
                median_changes=round(percentile(c, 0.5)), p95_changes=round(percentile(c, 0.95)), worst_changes=max(c), floor_s=BATCH_EVERY)
