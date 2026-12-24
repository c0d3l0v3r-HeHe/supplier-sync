"""
What the tests watch while a measurement runs, in two threads, so that watching costs (almost) nothing:

  Sampler  every 100 ms (or 1 s): ONE small query on its own psycopg connection: how far each partition is saved in TBO (partition_state)
           and how far the ingestor has sent each test feed to Kafka (feed_position). Its own CPU time is recorded.
  Usage    every 2 s: CPU seconds and memory of the containers, read from their cgroup files (no process started), and the ingestor's
           /status (feed state).
"""
import threading
import time

import psycopg

from . import system
from .system import PARTITIONS

Q_OFFSETS = "SELECT partition, offsets[1], offsets[2] FROM partition_state"
Q_FEEDS = "SELECT supplier, kind, position FROM feed_position WHERE supplier = ANY(%s)"


class Sampler(threading.Thread):
    def __init__(self, codes, every=0.1):
        super().__init__(daemon=True)
        self.codes, self.every = list(codes), every
        self.t, self.stream, self.batch, self.feeds = [], [], [], []
        self.stop_at, self.cpu_s, self.errors = None, 0.0, 0
        self.halt = threading.Event()

    def run(self):
        c = psycopg.connect(system.DB_URL, autocommit=True, connect_timeout=5)
        cpu0 = time.thread_time()
        nxt = time.time()
        try:
            while not self.halt.is_set():
                try:
                    st, ba = [0] * PARTITIONS, [0] * PARTITIONS
                    for p, s, b in c.execute(Q_OFFSETS):
                        if 0 <= p < PARTITIONS:
                            st[p], ba[p] = int(s), int(b)
                    fp = {f"{s}/{k}": int(p) for s, k, p in c.execute(Q_FEEDS, (self.codes,))}
                    self.t.append(time.time())
                    self.stream.append(st)
                    self.batch.append(ba)
                    self.feeds.append(fp)
                except psycopg.Error:
                    self.errors += 1                 # e.g. the database restarting; the next sample reconnects
                    try:
                        c.close()
                    except Exception:
                        pass
                    time.sleep(0.5)
                    try:
                        c = psycopg.connect(system.DB_URL, autocommit=True, connect_timeout=5)
                    except psycopg.Error:
                        pass
                nxt += self.every
                self.halt.wait(max(0.0, nxt - time.time()))
        finally:
            self.cpu_s = time.thread_time() - cpu0
            c.close()

    def stop(self):
        self.halt.set()
        self.join(10)
        return self


class Usage(threading.Thread):
    SERVICES = ("ingestor", "worker", "tbo-db", "kafka", "search")

    def __init__(self, every=2.0):
        super().__init__(daemon=True)
        self.every = every
        self.ids = {s: system.container_ids(s) for s in self.SERVICES}
        self.rows, self.status = [], []
        self.halt = threading.Event()

    def sample(self):
        now = time.time()
        cpu = {s: [system.cpu_s(c) for c in ids] for s, ids in self.ids.items()}
        mem = {s: [system.mem(c) for c in ids] for s, ids in self.ids.items()}
        self.rows.append(dict(t=now, cpu=cpu, mem=mem))

    def run(self):
        self.sample()
        while not self.halt.wait(self.every):
            self.sample()
            try:
                s = system.ingestor_status()
                self.status.append(dict(t=time.time(), feeds=[dict(supplier=f["supplier"], kind=f["kind"], status=f["status"], per_sec=f.get("per_sec"))
                                                              for f in s["feeds"]]))
            except (OSError, KeyError):
                self.status.append(dict(t=time.time(), feeds=None))      # the ingestor is restarting, or answered without its feeds

    def stop(self):
        self.halt.set()
        self.join(10)
        self.sample()
        return self

    def summary(self, t_from, t_to):
        """Per service: CPU in % of one core between t_from and t_to (summed over its containers), and the highest memory seen (MB)."""
        rows = [r for r in self.rows if t_from - self.every <= r["t"] <= t_to + self.every] or self.rows
        a, b = rows[0], rows[-1]
        span = max(1e-6, b["t"] - a["t"])
        out = {}
        for s in self.SERVICES:
            per_c = []                                  # CPU seconds per container, summed interval by interval: a restarted
            for k in range(len(a["cpu"][s])):           # container's counter starts again from 0, which then counts as its use
                tot = 0.0
                for r0, r1 in zip(rows, rows[1:]):
                    x, y = r0["cpu"][s][k], r1["cpu"][s][k]
                    if x is not None and y is not None:
                        tot += y - x if y >= x else y
                per_c.append(tot)
            used = per_c
            per = [round(100 * u / span, 1) for u in per_c]
            peak = max((m for r in rows for m in r["mem"][s] if m), default=0)
            out[s.replace("-", "_")] = dict(cpu_pct=round(100 * sum(used) / span, 1), per_container_pct=per,
                                            mem_peak_mb=round(peak / 2 ** 20, 1), containers=len(self.ids[s]))
        out["busy_cores"] = round(sum(v["cpu_pct"] for v in out.values()) / 100, 2)     # 1.0 = one hardware thread kept busy (16 here)
        return out

    def series(self, service):
        """CPU % of one core of a service, per 2 s interval: [(t, pct)]."""
        out = []
        for a, b in zip(self.rows, self.rows[1:]):
            used = [max(0.0, y - x) for x, y in zip(a["cpu"][service], b["cpu"][service]) if x is not None and y is not None]
            out.append((round(b["t"], 3), round(100 * sum(used) / max(1e-6, b["t"] - a["t"]), 1)))
        return out
