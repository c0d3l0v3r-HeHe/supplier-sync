"""
While a test runs: every 0.5 s one small query (the workers' saved offsets in supplier.batch and the ingestor's feed position) and
the CPU and memory of the parts, read from cgroup and /proc files (the ceiling test samples every 0.1 s). Nothing is started per sample. Its own CPU time is kept,
so the measuring cost is reported next to what it measured.
"""
import threading
import time

from . import system as S

Q = ("SELECT (SELECT position FROM feed_position WHERE supplier='LA' AND kind='batch'), "
     "(SELECT string_agg(partition || ':' || offsets[2], ',') FROM partition_state)")      # the one query per sample


class Sampler:
    def __init__(self, every=0.5, usage_every=0.5):
        self.every, self.usage_every = every, usage_every
        self.rows, self.usage, self.stop_ = [], [], threading.Event()
        self.db = S.Db()
        self.ids = {s: S.container_ids(s) for s in ("worker", "ingestor", "tbo-db", "kafka")}
        self.cg = {c: S.cgroup(c) for v in self.ids.values() for c in v}
        self.pids = dict(ingestor=S.host_pid("ingestor", "ingestor.py"), supplier=S.host_pid("ingestor", "server.py"))
        self.cpu_s, self.fresh = None, False

    def refresh(self):
        """After scaling: the worker containers are others now."""
        ids = {s: S.container_ids(s) for s in ("worker", "ingestor", "tbo-db", "kafka")}
        cg = {c: self.cg.get(c) or S.cgroup(c) for v in ids.values() for c in v}
        self.cg, self.ids, self.fresh = cg, ids, True

    def __enter__(self):
        self.t = threading.Thread(target=self.run, daemon=True)
        self.t.start()
        return self

    def __exit__(self, *a):
        self.stop_.set()
        self.t.join(10)
        self.db.close()

    def run(self):
        c0, nxt_usage, last = time.thread_time(), 0.0, None
        while not self.stop_.is_set():
            t = time.time()
            try:
                fp, offs = self.db.query(Q)[0]
                offs = {int(p): int(o) for p, _, o in (x.partition(":") for x in (offs or "").split(",") if x)}
                self.rows.append(dict(t=t, offsets=offs, feed=int(fp or 0)))
            except Exception as e:
                self.rows.append(dict(t=t, error=str(e)[:200]))
            if t >= nxt_usage:
                if self.fresh:
                    last, self.fresh = None, False
                now = self.read_usage(t)
                if last:
                    dt = now["t"] - last["t"]
                    pct = lambda k: None if now[k] is None or last[k] is None else round(100 * (now[k] - last[k]) / dt, 1)
                    self.usage.append(dict(t=now["t"], **{k + "_pct": pct(k) for k in now if k not in ("t", "workers_mem_mb", "workers_mem_max_mb")},
                                           workers_mem_mb=now["workers_mem_mb"], workers_mem_max_mb=now["workers_mem_max_mb"]))
                last, nxt_usage = now, t + self.usage_every
            self.stop_.wait(max(0.0, self.every - (time.time() - t)))
        self.cpu_s = round(time.thread_time() - c0, 3)

    def read_usage(self, t):
        cpu = lambda svc: _sum(S.cg_cpu(self.cg[c]) for c in self.ids[svc])
        mems = [S.cg_mem(self.cg[c]) or 0 for c in self.ids["worker"]]
        return dict(t=t, workers=cpu("worker"), ingestor_container=cpu("ingestor"), tbo_db=cpu("tbo-db"), kafka=cpu("kafka"),
                    ingestor=S.proc_cpu(self.pids["ingestor"]), supplier=S.proc_cpu(self.pids["supplier"]),
                    workers_mem_mb=round(sum(mems) / 2 ** 20, 1), workers_mem_max_mb=round(max(mems or [0]) / 2 ** 20, 1))

    # ------------------------------------------------------------ summaries
    def mean(self, key, t_from, t_to):
        xs = [u[key] for u in self.usage if t_from <= u["t"] <= t_to and u.get(key) is not None]
        return round(sum(xs) / len(xs), 1) if xs else None

    def peak(self, key, t_from, t_to):
        xs = [u[key] for u in self.usage if t_from <= u["t"] <= t_to and u.get(key) is not None]
        return max(xs) if xs else None


def _sum(xs):
    xs = list(xs)
    return None if not xs or any(x is None for x in xs) else sum(xs)
