"""
How far behind TBO is, worked out without changing the system. Pure functions: unit-checked in check_offline.py.

Every change of a segment goes to one partition (its hotel's city). The ingestor publishes them in seq order, so in each partition of
supplier.batch they sit in the same order as in the segment. A worker saves a batch of messages and the partition's next offset in
one transaction (partition_state.offsets[2]). So: saved in partition p = offset now - offset before the segment, and the first
unsaved change of p is the next one in p's list. Its made_at (known from the segment's schedule) gives the delay.
"""
BATCH_EVERY = 5.0      # the ingestor asks a caught-up batch feed again after this many seconds: a floor under the delay


class Tracker:
    """parts: the partition of change k of the segment (k = 0..n-1), t0 and rate (None = a backlog: all made at t0)."""

    def __init__(self, parts, t0, rate, start):
        self.n, self.t0, self.rate, self.start = len(parts), t0, rate, dict(start)
        self.order = {}
        for k, p in enumerate(parts):
            self.order.setdefault(p, []).append(k)

    def made_at(self, k):
        return self.t0 if not self.rate else self.t0 + k / self.rate

    def released(self, now):
        if now < self.t0:
            return 0
        return self.n if not self.rate else min(self.n, int((now - self.t0) * self.rate) + 1)

    def saved(self, offsets):
        """offsets: {partition: next offset}. Per partition, how many of this segment's changes are saved."""
        return {p: max(0, min(len(ks), offsets.get(p, self.start.get(p, 0)) - self.start.get(p, 0))) for p, ks in self.order.items()}

    def at(self, now, offsets):
        """(changes made, changes saved, changes behind, seconds behind) at time now."""
        made, saved = self.released(now), self.saved(offsets)
        oldest = None
        for p, ks in self.order.items():
            i = saved[p]
            if i < len(ks) and ks[i] < made:
                t = self.made_at(ks[i])
                oldest = t if oldest is None else min(oldest, t)
        total = sum(saved.values())
        return made, total, max(0, made - total), 0.0 if oldest is None else max(0.0, now - oldest)

    def done(self, offsets):
        return sum(self.saved(offsets).values()) >= self.n


def window_rate(ts, counts, n, lo=0.1, hi=0.9):
    """Changes per second between the moments 10% and 90% of n were done (start-up and tail left out). None if not reached."""
    def when(target):
        for (t0, c0), (t1, c1) in zip(zip(ts, counts), zip(ts[1:], counts[1:])):
            if c0 < target <= c1:
                return t0 + (t1 - t0) * (target - c0) / max(c1 - c0, 1e-9)
            if c0 >= target:
                return t0
        return None
    a, b = when(lo * n), when(hi * n)
    if a is None or b is None or b <= a:
        return None
    return (hi - lo) * n / (b - a)


def slope(xs, ys):
    """Least-squares slope; 0 with fewer than 3 points."""
    if len(xs) < 3:
        return 0.0
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    d = sum((x - mx) ** 2 for x in xs)
    return 0.0 if d == 0 else sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / d


def growing(ts, behind_s, t_from, t_to):
    """Does the delay keep growing? The delay saws up and down with the 5 s poll, so look at the lowest point of every 5 s window:
    kept up with, those lows stay put; falling behind, they rise. Growing = lows rising by more than 0.05 s per second and the last
    low above 2 s. Returns (growing, rise of the lows in s per s)."""
    lows = []
    t = t_from
    while t + BATCH_EVERY <= t_to + 1e-9:
        xs = [s for x, s in zip(ts, behind_s) if t <= x < t + BATCH_EVERY]
        if xs:
            lows.append((t + BATCH_EVERY / 2, min(xs)))
        t += BATCH_EVERY
    if len(lows) < 3:
        return False, 0.0
    k = slope([a for a, _ in lows], [b for _, b in lows])
    return bool(k > 0.05 and lows[-1][1] > 2.0), round(k, 3)


def percentile(xs, q):
    xs = sorted(xs)
    if not xs:
        return None
    i = (len(xs) - 1) * q
    lo = int(i)
    return xs[lo] + (xs[min(lo + 1, len(xs) - 1)] - xs[lo]) * (i - lo)


def verdict(ingestor_per_s, workers_per_s, ingestor_cpu, margin=0.9, cpu_bound=85.0):
    """Is the one ingestor the bottleneck, and if so, is it busy (CPU) or waiting? ingestor_cpu: % of one core while it read the backlog."""
    if ingestor_per_s is None or workers_per_s is None:
        return dict(verdict="unknown", why="a ceiling was not measured")
    if ingestor_per_s >= margin * workers_per_s:
        return dict(verdict="not the bottleneck", why=f"the ingestor moves {ingestor_per_s:,.0f}/s, 16 workers save {workers_per_s:,.0f}/s")
    kind = "CPU-bound" if (ingestor_cpu or 0) >= cpu_bound else "waiting-bound"
    return dict(verdict=f"bottleneck, {kind}", why=f"the ingestor moves {ingestor_per_s:,.0f}/s, below the workers' {workers_per_s:,.0f}/s; "
                f"it used {ingestor_cpu or 0:.0f}% of one core (CPU-bound from {cpu_bound:.0f}%)")


def says(v):
    """The verdict as a sentence."""
    w = v["verdict"]
    head = {"not the bottleneck": "The ingestor is not the bottleneck", "unknown": "No verdict"}.get(w) or f"The ingestor is the bottleneck ({w.split(', ')[1]})"
    why = v.get("why", "")
    return f"{head}: {why}." if why else head + "."
