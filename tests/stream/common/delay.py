"""
From the samples to every change's delay, without asking the system anything more.

In one partition of supplier.stream, the messages of a measurement are exactly the test's own changes for that partition, in the
order of their numbers: only one live test supplier owns a partition at a time, the other suppliers are paused, and a test change
never moves a hotel or waits for one. The workers save "the next offset" of each partition with TBO's data, in the same
transaction (partition_state). So when the saved offset of partition p has gone k past where it was at the start, the first k
test changes of p are in TBO. The first sample that shows it gives the time it was saved (to within one sampling interval; the
middle of the interval is used). Delay = saved - made (the time the server released the change).

The same holds for the ingestor's step: the feed position it saves after Kafka has a group of changes tells when each change was in Kafka.
"""
import numpy as np

PARTITIONS = 16


def saved_bounds(t, offs, base, counts):
    """t: sample times (n); offs: n x 16 saved offsets; base: offsets at the start; counts: test messages per partition.
    Returns per partition (lo, hi): each message was saved after sample lo (-inf for the first) and by sample hi (nan: not by the last)."""
    t, offs = np.asarray(t, float), np.asarray(offs, float).reshape(len(t), PARTITIONS)
    out = []
    for p in range(PARTITIONS):
        n = counts[p]
        lo, hi = np.full(n, -np.inf), np.full(n, np.nan)
        if n and len(t):
            cum = np.maximum.accumulate(offs[:, p] - base[p])
            j = np.searchsorted(cum, np.arange(1, n + 1), side="left")
            ok = j < len(t)
            hi[ok] = t[j[ok]]
            lo[ok] = np.where(j[ok] > 0, t[np.maximum(j[ok] - 1, 0)], -np.inf)
        out.append((lo, hi))
    return out


def estimate(lo, hi, after):
    """The middle of what is known: saved after max(lo, after) and by hi. `after`: when the change was made (or reached Kafka)."""
    a = np.maximum(lo, after)
    return np.where(np.isnan(hi), np.nan, (a + hi) / 2)


def saved_times(t, offs, base, counts, every):
    """Saved times per partition, knowing nothing about when each was made (the middle of the sampling interval)."""
    return [np.where(np.isinf(lo), hi, np.maximum(lo, hi - every) + (hi - np.maximum(lo, hi - every)) / 2) for lo, hi in saved_bounds(t, offs, base, counts)]


def per_change(meta, t, offs, base, every):
    """meta: [(seq, partition, made_at)] of one topic's test changes, in seq order per partition.
    Returns (made, saved, counts) in meta's order; a saved time is the middle between the later of (the check before, made) and the
    check that first showed it saved."""
    counts = [0] * PARTITIONS
    idx = []
    for _, p, _ in meta:
        idx.append(counts[p])
        counts[p] += 1
    bounds = saved_bounds(t, offs, base, counts)
    made = np.array([m for _, _, m in meta], float)
    if not meta:
        return made, np.array([]), counts
    lo = np.array([bounds[p][0][k] for (_, p, _), k in zip(meta, idx)])
    hi = np.array([bounds[p][1][k] for (_, p, _), k in zip(meta, idx)])
    return made, estimate(lo, hi, made), counts


def in_kafka(seqs, t, positions, made=None):
    """seqs: change numbers; positions: the feed position at each sample; made: when each was made. The time each change reached Kafka
    (nan: not yet): the middle between the later of (the check before, made) and the check that first showed it."""
    t = np.asarray(t, float)
    if len(t) == 0:
        return np.full(len(seqs), np.nan)
    pos = np.maximum.accumulate(np.asarray(positions, float))
    j = np.searchsorted(pos, np.asarray(seqs, float), side="left")
    ok = j < len(t)
    hi, lo = np.full(len(seqs), np.nan), np.full(len(seqs), -np.inf)
    hi[ok] = t[j[ok]]
    lo[ok] = np.where(j[ok] > 0, t[np.maximum(j[ok] - 1, 0)], -np.inf)
    return estimate(lo, hi, np.full(len(seqs), -np.inf) if made is None else np.asarray(made, float))


def stats(delays):
    d = np.asarray(delays, float)
    d = d[~np.isnan(d)]
    if len(d) == 0:
        return dict(n=0)
    return dict(n=int(len(d)), median_s=round(float(np.median(d)), 4), p95_s=round(float(np.percentile(d, 95)), 4),
                p99_s=round(float(np.percentile(d, 99)), 4), worst_s=round(float(d.max()), 4), mean_s=round(float(d.mean()), 4))


def behind(t, meta, saved):
    """At each sample: changes made but not yet saved, and how old the oldest of those is (s).
    Within one partition both the made and the saved times follow the message order, so the oldest unsaved change of a partition is
    simply its first unsaved message."""
    t = np.asarray(t, float)
    made_p, saved_p = [[] for _ in range(PARTITIONS)], [[] for _ in range(PARTITIONS)]
    for (_, p, m), sv in zip(meta, saved):
        made_p[p].append(m)
        saved_p[p].append(np.inf if np.isnan(sv) else sv)
    n_behind = np.zeros(len(t), int)
    oldest = np.zeros(len(t))
    for p in range(PARTITIONS):
        if not made_p[p]:
            continue
        m, sv = np.asarray(made_p[p]), np.maximum.accumulate(np.asarray(saved_p[p]))
        k_made = np.searchsorted(m, t, side="right")
        k_saved = np.minimum(np.searchsorted(sv, t, side="right"), k_made)
        n_behind += k_made - k_saved
        has = k_saved < k_made
        age = np.where(has, t - m[np.minimum(k_saved, len(m) - 1)], 0.0)
        oldest = np.maximum(oldest, age)
    return n_behind.tolist(), oldest.round(3).tolist()


def keeps_up(made, saved, t_start, t_end, end_backlog_s):
    """It keeps up if the changes made in the last third of the release are not slower (95%) than those of the first third by more than
    half again plus 0.5 s, and the oldest unsaved change at the end of the release is at most 3 s old."""
    third = (t_end - t_start) / 3
    d = saved - made
    first = d[(made >= t_start) & (made < t_start + third)]
    last = d[(made >= t_end - third) & (made <= t_end)]
    if len(first) == 0 or len(last) == 0:
        return None
    p = lambda x: float(np.percentile(np.where(np.isnan(x), np.inf, x), 95))
    return bool(p(last) <= 1.5 * p(first) + 0.5 and end_backlog_s <= 3.0)


def resent(final_offs, base, counts):
    """Messages in Kafka beyond the test's own changes: changes the ingestor sent twice (after a dropped connection or a restart)."""
    return int(sum(max(0, f - b - n) for f, b, n in zip(final_offs, base, counts)))


def smooth_rate(t, cumulative, window=1.0):
    """Changes per second over the last `window` seconds, at each sample."""
    t, c = np.asarray(t, float), np.asarray(cumulative, float)
    j = np.searchsorted(t, t - window, side="left")
    dt = np.maximum(t - t[j], 1e-9)
    return np.where(t - t[j] > 0, (c - c[j]) / dt, 0.0).round(1).tolist()
