"""
One measurement: some test suppliers release planned changes at planned times; the test watches TBO catch up, then checks TBO.

spec = dict(
  workers=16, every=0.1,                    # workers; sampling interval (s)
  parts=[dict(code="S0", n=..., at=[...],   # changes of each live supplier and when each is released (s after the start)
              hotel_share=0.2, cities=None)],  # share of hotel changes; the cities its changes go to (None: all of its cities)
  drops=[...], half=False,                  # stream connections dropped at these seconds (half: in the middle of an event)
  restart_at=None,                          # the ingestor restarted at this second
  cap_s=None,                               # how long after the last release it may take to catch up before the measurement stops
  exact=False)                              # also read each offer's saved time (offer.updated_at) for the exact delay of price changes

Returns the numbers and the (thinned) time series. If TBO had not caught up by the cap, the rest is drained with 16 workers after
the measurement, so the next one starts from a caught-up system; the numbers say it did not keep up.
"""
import time

import numpy as np

from . import check, delay, gen, system
from .sampler import Sampler, Usage
from .session import SESSION
from .system import PARTITIONS, log

TOPIC_INDEX = {"stream": 0, "batch": 1}
MAX_SERIES = 600


def thin(xs, n=MAX_SERIES):
    if len(xs) <= n:
        return list(xs)
    step = len(xs) / n
    return [xs[int(i * step)] for i in range(n)] + [xs[-1]]


def caught_up(smp, base, counts, last_seq, topics):
    if not smp.t:
        return False
    st, ba, fp = smp.stream[-1], smp.batch[-1], smp.feeds[-1]
    offs = {"stream": st, "batch": ba}
    for k in topics:
        if any(offs[k][p] - base[k][p] < counts[k][p] for p in range(PARTITIONS)):
            return False
    return all(fp.get(f"{code}/{k}", -1) >= seq for (code, k), seq in last_seq.items())


def settle(timeout=600):
    """Nothing left in flight from before: the saved offsets stop moving for 2 s (used between measurements)."""
    last, since = None, time.time()
    end = time.time() + timeout
    while time.time() < end:
        o = system.offsets()
        if o != last:
            last, since = o, time.time()
        elif time.time() - since >= 2.0:
            return o
        time.sleep(0.25)
    raise TimeoutError("the saved offsets kept moving")


def run(spec):
    S = SESSION
    codes = [p["code"] for p in spec["parts"]]
    S.only(codes)
    scale_s = system.scale(spec.get("workers", 16))
    settle()
    base_st, base_ba = system.offsets()
    base = {"stream": base_st, "batch": base_ba}
    saves0 = system.feed_saves()
    every = spec.get("every", 0.1)

    # the changes, made on the host, copied into the container
    plan, files = {}, {}
    for part in spec["parts"]:
        sup = S.sups[part["code"]]
        ch = sup.changes(len(part["at"]), part.get("hotel_share", 0.2), part.get("cities"))
        files[part["code"]] = system.put(f"load_{part['code']}_{ch[0][0]}.ndjson", gen.lines(ch, part["at"]))
        system.ctl("/ctl/load", dict(code=part["code"], file=files[part["code"]]))
        plan[part["code"]] = (ch, part["at"])
    topics = sorted({k for c in codes for k in S.feeds[c]})
    meta = {k: [] for k in topics}
    counts = {k: [0] * PARTITIONS for k in ("stream", "batch")}
    last_seq = {}
    seqs = {}

    usage = Usage()
    usage.start()
    smp = Sampler(codes, every)
    smp.start()
    time.sleep(0.3)
    t0 = time.time() + 1.5                                    # every supplier starts at the same t0, in one request
    system.ctl("/ctl/start", dict(codes=list(plan), t0=t0, drops=[t0 + d for d in spec.get("drops", [])], half=spec.get("half", False)))
    if time.time() > t0:
        log(f"   warning: the start request took {time.time() - t0 + 1.5:.1f} s; the first changes were released late")
    for code, (ch, at) in plan.items():
        for k in S.feeds[code]:
            for (seq, c, _, _), a in zip(ch, at):
                p = S.partition(code, c)
                meta[k].append((seq, p, t0 + a))
                counts[k][p] += 1
            last_seq[(code, k)] = ch[-1][0]
        seqs[code] = [s for s, *_ in ch]
    rel_end = t0 + max(max(at) for _, at in plan.values())
    n_all = sum(len(ch) for ch, _ in plan.values())

    restart = None
    if spec.get("restart_at") is not None:
        time.sleep(max(0.0, t0 + spec["restart_at"] - time.time()))
        before = system.ctl("/ctl/state")
        r0 = time.time()
        system.restart_ingestor()
        for code in plan:                                      # the server started again: same changes, same times
            system.ctl("/ctl/load", dict(code=code, file=files[code]))
        system.ctl("/ctl/start", dict(codes=list(plan), t0=t0, drops=[], half=False))
        restart = dict(at_s=round(r0 - t0, 2), took_s=round(time.time() - r0, 2), server_before=before)

    cap = spec.get("cap_s") or max(20.0, 0.5 * (rel_end - t0))
    deadline = rel_end + cap
    while time.time() < deadline:
        if time.time() > rel_end and caught_up(smp, base, counts, last_seq, topics):
            break
        time.sleep(0.25)
    caught = caught_up(smp, base, counts, last_seq, topics)
    t_stop = time.time()
    time.sleep(0.3)
    smp.stop()
    usage.stop()
    server = system.ctl("/ctl/state")

    drained_s = None
    if not caught:                                             # finish the backlog before the next measurement, with every worker
        d0 = time.time()
        log(f"   not caught up {cap:.0f} s after the last change: draining with 16 workers")
        system.scale(16)
        system.wait(lambda: all(o >= b + n for k in topics for o, b, n in zip(system.offsets()[TOPIC_INDEX[k]], base[k], counts[k])),
                    1800, 1.0, "the backlog to drain")
        drained_s = round(time.time() - d0, 1)
    time.sleep(1.5)                                            # PostgreSQL's statistics are written about once a second
    saves1 = system.feed_saves()

    # ---- every change: when it was made, in Kafka, saved
    t = np.asarray(smp.t)
    first = {}
    out_topics = {}
    for k in topics:
        offs = np.asarray(smp.stream if k == "stream" else smp.batch, float)
        made, saved, cnt = delay.per_change(meta[k], t, offs, base[k], every)
        out_topics[k] = dict(saved=saved, made=made, counts=cnt)
        first[k] = saved
    made = out_topics[topics[0]]["made"]
    saved = np.fmin.reduce([first[k] for k in topics]) if len(topics) > 1 else first[topics[0]]
    meta0 = meta[topics[0]]
    kafka_t = np.full(len(meta0), np.nan)
    i = 0
    for code, (ch, at) in plan.items():
        k = S.feeds[code][0] if "stream" not in S.feeds[code] else "stream"
        pos = [f.get(f"{code}/{k}", 0) for f in smp.feeds]
        kafka_t[i:i + len(ch)] = delay.in_kafka([s for s, *_ in ch], t, pos, made[i:i + len(ch)])
        i += len(ch)
    kafka_t = np.fmin(kafka_t, saved)                         # a change is in Kafka no later than it is saved
    d = saved - made
    behind_n, behind_s = delay.behind(t, meta0, saved)
    release_end_backlog = float(np.interp(rel_end, t, behind_s)) if len(t) else None
    n_saved_rel = int(np.sum(saved <= rel_end))
    final_offs = {k: (smp.stream if k == "stream" else smp.batch)[-1] for k in topics}
    m = dict(
        changes=n_all, suppliers=codes, workers=spec.get("workers", 16), every_s=every, scale_s=scale_s, t0=round(t0, 3),
        release_s=round(rel_end - t0, 2), planned_rate=round(n_all / max(1e-9, rel_end - t0), 1) if rel_end > t0 else None,
        caught_up=caught, catch_up_s=round(float(np.nanmax(saved)) - rel_end, 2) if caught and len(saved) else None,
        measured_s=round(t_stop - t0, 2), drained_after_s=drained_s,
        delay=delay.stats(d), delay_to_kafka=delay.stats(kafka_t - made), delay_kafka_to_tbo=delay.stats(saved - kafka_t),
        delay_quantiles=[round(float(x), 4) for x in np.nanpercentile(d, np.arange(0, 101))] if np.any(~np.isnan(d)) else [],
        keeps_up=delay.keeps_up(made, saved, t0, rel_end, release_end_backlog or 0.0),
        backlog_at_release_end_s=round(release_end_backlog, 3) if release_end_backlog is not None else None,
        most_behind_changes=int(max(behind_n, default=0)), most_behind_s=round(max(behind_s, default=0.0), 3),
        saved_per_s_during_release=round(n_saved_rel / max(1e-9, rel_end - t0), 1),
        saved_per_s=round(len(saved) / max(1e-9, float(np.nanmax(saved)) - t0), 1) if np.any(~np.isnan(saved)) else None,
        not_saved=int(np.sum(np.isnan(saved))),
        group_size=round(sum(len(ch) * len(S.feeds[c]) for c, (ch, _) in plan.items()) / max(1, saves1 - saves0), 2) if saves0 is not None and saves1 else None,
        feed_saves=(saves1 - saves0) if saves0 is not None and saves1 is not None else None,
        resent={k: delay.resent(final_offs[k], base[k], out_topics[k]["counts"]) for k in topics},
        usage=usage.summary(t0, t_stop),
        sampler=dict(samples=len(smp.t), cpu_s=round(smp.cpu_s, 3), cpu_pct_of_core=round(100 * smp.cpu_s / max(1e-9, t_stop - t0), 2),
                     errors=smp.errors),
        server=dict(cpu_s=server.get("cpu_s"), connections={c: server["suppliers"].get(c, {}).get("connections", []) for c in codes}),
        restart=restart,
        series=dict(
            t=thin([round(x - t0, 3) for x in smp.t]), behind=thin(behind_n), oldest_s=thin(behind_s),
            saved_per_s=thin(delay.smooth_rate(t, np.searchsorted(np.sort(np.where(np.isnan(saved), np.inf, saved)), t, side="right"))),
            made_per_s=thin(delay.smooth_rate(t, np.searchsorted(np.sort(made), t, side="right"))),
            ingestor_cpu=[(round(a - t0, 2), b) for a, b in usage.series("ingestor")],
            workers_cpu=[(round(a - t0, 2), b) for a, b in usage.series("worker")],
            in_ingestor=_in_ingestor(server, codes, smp, S, t0)),
    )
    if len(topics) > 1:
        m["per_topic"] = {k: dict(delay=delay.stats(out_topics[k]["saved"] - out_topics[k]["made"])) for k in topics}
    if spec.get("exact"):
        m["exact"] = exact(plan, t0, saved, out_topics, topics)
    m["correct"] = check.compare([S.sups[c] for c in codes])
    for code, (ch, _) in plan.items():
        system.ctl("/ctl/trim", dict(code=code, upto=ch[-1][0]))
    system.inside("rm", "-f", *files.values(), check=False)
    return m


def _in_ingestor(server, codes, smp, S, t0):
    """Changes the server had sent on the stream but the ingestor had not yet put into Kafka (its queue, its current group and the
    network buffers): [(s, changes)], from the server's record of what it sent and the sampled feed positions."""
    out = []
    t = np.asarray(smp.t)
    for code in codes:
        if "stream" not in S.feeds[code]:
            continue
        sent = sorted(x for c in server["suppliers"].get(code, {}).get("connections", []) for x in c.get("sent_at", []))
        if not sent or not len(t):
            continue
        pos = np.maximum.accumulate(np.asarray([f.get(f"{code}/stream", 0) for f in smp.feeds], float))
        st, sv = np.asarray([a for a, _ in sent]), np.maximum.accumulate(np.asarray([b for _, b in sent], float))
        for ti, pi in zip(t, pos):
            j = np.searchsorted(st, ti, side="right") - 1
            if j >= 0:
                out.append((round(float(ti - t0), 3), int(max(0, sv[j] - pi))))
    return thin(out)


def exact(plan, t0, saved, out_topics, topics):
    """Price changes whose offer was changed only once in this measurement: TBO's own saved time of the offer (offer.updated_at, the
    start of the worker's transaction) against the sampled one. Also tells, for a change that came twice (batch and stream), which
    copy was saved: the second must not be."""
    want = {}
    i = 0
    for code, (ch, at) in plan.items():
        for (seq, _, kind, e), a in zip(ch, at):
            if kind == "rate":
                want.setdefault(e["offer_id"], []).append((e["version"], t0 + a, i))
            i += 1
    once = {o: v[0] for o, v in want.items() if len(v) == 1}
    rows = system.DB.q("SELECT offer_id, version, extract(epoch FROM updated_at) FROM offer WHERE offer_id = ANY(%s)", (list(once),))
    diff, d_exact, which = [], [], {"first copy": 0, "second copy": 0, "unclear": 0}
    for oid, v, ts in rows:
        ver, made, idx = once[oid]
        if v != ver:
            continue
        ts = float(ts)
        d_exact.append(ts - made)
        if not np.isnan(saved[idx]):
            diff.append(saved[idx] - ts)
        if len(topics) > 1:
            a, b = (out_topics[k]["saved"][idx] for k in topics)
            if np.isnan(a) or np.isnan(b):
                which["unclear"] += 1
                continue
            lo, hi = min(a, b), max(a, b)
            which["first copy" if abs(ts - lo) <= abs(ts - hi) or hi - lo < 0.3 else "second copy"] += 1
    out = dict(n=len(d_exact), delay=delay.stats(d_exact), sampled_minus_exact=delay.stats(diff))
    if len(topics) > 1:
        out["saved_copy"] = which
    return out
