"""
Test 9. The stream breaks.     python3 tests/stream/Reconnect/reconnect.py [--quick]

Supplier S0 streams 1,000 changes per second (the normal mix) to 16 workers. The test supplier cuts the connection three times, each
time in the middle of an event, and the ingestor's container is restarted once. The ingestor must reconnect each time from the last
change it had saved (Last-Event-ID), so: nothing lost (TBO equals the supplier at the end), nothing saved twice (evaluate.py's checks;
a change it reads again is ignored by the workers, so it shows only as a message sent twice). Measured: how long each reconnect took,
how many changes were read again, and the delays around the breaks.

Run last: the restart also restarts the test supplier's server (it lives in the ingestor's container); it is started again with the
same changes and the same times, so the changes made meanwhile wait for the ingestor like those of a real supplier.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "reconnect", HERE


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], rate=1000, step_s=20 if quick else 60, drops=[4, 8, 12] if quick else [10, 20, 30],
                restart_at=15 if quick else 45)


def prepare(p):
    SESSION.main(p["H"])


def measurements(p):
    yield steady_spec(f"{len(p['drops'])} cut connections and a restart", "S0", p["rate"], p["step_s"], drops=p["drops"], half=True,
                      restart_at=p["restart_at"], restart=True, cap_s=60.0)


def gaps(conns, t0):
    """Each closed connection and how long until the next one opened."""
    cs = sorted(conns, key=lambda c: c["opened"])
    out = []
    for a, b in zip(cs, cs[1:]):
        if a.get("closed"):
            out.append(dict(closed_s=round(a["closed"] - t0, 2), reason=a.get("reason"), reopened_after_s=round(b["opened"] - a["closed"], 2),
                            sent_up_to=a.get("sent"), resumed_from=b.get("since"), last_event_id=b.get("last_event_id"),
                            read_again=max(0, (a.get("sent") or 0) - (b.get("since") or 0))))
    return out


def measure(spec):
    m = run_point(spec)
    before = (m.get("restart") or {}).get("server_before", {}).get("suppliers", {}).get("S0", {}).get("connections", [])
    after = m["server"]["connections"].get("S0", [])
    seen = {c["opened"] for c in before}
    t0 = m["t0"]
    conns = [c for c in before + [c for c in after if c["opened"] not in seen]   # this measurement's connections only (switching
             if (c.get("closed") or 1e18) >= t0 - 1]                             # S0 on and off between tests closes others)
    for c in conns:
        c.pop("sent_at", None)
    m["reconnects"] = gaps(conns, t0)
    m["connections"] = conns
    if m.get("restart"):
        r_at = t0 + m["restart"]["at_s"]
        nxt = min((c["opened"] for c in after if c["opened"] >= r_at), default=None)
        m["restart"]["reconnected_after_s"] = round(nxt - r_at, 2) if nxt else None
        m["restart"].pop("server_before", None)
    return m


def figures(data, folder):
    ms = ok(data)
    if not ms:
        return plot.nothing(folder / "RC1_reconnects.png", "Reconnects", "not measured")
    m = ms[0]
    s, p = m["series"], data["plan"]
    fig, ax = plot.new("The stream cut three times and the ingestor restarted once",
                       f"Supplier S0, {p['rate']:,} changes per second, 16 workers. "
                       f"Correct afterwards: {'yes' if m['correct']['ok'] else 'NO'}; read again: {m['resent'].get('stream', 0):,} changes")
    ax.plot(s["t"], s["oldest_s"], color=plot.BLUE)
    for d in p["drops"]:
        ax.axvline(d, color=plot.REF, ls="--", lw=1.2)
    ax.axvline(p["restart_at"], color=plot.CRITICAL, ls="--", lw=1.5)
    ax.text(p["restart_at"], 1.01, "ingestor\nrestarted", transform=ax.get_xaxis_transform(), va="bottom", ha="center", fontsize=10, color=plot.INK2)
    for d in p["drops"]:
        ax.text(d, 1.01, "cut", transform=ax.get_xaxis_transform(), va="bottom", ha="center", fontsize=10, color=plot.INK2)
    ax.set_xlabel("seconds since the supplier started")
    ax.set_ylabel("age of the oldest unsaved change")
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(plot.FuncFormatter(lambda v, _: plot.seconds(v) if v > 0 else "0"))
    plot.footer(fig, data)
    plot.save(fig, folder / "RC1_reconnects.png")


def summary(data):
    ms = ok(data)
    if not ms:
        return ["- not measured"]
    m = ms[0]
    c = m["correct"]
    out = [f"- After {len(data['plan']['drops'])} cut connections and one ingestor restart: TBO equals the supplier: **{'yes' if c['ok'] else 'NO'}** "
           f"({c['hotels_missing'] + c['offers_missing']} missing, {c['hotels_extra'] + c['offers_extra']} extra, "
           f"{c['hotels_different'] + c['offers_different']} different, checks: {c['damaged'] or 'nothing found'})",
           f"- Changes read again after a break (ignored by the workers): {m['resent'].get('stream', 0):,}",
           f"- Delays over the run: median {plot.seconds(m['delay'].get('median_s', 0))}, 95% {plot.seconds(m['delay'].get('p95_s', 0))}, "
           f"worst {plot.seconds(m['delay'].get('worst_s', 0))}", "", "| break at | why | reconnected after | resumed from | read again |", "|---:|---|---:|---:|---:|"]
    for g in m.get("reconnects", []):
        out.append(f"| {g['closed_s']} s | {g['reason']} | {g['reopened_after_s']} s | {g['resumed_from']} | {g['read_again']} |")
    if m.get("restart"):
        out.append(f"\nThe ingestor's container was restarted {m['restart']['at_s']} s in; it answered again after {m['restart']['took_s']} s "
                   f"and was streaming again after {m['restart'].get('reconnected_after_s')} s.")
    return out


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
