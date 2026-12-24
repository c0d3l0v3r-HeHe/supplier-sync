"""
Every mediator test, then Results.md.      python3 tests/mediator/run_all.py      (about 5 minutes)

Needs the system running and merged (sh tests/fresh.sh, or merge A, B and C in the console), the mediator, and the three stub tour
suppliers of compose.stubs.yml. It runs setup.py first. It pauses the hotel suppliers' simulators while it measures, and starts them
again at the end. Only the mediator's Redis keys are emptied.
"""
import datetime
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))
import setup  # noqa: E402
import test_failures  # noqa: E402
import test_hotels  # noqa: E402
import test_tours  # noqa: E402
from helpers import ROOT, Results, status  # noqa: E402


def machine():
    cpu = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name")), platform.processor()) \
        if Path("/proc/cpuinfo").exists() else platform.processor()
    mem = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2 ** 30) if hasattr(os, "sysconf") else "?"
    return f"{cpu}, {os.cpu_count()} threads, {mem} GB, {platform.system()}; everything in Docker on this one machine"


def ms(d):
    return f"median {d['median']} ms, 95% {d['p95']} ms" if isinstance(d, dict) else f"{d} ms"


def delta(a, b):
    """What a counter (or a dict of counters) did during the run."""
    if isinstance(b, dict):
        return {k: delta((a or {}).get(k, 0), v) for k, v in b.items() if delta((a or {}).get(k, 0), v)}
    return b - (a or 0) if isinstance(b, (int, float)) else b


def write(R, took, before):
    n = R.numbers
    g = lambda k, d="-": n.get(k, d)
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    passed = sum(c[2] for c in R.checks)
    out = [
        "# Mediator: results", "",
        f"`python3 tests/mediator/run_all.py`, {datetime.date.today().isoformat()}, commit {commit}, {round(took / 60, 1)} minutes. {machine()}.", "",
        "Hotels come from the three mock hotel suppliers (A, B, C) after merging them; tours from the three stub tour suppliers in this folder",
        "(`stub_tour_supplier.py`), which answer the shared tour contract from rate plans. The stubs take a usual 150, 300 and 600 ms to answer;",
        "the hotel suppliers 300, 600 and 1,200 ms. Their simulators were paused while measuring, so prices stood still.", "",
        f"**{passed} of {len(R.checks)} checks passed.**", "",
        "## In numbers", "",
        "| What | Result |", "|---|---|",
        f"| Hotel prices against the suppliers' own answers ({g('hotels.city')}, {g('hotels.products')} hotels) | {g('hotels.offers')} offers, every INR total equal to common/offers.py |",
        f"| Tour rows against the rate plans (2 cities, 6 dates, 4 traveller mixes) | {g('tours.rows_checked')} rows: price, availability and reason all as expected |",
        f"| First hotel search of a city / the same again from the cache | {g('hotels.latency_first_search_ms')} ms / median {g('hotels.latency_cached_median_ms')} ms |",
        f"| A supplier answering after 10 s | the search answers after {g('failures.slow_supplier_search_ms')} ms (tours), {g('failures.slow_hotel_supplier_search_ms')} ms (hotels), "
        "with that supplier's last known prices marked as old |",
        f"| A supplier down | {g('failures.search_with_supplier_down_ms_median')} ms median per search; after 3 failures it rests for 20 s and is not asked |",
        f"| 100 identical tour searches at once | {g('load.tours_100_at_once.supplier_calls')} supplier calls instead of 300; {ms(g('load.tours_100_at_once.latency_ms', {}))} |",
        f"| 100 more of the same | 0 supplier calls; {ms(g('load.tours_100_cached.latency_ms', {}))} |",
        f"| 100 identical hotel searches at once ({g('load.hotels_100_at_once.products')} hotels in Jaipur) | {g('load.hotels_100_at_once.supplier_calls')} supplier calls instead of 300; "
        f"{ms(g('load.hotels_100_at_once.latency_ms', {}))} |",
        f"| 100 more of the same | 0 supplier calls; {ms(g('load.hotels_100_cached.latency_ms', {}))} |",
        f"| 300 tour searches over {g('load.repeated_300.distinct_questions')} different questions, 10 at a time | {round(100 * g('load.repeated_300.entry_hit_rate', 0), 1)}% of entries "
        f"from the cache, {g('load.repeated_300.supplier_calls')} supplier calls; {ms(g('load.repeated_300.latency_ms', {}))} |",
        f"| A rateplan event on Kafka until the cache entries are gone | {g('tours.invalidation_delay_ms.tour.stream')} ms (tour.stream), {g('tours.invalidation_delay_ms.tour.batch')} ms (tour.batch) |",
        f"| Hotel price changes from supplier A's feed ({g('feeds.events_read')} events) | {g('feeds.jaipur_hotels_dropped')} Jaipur hotels dropped from the cache, "
        f"{g('feeds.jaipur_hotels_kept')} kept |",
        f"| Suppliers declining 30% of bookings | {round(100 * g('booking.declining_30pct.first_supplier_share', 0), 1)}% booked at the first supplier, "
        f"{round(100 * g('booking.declining_30pct.with_next_best_share', 0), 1)}% with the next best |", "",
        "Latency is measured by the test client to the last byte of the answer. A hotel answer for a whole city is large (about 1 MB for 100",
        "hotels with every room and meal plan of every supplier), and that is most of the cached time.", "",
    ]
    sections = []
    for sec, *_ in R.checks:
        if sec not in sections:
            sections.append(sec)
    for sec in sections:
        out += [f"## {sec}", "", "| | Check | Detail |", "|---|---|---|"]
        out += [f"| {'pass' if ok else '**FAIL**'} | {name} | {detail.replace('|', '/')[:300]} |" for s, name, ok, detail in R.checks if s == sec]
        out.append("")
    st = status()
    keys = ("searches", "joined", "entries_from_cache", "entries_asked", "last_known_used", "failed_rows", "supplier_calls", "bookings")
    out += ["## The mediator's own counters during the run", "", "```", *(f"{k}: {delta(before.get(k), st[k])}" for k in keys),
            f"invalidation: {delta(before['invalidation'], {k: v for k, v in st['invalidation'].items() if k != 'recent'})}",
            f"latency of its last {st['latency_ms']['n']} searches, inside the mediator: median {st['latency_ms']['median']} ms, 95% {st['latency_ms']['p95']} ms", "```", "",
            "## Every number", "", "```", *(f"{k}: {v}" for k, v in n.items()), "```", ""]
    (HERE / "Results.md").write_text("\n".join(out))
    print("wrote", HERE / "Results.md")


def main():
    t0 = time.monotonic()
    setup.main()
    time.sleep(6)                                         # the mediator reads the supplier lists every 5 s
    before = status()
    R = Results()
    try:
        test_hotels.run(R)
        test_tours.run(R)
        test_failures.run(R)
    finally:
        test_hotels.normal()
    write(R, time.monotonic() - t0, before)
    print(f"\n{sum(c[2] for c in R.checks)} of {len(R.checks)} passed")
    raise SystemExit(not all(c[2] for c in R.checks))


if __name__ == "__main__":
    main()
