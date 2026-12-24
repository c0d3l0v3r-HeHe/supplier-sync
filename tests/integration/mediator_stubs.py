"""
The mediator's own tests (tests/mediator/: hotels, tours on the stub tour suppliers, failures, load) on the whole system, where the
sightseeing pipeline owns the schema sightseeing.          python3 tests/integration/mediator_stubs.py      (about 5 minutes)

tests/mediator/setup.py makes simpler tables of its own and cannot write into the pipeline's (their listings need a version, a city and
the tour as sent). So this script does the setup instead, into the real tables, and takes it away again afterwards:

  1. P, Q and R are switched off for the time of the tests (sightseeing.supplier.enabled), so a city search shows the stubs' tours only,
     as the stub tests expect. Their feeds stop meanwhile and go on from where they were when switched on again.
  2. The stubs (STUB-P, STUB-Q, STUB-R; compose file tests/mediator/compose.stubs.yml) are added as suppliers without feeds, their 12
     products and their listings with the tour as the stubs describe it.
  3. test_hotels, test_tours and test_failures run as tests/mediator/run_all.py runs them. Their Results.md goes to
     tests/results/mediator_stubs/, so tests/mediator/Results.md is left as it was measured.
  4. The stub rows are removed and P, Q and R switched on again as they were.
  5. test_tours sends rateplan events of its own to tour.stream and tour.batch, as the mediator reads them but without a plan. The
     sightseeing workers read those topics too and keep these as messages they could not read (sightseeing.dead_event). So at the
     end the sightseeing side is emptied and P, Q and R merged again: sh tests/sightseeing/fresh.sh --merge (about a minute).
"""
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "mediator"))
import run_all  # noqa: E402
import stub_data  # noqa: E402
import test_failures  # noqa: E402
import test_hotels  # noqa: E402
import test_tours  # noqa: E402
from helpers import Results, flush_mediator_cache, sql, status  # noqa: E402
from psycopg.types.json import Jsonb  # noqa: E402

HOSTS = {"STUB-P": "tourstub-p", "STUB-Q": "tourstub-q", "STUB-R": "tourstub-r"}
OUT = ROOT / "tests" / "results" / "mediator_stubs"


def add_stubs():
    for code, s in stub_data.SUPPLIERS.items():
        sql("INSERT INTO sightseeing.supplier (code, name, base_url, feeds, enabled) VALUES (%s, %s, %s, '[]', true) "
            "ON CONFLICT (code) DO UPDATE SET base_url = EXCLUDED.base_url, enabled = true", (code, s["name"], f"http://{HOSTS[code]}:8000"))
        for lid, plan in stub_data.listings(code).items():
            sql("INSERT INTO sightseeing.product (product_id, city, name) VALUES (%s, %s, %s) ON CONFLICT (product_id) DO NOTHING",
                (plan["product_id"], plan["city"], plan["title"]))
            data = {"tour": {"title": plan["title"], "city": plan["city"], "currency": s["currency"]},
                    "options": [{"option_id": o["option_id"], "name": o["option_name"]} for o in plan["options"]]}
            sql("INSERT INTO sightseeing.supplier_listing (listing_id, supplier, product_id, deleted, version, city, data, linked_by) "
                "VALUES (%s, %s, %s, false, 1, %s, %s, 'new') ON CONFLICT (listing_id) DO UPDATE SET product_id = EXCLUDED.product_id, deleted = false",
                (lid, code, plan["product_id"], plan["city"], Jsonb(data)))


def remove_stubs():
    sql("DELETE FROM sightseeing.supplier_listing WHERE supplier LIKE 'STUB-%%'")
    sql("DELETE FROM sightseeing.product WHERE product_id LIKE 'STUB-T%%'")
    sql("DELETE FROM sightseeing.supplier WHERE code LIKE 'STUB-%%'")


def main():
    t0 = time.monotonic()
    was = {c: e for c, e in sql("SELECT code, enabled FROM sightseeing.supplier WHERE code NOT LIKE 'STUB-%%'")}
    R = Results()
    try:
        sql("UPDATE sightseeing.supplier SET enabled = false WHERE code = ANY(%s)", (list(was),))
        add_stubs()
        n = sql("SELECT count(*) FROM sightseeing.supplier_listing WHERE supplier LIKE 'STUB-%%'")[0][0]
        print(f"sightseeing: {', '.join(sorted(was))} switched off; {len(stub_data.SUPPLIERS)} stub suppliers with {n} listings added")
        time.sleep(6)                                       # the mediator reads the supplier lists every 5 s
        flush_mediator_cache()
        before = status()
        try:
            test_hotels.run(R)
            test_tours.run(R)
            test_failures.run(R)
        finally:
            test_hotels.normal()
        OUT.mkdir(parents=True, exist_ok=True)
        run_all.HERE = OUT                                   # write() puts Results.md next to HERE
        run_all.write(R, time.monotonic() - t0, before)
    finally:
        remove_stubs()
        for c, e in was.items():
            sql("UPDATE sightseeing.supplier SET enabled = %s WHERE code = %s", (e, c))
        flush_mediator_cache()
        print("stub rows removed;", ", ".join(f"{c} {'on' if e else 'off'}" for c, e in sorted(was.items())))
        print("emptying the sightseeing side and merging P, Q and R again")
        subprocess.run(["sh", "tests/sightseeing/fresh.sh", "--merge"], cwd=ROOT, check=True)
    print(f"\n{sum(c[2] for c in R.checks)} of {len(R.checks)} passed")
    return R


if __name__ == "__main__":
    raise SystemExit(not all(c[2] for c in main().checks))
