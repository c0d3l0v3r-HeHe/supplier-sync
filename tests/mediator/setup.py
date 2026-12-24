"""
Prepares a test stack for the mediator: the sightseeing tables with the stub tour suppliers' products and listings, and the Kafka topics
tour.stream and tour.batch. Safe to run again. Needs the stack running, with the stubs (compose.stubs.yml).

  python3 tests/mediator/setup.py

The tables follow the shared sightseeing contract (sightseeing.supplier, sightseeing.product, sightseeing.supplier_listing). Where the real
tables already exist, only the stub rows are added; the stubs' codes (STUB-P, STUB-Q, STUB-R) and ids (STUB-T.., SP-..) cannot clash.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import stub_data  # noqa: E402
from helpers import KAFKA, sql  # noqa: E402

TABLES = """CREATE SCHEMA IF NOT EXISTS sightseeing;
CREATE TABLE IF NOT EXISTS sightseeing.supplier (code text PRIMARY KEY, name text NOT NULL, base_url text, feeds jsonb NOT NULL DEFAULT '[]', enabled boolean NOT NULL DEFAULT true);
CREATE TABLE IF NOT EXISTS sightseeing.product (product_id text PRIMARY KEY, city text NOT NULL, name text NOT NULL);
CREATE TABLE IF NOT EXISTS sightseeing.supplier_listing (listing_id text NOT NULL, supplier text NOT NULL, product_id text, deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY (supplier, listing_id))"""
HOSTS = {"STUB-P": "tourstub-p", "STUB-Q": "tourstub-q", "STUB-R": "tourstub-r"}


def main():
    sql(TABLES)
    for code, s in stub_data.SUPPLIERS.items():
        sql("INSERT INTO sightseeing.supplier (code, name, base_url, enabled) VALUES (%s, %s, %s, true) ON CONFLICT (code) DO UPDATE SET base_url = EXCLUDED.base_url, enabled = true",
            (code, s["name"], f"http://{HOSTS[code]}:8000"))
        for lid, plan in stub_data.listings(code).items():
            sql("INSERT INTO sightseeing.product (product_id, city, name) VALUES (%s, %s, %s) ON CONFLICT (product_id) DO NOTHING", (plan["product_id"], plan["city"], plan["title"]))
            if not sql("UPDATE sightseeing.supplier_listing SET product_id = %s, deleted = false WHERE supplier = %s AND listing_id = %s", (plan["product_id"], code, lid)):
                sql("INSERT INTO sightseeing.supplier_listing (listing_id, supplier, product_id, deleted) VALUES (%s, %s, %s, false)", (lid, code, plan["product_id"]))
    n = sql("SELECT count(*) FROM sightseeing.supplier_listing WHERE supplier LIKE 'STUB-%%'")[0][0]
    from confluent_kafka.admin import AdminClient, NewTopic
    a = AdminClient({"bootstrap.servers": KAFKA})
    have = a.list_topics(timeout=20).topics
    new = [NewTopic(t, 16, 1) for t in ("tour.stream", "tour.batch") if t not in have]
    for t, f in (a.create_topics(new) if new else {}).items():
        f.result()
        print("created topic", t)
    print(f"sightseeing: {len(stub_data.SUPPLIERS)} stub suppliers, {n} listings; topics tour.stream and tour.batch ready")


if __name__ == "__main__":
    main()
