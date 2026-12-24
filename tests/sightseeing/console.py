"""
The sightseeing console, page by page, through the same API calls its pages make.      python3 tests/sightseeing/console.py [--decide]

Each page's numbers are compared with TBO's database itself (psql in the tbo-db container):
  Overview      tours, tours sold by more than one supplier, rate plans, linked by the model / a person / new, waiting
  Tours         the product list and its filters (city, several suppliers, search); one product with its suppliers' tours and rate plans
  Suppliers     P, Q and R answer on every feed they list; TBO's tour and rate plan counts; the sync rows from the ingestor
  Unsure        the open reviews, with the names of their places; (--decide: one is decided through the console with the
                answer key, and must leave the queue)
  Tables, SQL   every table is listed with its row count; a read-only query works, a write is refused
  Settings      the connection, the model versions from the trainer, changes read ahead per feed
The page itself must hold every page of the sidebar.
"""
import csv
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from evaluate import setting, sql  # noqa: E402

CONSOLE = f"http://127.0.0.1:{setting('SIGHTSEEING_CONSOLE_PORT', '8831')}"
FAILED = []


def call(path, body=None, method=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(CONSOLE + path, data=data, method=method or ("POST" if data is not None else "GET"),
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=60) as f:
            return f.status, json.load(f)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)


def get(path):
    status, d = call(path)
    assert status == 200, f"{path}: HTTP {status} {d}"
    return d


def check(name, ok, detail=""):
    print(f"  {'ok  ' if ok else 'FAIL'} {name}{': ' + str(detail) if detail else ''}")
    if not ok:
        FAILED.append(name)


def one(q):
    return sql(q)[0]


def main():
    html = urllib.request.urlopen(CONSOLE + "/", timeout=10).read().decode()
    print("page")
    check("every page is in the sidebar", all(f'data-p="{p}"' in html for p in ("overview", "tours", "suppliers", "reviews", "tables", "sql", "settings")))

    print("Overview")
    o = get("/api/overview")
    db = one("SELECT (SELECT count(*) FROM product WHERE active) active, (SELECT count(*) FROM rate_plan) plans, "
             "(SELECT count(*) FROM (SELECT product_id FROM supplier_listing WHERE NOT deleted AND product_id IS NOT NULL GROUP BY 1 HAVING count(*) > 1) x) several, "
             "(SELECT count(DISTINCT listing_id) FROM review_queue WHERE decision IS NULL) waiting, "
             "(SELECT count(*) FROM supplier_listing WHERE NOT deleted AND linked_by = 'model') model")
    check("no table missing", not o["missing"], o["missing"])
    check("tours in TBO", o["products"]["active"] == int(db["active"]), (o["products"]["active"], db["active"]))
    check("sold by more than one supplier", o["products"]["several"] == int(db["several"]), (o["products"]["several"], db["several"]))
    check("waiting for a person", o["waiting"] == int(db["waiting"]), (o["waiting"], db["waiting"]))
    check("linked by the model", o["linked_by"].get("model", 0) == int(db["model"]), (o["linked_by"].get("model"), db["model"]))
    check("rate plans (they change live: within 50)", abs(o["counts"]["rate_plan"] - int(db["plans"])) <= 50, (o["counts"]["rate_plan"], db["plans"]))

    print("Tours")
    p = get("/api/products?limit=5")
    check("all tours", p["total"] == int(db["active"]), (p["total"], db["active"]))
    city = o["cities"][0][0]
    pc = get(f"/api/products?city={urllib.request.quote(city)}&limit=500")
    check(f"one city ({city})", pc["total"] == o["cities"][0][1] and all(x["city"] == city for x in pc["products"]), pc["total"])
    ps = get("/api/products?several=1&limit=500")
    check("only tours sold by several suppliers", ps["total"] == int(db["several"]) and all(len(x["suppliers"]) > 1 for x in ps["products"]), ps["total"])
    hit = get("/api/products?q=taj%20mahal&limit=50")
    check("search finds the Taj Mahal", hit["total"] > 0 and any("Taj Mahal" in x["name"] for x in hit["products"]), hit["total"])
    pid = ps["products"][0]["product_id"]
    d = get(f"/api/product/{pid}")
    n = one(f"SELECT count(*) n FROM supplier_listing WHERE product_id = '{pid}'")["n"]
    m = one(f"SELECT count(*) n FROM rate_plan r JOIN supplier_listing l USING (listing_id) WHERE l.product_id = '{pid}'")["n"]
    check(f"one tour ({pid}): its suppliers' tours", len(d["listings"]) == int(n), (len(d["listings"]), n))
    check(f"one tour ({pid}): rate plans (live: within 3)", abs(len(d["rate_plans"]) - int(m)) <= 3, (len(d["rate_plans"]), m))
    check("one tour: what the worker read in each", all(x["parsed"] and "inclusions" in x["parsed"] for x in d["listings"]))
    check("an unknown tour is a 404", call("/api/product/TOUR-NOPE")[0] == 404)

    print("Suppliers")
    s = get("/api/suppliers")
    dbs = {r["supplier"]: r for r in sql("SELECT supplier, count(*) FILTER (WHERE NOT deleted) n FROM supplier_listing GROUP BY 1")}
    check("P, Q and R registered", sorted(x["code"] for x in s) == ["P", "Q", "R"])
    for x in s:
        check(f"{x['code']} answers on all {len(x['feeds'])} feeds", x["live"]["ok"] and all(f["ok"] for f in x["feed_status"]),
              [f.get("error") for f in x["feed_status"] if not f["ok"]])
        check(f"{x['code']} tours in TBO (live: within 5)", abs(x["listings"] - int(dbs[x["code"]]["n"])) <= 5, (x["listings"], dbs[x["code"]]["n"]))
    y = get("/api/sync")
    kinds = sorted(f"{r['code']}:{r['kind']}" for r in y["rows"] if r["kind"] != "db")
    check("sync rows for every batch and stream feed", kinds == ["P:batch", "Q:stream", "R:batch", "R:stream"], kinds)
    check("merge jobs shown", sorted(r["code"] for r in y["rows"] if r["kind"] == "db") == ["P", "Q", "R"])

    print("Unsure matches")
    r = get("/api/reviews")
    check("open reviews", len({x["listing_id"] for x in r}) == int(one("SELECT count(DISTINCT listing_id) n FROM review_queue WHERE decision IS NULL")["n"]), len(r))
    named = [x for x in r if x["attraction_ids"]]
    check("places shown by name", all(all(i in x["place_names"] for i in x["attraction_ids"]) for x in named), len(named))
    if "--decide" in sys.argv and r:
        truth = {t["listing_id"]: t["product_id"] for t in csv.DictReader(open(ROOT / "tests/sightseeing/truth/listings_truth.csv"))}
        x = r[0]
        same = truth[x["listing_id"]] == truth[x["other_listing_id"]]
        status, _ = call("/api/reviews", {"listing_id": x["listing_id"], "product_id": x["product_id"], "decision": "same" if same else "different"})
        time.sleep(3)
        left = one(f"SELECT count(*) n FROM review_queue WHERE listing_id = '{x['listing_id']}' AND product_id = '{x['product_id']}' AND decision IS NULL")["n"]
        check(f"decided {x['listing_id']} ({'Same tour' if same else 'Different tours'}) through the console", status == 200 and left == "0", (status, left))
    check("a bad decision is refused", call("/api/reviews", {"listing_id": "NOPE", "product_id": "X", "decision": "maybe"})[0] == 400)

    print("Tables and SQL")
    t = get("/api/tables")
    check("every table with its rows", {x["name"] for x in t} >= {"product", "supplier_listing", "rate_plan", "review_queue", "model_version"}, len(t))
    q = call("/api/sql", {"sql": "SELECT count(*) AS n FROM product WHERE active"})[1]
    check("a read-only query (live: within 5)", q.get("rows") and abs(q["rows"][0][0] - int(db["active"])) <= 5, q.get("rows"))
    w = call("/api/sql", {"sql": "DELETE FROM product"})
    check("a write is refused", w[0] == 400 and "read-only" in w[1].get("error", ""), w[1].get("error", "")[:60])
    check("the products are still there", int(one("SELECT count(*) n FROM product WHERE active")["n"]) >= int(db["active"]) - 5)

    print("Settings")
    c = get("/api/connection")
    check("connected to the schema sightseeing", c["connected"] and c["schema"] == "sightseeing" and "password" not in json.dumps(c))
    tc = call("/api/connection/test", {"url": "", "schema": "sightseeing"})[1]
    check("connection test", tc.get("ok") and tc.get("tbo_schema"), tc.get("missing"))
    mv = get("/api/models")
    check("model versions from the trainer", mv["versions"][0]["version"] == 1 and mv["min_decisions"] == 25, len(mv["versions"]))
    ra = get("/api/sync-settings")
    check("changes read ahead per feed", 1 <= ra["read_ahead"] <= 8, ra["read_ahead"])

    print(f"\n{'all passed' if not FAILED else str(len(FAILED)) + ' FAILED: ' + ', '.join(FAILED)}")
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
