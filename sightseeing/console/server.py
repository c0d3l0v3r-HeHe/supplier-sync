"""
Sightseeing console: TBO's tours from suppliers P, Q and R, in one list. A copy of the hotel console (console/server.py)
that reads the schema `sightseeing` instead of `tbo`, talks to the sightseeing ingestor and trainer, and has the pages a person
needs for tours: Overview, Tours, Suppliers, Unsure matches, Tables, SQL console and Settings.

  python sightseeing/console/server.py [--host 127.0.0.1] [--port 8831]

In docker compose it is connected from the start (TBO_URL, schema sightseeing) and creates the schema if it is not there yet
(db/schema.sql, the same file the ingestor runs). Another connection can be saved in Settings; it is kept in DATA_DIR/connection.json
and the password is never sent back to the browser.

  GET    /api/connection           current connection (password hidden); POST /api/connection/test, POST, DELETE as in the hotel console
  GET    /api/overview             row counts per table, products per city, suppliers, the meta table
  GET    /api/products             TBO's tours, one per product (filter: city, q, several=1; paged)
  GET    /api/product/<id>         one product: the suppliers' tours linked to it, what the worker read in each, their rate plans
  GET    /api/tables, /api/table/<name>, POST /api/sql (read only, 5 s, 500 rows)
  GET    /api/suppliers            registered suppliers, how far TBO read them, whether each one answers now
  POST   /api/suppliers/probe, /api/suppliers/feed-check, /api/suppliers; PATCH and DELETE /api/suppliers/<code>
  GET    /api/sync                 every feed and the newest merge job of each supplier (from the sightseeing ingestor)
  POST   /api/suppliers/<code>/merge    merge the supplier's whole database; POST /api/jobs/<id>/cancel and /confirm
  GET    /api/reviews              unsure matches, with the names of their places; POST: {listing_id, product_id, decision: same | different}
  GET    /api/sync-settings        {"read_ahead": 1-8}; PUT the same to change it (kept in the meta table)
  GET    /api/models               tour model versions (from the sightseeing trainer); POST /api/models/train, /rollback,
                                 /api/models/<v>/activate, /api/models/<v>/test-real
"""
import argparse
import asyncio
import datetime
import decimal
import json
import os
import re
import threading
import time
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import psycopg
from aiohttp import ClientSession, ClientTimeout, web
from psycopg import sql
from psycopg.types.json import Jsonb

HERE = os.path.dirname(os.path.abspath(__file__))
WEB = os.path.join(HERE, "web")
DATA = os.environ.get("DATA_DIR") or os.path.join(HERE, "data")
SCHEMA_SQL = next((p for p in (os.path.join(HERE, "schema.sql"), os.path.join(HERE, "..", "db", "schema.sql")) if os.path.exists(p)), None)
INGESTOR = os.environ.get("INGESTOR", "http://localhost:8822")        # the sightseeing ingestor
TRAINER = os.environ.get("TRAINER", "http://localhost:8862")          # tour model versions
SCHEMA = "sightseeing"
CONN_FILE = os.path.join(DATA, "connection.json")
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
CODE = re.compile(r"^[A-Za-z0-9_-]{1,16}$")
EXPECTED = ["meta", "supplier", "sync_state", "attraction", "city", "product", "supplier_listing", "rate_plan", "review_queue",
            "model_version", "model_activation"]
SQL_ROWS, SQL_TIMEOUT_MS = 500, 5000


# ------------------------------------------------------------------ connection settings
def load_conn():
    try:
        with open(CONN_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return dict(url=os.environ["TBO_URL"], schema=SCHEMA, label="TBO sightseeing") if os.environ.get("TBO_URL") else None


def save_conn(c):
    os.makedirs(DATA, exist_ok=True)
    tmp = CONN_FILE + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(c, f, indent=2)
    os.replace(tmp, CONN_FILE)


def public(c):
    """What the browser may see: everything but the password."""
    u = urlsplit(c["url"])
    return dict(connected=True, label=c.get("label") or u.hostname, host=u.hostname, port=u.port or 5432,
                database=(u.path or "/").lstrip("/") or None, user=u.username, schema=c["schema"], saved_at=c.get("saved_at"))


def connect(c):
    conn = psycopg.connect(c["url"], connect_timeout=5, autocommit=True)
    conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(c["schema"])))
    return conn


def check(url, schema):
    """Connect and look at the schema. Raises ValueError with a readable message."""
    if not url.startswith(("postgres://", "postgresql://")):
        raise ValueError("Use a PostgreSQL URL: postgresql://user:password@host:5432/database")
    if not IDENT.match(schema):
        raise ValueError("Schema name: letters, digits and _ only")
    try:
        with connect(dict(url=url, schema=schema)) as conn:
            version = conn.execute("SHOW server_version").fetchone()[0]
            tables = [r[0] for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s AND table_type = 'BASE TABLE'",
                (schema,)).fetchall()]
    except psycopg.Error as e:
        raise ValueError(str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__)
    missing = [t for t in EXPECTED if t not in tables]
    return dict(server_version=version, tables=len(tables), missing=missing, tbo_schema=not missing)


def prepare():
    """docker compose: create the schema sightseeing if the ingestor has not yet (the same idempotent file, under an advisory lock)."""
    c = load_conn()
    if not (c and SCHEMA_SQL and c["schema"] == SCHEMA):
        return
    for _ in range(60):
        try:
            with psycopg.connect(c["url"], connect_timeout=5) as conn:
                conn.execute(open(SCHEMA_SQL).read())
            print("schema sightseeing ready", flush=True)
            return
        except psycopg.OperationalError as e:
            print("waiting for TBO's database:", str(e).strip().splitlines()[0] if str(e).strip() else e, flush=True)
            time.sleep(2)
        except psycopg.Error as e:
            print("schema not created:", e, flush=True)
            return


# ------------------------------------------------------------------ helpers
def jsonable(v):
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (datetime.datetime, datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, (bytes, memoryview)):
        return f"<{len(bytes(v))} bytes>"
    if isinstance(v, (dict, list, str, int, float, bool)) or v is None:
        return v
    return str(v)


def rows_out(cur):
    cols = [d.name for d in cur.description] if cur.description else []
    return cols, [[jsonable(v) for v in r] for r in cur.fetchall()]


def need_conn(req):
    c = load_conn()
    if not c:
        raise web.HTTPConflict(text=json.dumps({"error": "No database connected"}), content_type="application/json")
    return c


async def run(fn, *a):
    try:
        return await asyncio.to_thread(fn, *a)
    except psycopg.Error as e:
        msg = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
        raise web.HTTPBadGateway(text=json.dumps({"error": msg}), content_type="application/json")


def table_names(conn, schema):
    return [r[0] for r in conn.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = %s AND table_type = 'BASE TABLE' "
        "ORDER BY table_name", (schema,)).fetchall()]


def count(conn, t):
    return conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(t))).fetchone()[0]


# ------------------------------------------------------------------ API: connection
async def get_connection(req):
    c = load_conn()
    return web.json_response(public(c) if c else {"connected": False})


async def _body(req):
    try:
        b = await req.json()
    except Exception:
        raise web.HTTPBadRequest(text=json.dumps({"error": "JSON body expected"}), content_type="application/json")
    url = (b.get("url") or "").strip()
    schema = (b.get("schema") or SCHEMA).strip()
    cur = load_conn()
    if not url and cur:                       # keep the saved URL (and password) when only other fields change
        url = cur["url"]
    return b, url, schema


async def test_connection(req):
    _, url, schema = await _body(req)
    try:
        return web.json_response(dict(ok=True, **await asyncio.to_thread(check, url, schema)))
    except ValueError as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def put_connection(req):
    b, url, schema = await _body(req)
    try:
        info = await asyncio.to_thread(check, url, schema)
    except ValueError as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)
    c = dict(url=url, schema=schema, label=(b.get("label") or "").strip(), saved_at=datetime.datetime.now().isoformat(timespec="seconds"))
    save_conn(c)
    return web.json_response(dict(ok=True, **info, connection=public(c)))


async def delete_connection(req):
    if os.path.exists(CONN_FILE):
        os.remove(CONN_FILE)
    return web.json_response({"connected": False})


# ------------------------------------------------------------------ API: data
async def overview(req):
    c = need_conn(req)

    def q():
        with connect(c) as conn:
            names = table_names(conn, c["schema"])
            counts = {t: count(conn, t) for t in names}
            out = dict(connection=public(c), counts=counts, missing=[t for t in EXPECTED if t not in names])
            if "product" in names:
                out["cities"] = conn.execute("SELECT city, count(*) FROM product WHERE active GROUP BY city ORDER BY 2 DESC, 1").fetchall()
                out["products"] = dict(zip(("active", "several", "inactive"), conn.execute(
                    "SELECT count(*) FILTER (WHERE active), count(*) FILTER (WHERE active AND n > 1), count(*) FILTER (WHERE NOT active) FROM "
                    "(SELECT p.product_id, p.active, (SELECT count(*) FROM supplier_listing l WHERE l.product_id = p.product_id AND NOT l.deleted) n "
                    "FROM product p) x").fetchone()))
            if "supplier_listing" in names:
                out["linked_by"] = dict(conn.execute("SELECT COALESCE(linked_by, 'waiting'), count(*) FROM supplier_listing WHERE NOT deleted "
                                                     "GROUP BY 1").fetchall())
            if "review_queue" in names:
                out["waiting"] = conn.execute("SELECT count(DISTINCT listing_id) FROM review_queue WHERE decision IS NULL").fetchone()[0]
            if "supplier" in names:
                cols, rows = rows_out(conn.execute(
                    "SELECT s.code, s.name, s.base_url, s.enabled, st.mode, st.position, st.updated_at, st.last_error, "
                    "(SELECT count(*) FROM supplier_listing l WHERE l.supplier = s.code AND NOT l.deleted) AS listings, "
                    "(SELECT count(*) FROM supplier_listing l WHERE l.supplier = s.code AND NOT l.deleted AND l.product_id IS NOT NULL) AS linked, "
                    "(SELECT count(*) FROM rate_plan r WHERE r.supplier = s.code) AS rate_plans "
                    "FROM supplier s LEFT JOIN sync_state st ON st.supplier = s.code ORDER BY s.code"))
                out["suppliers"] = [dict(zip(cols, r)) for r in rows]
            if "meta" in names:
                out["meta"] = dict(conn.execute("SELECT k, v FROM meta ORDER BY k").fetchall())
            return out
    return web.json_response(await run(q))


async def products(req):
    c = need_conn(req)
    city, text, several = req.query.get("city", ""), req.query.get("q", "").strip(), req.query.get("several") == "1"
    limit = max(1, min(int(req.query.get("limit", "60")), 500))
    offset = max(0, int(req.query.get("offset", "0")))

    def q():
        where, args = ["p.active"], []
        if city:
            where.append("p.city = %s"); args.append(city)
        if text:
            where.append("(p.name ILIKE %s OR p.product_id ILIKE %s OR EXISTS (SELECT 1 FROM supplier_listing l WHERE l.product_id = p.product_id "
                         "AND (l.listing_id ILIKE %s OR l.data->'tour'->>'title' ILIKE %s)))"); args += [f"%{text}%"] * 4
        if several:
            where.append("(SELECT count(*) FROM supplier_listing l WHERE l.product_id = p.product_id AND NOT l.deleted) > 1")
        w = "WHERE " + " AND ".join(where)
        with connect(c) as conn:
            total = conn.execute(f"SELECT count(*) FROM product p {w}", args).fetchone()[0]
            cols, rows = rows_out(conn.execute(
                f"SELECT p.product_id, p.name, p.city, p.attraction_ids, p.inclusions, p.private, p.access, p.minutes, "
                f"(SELECT array_agg(l.supplier ORDER BY l.supplier) FROM supplier_listing l WHERE l.product_id = p.product_id AND NOT l.deleted) AS suppliers, "
                f"(SELECT array_agg(a.name ORDER BY a.name) FROM attraction a WHERE a.attraction_id = ANY(p.attraction_ids)) AS places, "
                f"(SELECT round(min((l.parsed->>'price2_inr')::numeric) / 2) FROM supplier_listing l WHERE l.product_id = p.product_id "
                f"  AND NOT l.deleted) AS from_inr, "
                f"(SELECT count(*) FROM rate_plan r JOIN supplier_listing l ON l.listing_id = r.listing_id WHERE l.product_id = p.product_id) AS rate_plans "
                f"FROM product p {w} ORDER BY p.city, p.name LIMIT %s OFFSET %s", args + [limit, offset]))
            return dict(total=total, products=[dict(zip(cols, r)) for r in rows])
    return web.json_response(await run(q))


async def product(req):
    c = need_conn(req)
    pid = req.match_info["id"]

    def q():
        with connect(c) as conn:
            cols, rows = rows_out(conn.execute("SELECT * FROM product WHERE product_id = %s", (pid,)))
            if not rows:
                return None
            out = dict(product=dict(zip(cols, rows[0])))
            for key, query in (
                    ("places", "SELECT attraction_id, name, other_name, category, lat, lon FROM attraction "
                               "WHERE attraction_id = ANY((SELECT attraction_ids FROM product WHERE product_id = %s)::text[]) ORDER BY name"),
                    ("listings", "SELECT listing_id, supplier, version, deleted, linked_by, match_prob, matched_at, received_at, parsed, data "
                                 "FROM supplier_listing WHERE product_id = %s ORDER BY supplier, listing_id"),
                    ("rate_plans", "SELECT r.plan_id, r.listing_id, r.option_id, r.supplier, r.version, r.priority, r.date_from, r.date_to, r.plan "
                                   "FROM rate_plan r JOIN supplier_listing l ON l.listing_id = r.listing_id WHERE l.product_id = %s "
                                   "ORDER BY r.listing_id, r.option_id, r.priority, r.plan_id"),
                    ("reviews", "SELECT listing_id, other_listing_id, prob, decision, decided_at FROM review_queue WHERE product_id = %s "
                                "ORDER BY created_at")):
                cl, rw = rows_out(conn.execute(query, (pid,)))
                out[key] = [dict(zip(cl, r)) for r in rw]
            return out
    out = await run(q)
    if out is None:
        raise web.HTTPNotFound(text=json.dumps({"error": "unknown product"}), content_type="application/json")
    return web.json_response(out)


async def tables(req):
    c = need_conn(req)

    def q():
        with connect(c) as conn:
            names = table_names(conn, c["schema"])
            cols = conn.execute(
                "SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns "
                "WHERE table_schema = %s ORDER BY table_name, ordinal_position", (c["schema"],)).fetchall()
            by = {t: [] for t in names}
            for t, col, typ, nullable in cols:
                if t in by:
                    by[t].append(dict(name=col, type=typ, nullable=nullable == "YES"))
            return [dict(name=t, rows=count(conn, t), columns=by[t]) for t in names]
    return web.json_response(await run(q))


async def table(req):
    c = need_conn(req)
    name = req.match_info["name"]
    limit = max(1, min(int(req.query.get("limit", "50")), 500))
    offset = max(0, int(req.query.get("offset", "0")))

    def q():
        with connect(c) as conn:
            if name not in table_names(conn, c["schema"]):
                return None
            total = count(conn, name)
            cols, rows = rows_out(conn.execute(
                sql.SQL("SELECT * FROM {} LIMIT %s OFFSET %s").format(sql.Identifier(name)), (limit, offset)))
            return dict(name=name, total=total, offset=offset, columns=cols, rows=rows)
    out = await run(q)
    if out is None:
        raise web.HTTPNotFound(text=json.dumps({"error": "unknown table"}), content_type="application/json")
    return web.json_response(out)


async def run_sql(req):
    c = need_conn(req)
    b = await req.json()
    text = (b.get("sql") or "").strip().rstrip(";")
    if not text:
        return web.json_response({"error": "Empty query"}, status=400)

    def q():
        with psycopg.connect(c["url"], connect_timeout=5) as conn:       # not autocommit: one read-only transaction
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(SQL_TIMEOUT_MS)))
            conn.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(c["schema"])))
            t = time.perf_counter()
            cur = conn.execute(text)
            ms = round(1000 * (time.perf_counter() - t), 1)
            if not cur.description:
                conn.rollback()
                return dict(columns=[], rows=[], rowcount=cur.rowcount, ms=ms, truncated=False)
            cols = [d.name for d in cur.description]
            rows = cur.fetchmany(SQL_ROWS + 1)
            conn.rollback()
            return dict(columns=cols, rows=[[jsonable(v) for v in r] for r in rows[:SQL_ROWS]], ms=ms,
                        truncated=len(rows) > SQL_ROWS)
    try:
        return web.json_response(await asyncio.to_thread(q))
    except psycopg.Error as e:
        return web.json_response({"error": str(e).strip() or type(e).__name__}, status=400)




# ------------------------------------------------------------------ API: suppliers
def jerr(status, msg):
    return web.json_response({"error": msg}, status=status)


URL = re.compile(r"^https?://[^\s/]+")
FEED_KINDS = {"db": "Whole database", "batch": "Batch", "stream": "Stream"}


def why(e):
    n = type(e).__name__
    return "host not found: is that supplier's container running?" if "DNS" in n \
        else "connection refused: is the service up on that port?" if "Connect" in n else n


async def probe(base_url, timeout=3):
    """GET <base_url>/ : a supplier service answers with its code, name and counts."""
    if not URL.match(base_url or ""):
        raise ValueError("Use an http:// or https:// URL, e.g. http://sightseeing-supplier-p:8000")
    url = base_url.rstrip("/") + "/"
    t = time.perf_counter()
    try:
        async with ClientSession(timeout=ClientTimeout(total=timeout)) as s:
            async with s.get(url) as r:
                body = await r.json(content_type=None)
                if r.status != 200 or not isinstance(body, dict):
                    raise ValueError(f"{url} answered HTTP {r.status}")
    except json.JSONDecodeError:
        raise ValueError(f"No answer from {url} (not a supplier service)")
    except ValueError:
        raise
    except asyncio.TimeoutError:
        raise ValueError(f"No answer from {url} (timed out)")
    except Exception as e:
        raise ValueError(f"No answer from {url} ({why(e)})")
    return dict(ms=round(1000 * (time.perf_counter() - t), 1), code=body.get("code"), name=body.get("supplier"),
                tours=body.get("tours"), rateplans=body.get("rateplans"), position=body.get("position"))


def _one_event(url):
    """A batch check asks for one event, so a long backlog is not downloaded."""
    p = urlsplit(url)
    q = dict(parse_qsl(p.query))
    q.setdefault("since", "0")
    q["limit"] = "1"
    return urlunsplit(p._replace(query=urlencode(q)))


async def probe_feed(kind, url, timeout=4):
    """Check that one feed URL answers the way its kind should; read only its first line or event."""
    if kind not in FEED_KINDS:
        raise ValueError("Type must be db, batch or stream")
    if not URL.match(url or ""):
        raise ValueError("Use an http:// or https:// URL")
    t = time.perf_counter()
    info = dict(kind=kind)
    try:
        async with ClientSession(timeout=ClientTimeout(total=timeout)) as s:
            hdrs = {"Accept": "text/event-stream"} if kind == "stream" else {}
            async with s.get(_one_event(url) if kind == "batch" else url, headers=hdrs) as r:
                if r.status != 200:
                    raise ValueError(f"answered HTTP {r.status}")
                ctype = r.headers.get("Content-Type", "")
                if kind == "db":                                  # NDJSON dump: only its header line is read
                    head = json.loads(await r.content.readline() or b"null")
                    if not isinstance(head, dict):
                        raise ValueError("first line is not a JSON object")
                    info.update(name=head.get("supplier"), code=head.get("code"), tours=head.get("tours"),
                                rateplans=head.get("rateplans"), position=head.get("position"))
                elif kind == "batch":
                    body = await r.json(content_type=None)
                    if not isinstance(body, dict) or "events" not in body:
                        raise ValueError("not a batch feed (no events in the answer)")
                    info.update(position=body.get("position"), pending=body.get("has_more") or bool(body.get("events")))
                else:
                    if "text/event-stream" not in ctype:
                        raise ValueError(f"not an event stream (Content-Type {ctype or 'missing'})")
                    try:
                        first = (await asyncio.wait_for(r.content.readline(), 2)).decode(errors="replace")
                    except asyncio.TimeoutError:
                        first = ""
                    m = re.search(r"position (\d+)", first)
                    info.update(position=int(m.group(1)) if m else None)
    except json.JSONDecodeError:
        raise ValueError("answer is not JSON")
    except ValueError:
        raise
    except asyncio.TimeoutError:
        raise ValueError("no answer (timed out)")
    except Exception as e:
        raise ValueError(f"no answer ({why(e)})")
    info["ms"] = round(1000 * (time.perf_counter() - t), 1)
    return info


def clean_feeds(raw):
    """[{kind, url}] -> validated list, one feed per kind, in db/batch/stream order."""
    if not isinstance(raw, list):
        raise ValueError("feeds must be a list of {kind, url}")
    out = {}
    for f in raw:
        kind = str((f or {}).get("kind") or "").strip()
        url = str((f or {}).get("url") or "").strip()
        if kind not in FEED_KINDS:
            raise ValueError(f"Unknown feed type '{kind}': use db, batch or stream")
        if kind in out:
            raise ValueError(f"{FEED_KINDS[kind]} is listed twice")
        if not URL.match(url):
            raise ValueError(f"{FEED_KINDS[kind]}: use an http:// or https:// URL")
        out[kind] = url
    if not out:
        raise ValueError("Add at least one feed: whole database, batch or stream")
    return [dict(kind=k, url=out[k]) for k in FEED_KINDS if k in out]


def origin(url):
    p = urlsplit(url)
    return f"{p.scheme}://{p.netloc}"


async def check_feeds(feeds, timeout=4):
    """Probe every feed at once; returns (results, problems)."""
    res = await asyncio.gather(*(probe_feed(f["kind"], f["url"], timeout) for f in feeds), return_exceptions=True)
    out, bad = [], []
    for f, r in zip(feeds, res):
        if isinstance(r, Exception):
            out.append(dict(kind=f["kind"], ok=False, error=str(r)))
            bad.append(f"{FEED_KINDS[f['kind']]}: {r}")
        else:
            out.append(dict(ok=True, **r))
    return out, bad



async def list_suppliers(req):
    c = need_conn(req)

    def q():
        with connect(c) as conn:
            cols, rows = rows_out(conn.execute(
                "SELECT s.code, s.name, s.base_url, s.enabled, COALESCE(to_jsonb(s) -> 'feeds', '[]') AS feeds, "
                "st.mode, st.position, st.updated_at, st.last_error, "
                "(SELECT count(*) FROM supplier_listing l WHERE l.supplier = s.code AND NOT l.deleted) AS listings, "
                "(SELECT count(*) FROM supplier_listing l WHERE l.supplier = s.code AND NOT l.deleted AND l.product_id IS NOT NULL) AS matched, "
                "(SELECT count(*) FROM rate_plan r WHERE r.supplier = s.code) AS rate_plans "
                "FROM supplier s LEFT JOIN sync_state st ON st.supplier = s.code ORDER BY s.code"))
            return [dict(zip(cols, r)) for r in rows]
    out = await run(q)

    async def live(s):
        if not s["feeds"] and s["base_url"]:          # registered before feeds existed
            s["feeds"] = [dict(kind=k, url=s["base_url"].rstrip("/") + "/" + k) for k in FEED_KINDS]
        try:
            s["live"] = dict(ok=True, **await probe(s["base_url"], timeout=2))
        except ValueError as e:
            s["live"] = dict(ok=False, error=str(e))
        s["feed_status"], _ = await check_feeds(s["feeds"], timeout=2)
    await asyncio.gather(*(live(s) for s in out))
    return web.json_response(out)


async def probe_supplier(req):
    b = await req.json()
    try:
        return web.json_response(dict(ok=True, **await probe((b.get("base_url") or "").strip())))
    except ValueError as e:
        return jerr(400, str(e))


async def feed_check(req):
    b = await req.json()
    try:
        return web.json_response(dict(ok=True, **await probe_feed((b.get("kind") or "").strip(), (b.get("url") or "").strip())))
    except ValueError as e:
        return jerr(400, str(e))


async def add_supplier(req):
    c = need_conn(req)
    b = await req.json()
    code, name = (b.get("code") or "").strip(), (b.get("name") or "").strip()
    base_url = (b.get("base_url") or "").strip().rstrip("/")
    if not name:
        return jerr(400, "Name is required")
    if not CODE.match(code):
        return jerr(400, "Code: 1-16 letters, digits, - or _")
    raw = b.get("feeds")
    if raw is None and base_url:                     # older clients send only the service root
        raw = [dict(kind=k, url=base_url + "/" + k) for k in FEED_KINDS]
    try:
        feeds = clean_feeds(raw)
    except ValueError as e:
        return jerr(400, str(e))
    base_url = base_url or origin(feeds[0]["url"])
    status, bad = await check_feeds(feeds)
    if bad and not b.get("force"):
        return jerr(400, "; ".join(bad))

    def q():
        with connect(c) as conn:
            if conn.execute("SELECT 1 FROM supplier WHERE code = %s", (code,)).fetchone():
                return False
            conn.execute("INSERT INTO supplier (code, name, base_url, enabled, feeds) VALUES (%s, %s, %s, %s, %s)",
                         (code, name, base_url, bool(b.get("enabled", True)), Jsonb(feeds)))
            return True
    if not await run(q):
        return jerr(409, f"A supplier with code {code} already exists")
    return web.json_response(dict(ok=True, code=code, feeds=status))


async def patch_supplier(req):
    c = need_conn(req)
    code = req.match_info["code"]
    b = await req.json()
    sets, args = [], []
    if "enabled" in b:
        sets.append("enabled = %s")
        args.append(bool(b["enabled"]))
    if "name" in b:
        name = (b.get("name") or "").strip()
        if not name:
            return jerr(400, "Name is required")
        sets.append("name = %s")
        args.append(name)
    if "feeds" in b:
        try:
            feeds = clean_feeds(b["feeds"])
        except ValueError as e:
            return jerr(400, str(e))
        _, bad = await check_feeds(feeds)
        if bad and not b.get("force"):
            return jerr(400, "; ".join(bad))
        sets += ["feeds = %s", "base_url = %s"]
        args += [Jsonb(feeds), origin(feeds[0]["url"])]
    if not sets:
        return jerr(400, "Nothing to change")

    def q():
        with connect(c) as conn:
            if "feeds" in b:
                return conn.execute(f"UPDATE supplier SET {', '.join(sets)} WHERE code = %s", (*args, code)).rowcount
    if not await run(q):
        return jerr(404, "unknown supplier")
    return web.json_response({"ok": True})


async def delete_supplier(req):
    c = need_conn(req)
    code = req.match_info["code"]

    def q():
        with connect(c) as conn:
            n = conn.execute("SELECT count(*) FROM supplier_listing WHERE supplier = %s", (code,)).fetchone()[0]
            if n:
                return f"TBO holds {n} tours from {code}; it can be disabled but not removed"
            with conn.transaction():
                conn.execute("DELETE FROM sync_state WHERE supplier = %s", (code,))
                if not conn.execute("DELETE FROM supplier WHERE code = %s", (code,)).rowcount:
                    return "unknown supplier"
            return None
    msg = await run(q)
    if msg:
        return jerr(409 if "holds" in msg else 404, msg)
    return web.json_response({"ok": True})


# ------------------------------------------------------------------ the running system: the sightseeing ingestor and trainer
async def ask(base, path, method="GET", body=None, timeout=90):
    """Pass a request on. -> (status, answer)"""
    try:
        async with ClientSession(timeout=ClientTimeout(total=timeout)) as s:
            async with s.request(method, base + path, json=body) as r:
                return r.status, await r.json(content_type=None)
    except Exception as e:
        return 502, {"error": f"the service at {base} does not answer ({why(e)})"}


def passes(base, path, method="GET", timeout=90):
    async def f(req):
        status, d = await ask(base, path.format(**req.match_info), method, await req.json() if method == "POST" and req.can_read_body else None, timeout)
        return web.json_response(d, status=status)
    return f


async def reviews_list(req):
    """The unsure matches from the ingestor, with the names of the places in them (TBO's attraction table)."""
    status, d = await ask(INGESTOR, "/reviews")
    c = load_conn()
    if status == 200 and isinstance(d, list) and d and c:
        ids = sorted({x for r in d for x in (r.get("attraction_ids") or []) + ((r.get("parsed") or {}).get("attractions") or [])})

        def q():
            with connect(c) as conn:
                return dict(conn.execute("SELECT attraction_id, name FROM attraction WHERE attraction_id = ANY(%s)", (ids,)).fetchall())
        try:
            names = await asyncio.to_thread(q)
        except psycopg.Error:
            names = {}
        for r in d:
            r["place_names"] = names
    return web.json_response(d, status=status)

async def sync_state(req):
    """Feeds and merge jobs in one list: a row per supplier feed, plus "db" rows with the newest job of each supplier."""
    status, d = await ask(INGESTOR, "/status")
    if status != 200:
        return web.json_response(d, status=status)
    now, out, seen = time.time(), [], set()
    for f in d["feeds"]:
        out.append(dict(f, code=f["supplier"], now=now))
    for j in d["jobs"]:                                       # newest first
        if j["supplier"] not in seen:
            seen.add(j["supplier"])
            out.append(dict(j, code=j["supplier"], kind="db", status=j["state"], now=now))
    return web.json_response(dict(rows=out, totals=d["totals"], workers=d["workers"]))




READ_AHEAD_KEY = "feed_read_ahead"


async def get_sync_settings(req):
    """Changes read ahead per feed: how many groups of a feed's changes the ingestor may send before the earlier ones are saved."""
    c = need_conn(req)

    def q():
        with connect(c) as conn:
            r = conn.execute("SELECT v FROM meta WHERE k = %s", (READ_AHEAD_KEY,)).fetchone()
        return int(r[0]) if r and str(r[0]).isdigit() else None
    v, default = await run(q), None
    if v is None:                                         # not set: the ingestor's own default
        status, d = await ask(INGESTOR, "/status")
        default = d.get("read_ahead") if status == 200 else None
    return web.json_response(dict(read_ahead=v or default or 4, saved=v is not None, min=1, max=8))


async def put_sync_settings(req):
    c = need_conn(req)
    try:
        v = int((await req.json()).get("read_ahead"))
    except (ValueError, TypeError, AttributeError):
        v = None
    if v is None or not 1 <= v <= 8:
        return web.json_response({"error": "Changes read ahead per feed: a whole number from 1 to 8"}, status=400)

    def q():
        with connect(c) as conn:
            conn.execute("INSERT INTO meta (k, v) VALUES (%s, %s) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v", (READ_AHEAD_KEY, str(v)))
    await run(q)
    return web.json_response(dict(read_ahead=v, saved=True, min=1, max=8))


async def index(req):
    return web.FileResponse(os.path.join(WEB, "index.html"), headers={"Cache-Control": "no-cache"})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=int(os.environ.get("SIGHTSEEING_CONSOLE_PORT", "8831")))
    a = ap.parse_args()
    threading.Thread(target=prepare, daemon=True).start()
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/api/connection", get_connection)
    app.router.add_post("/api/connection/test", test_connection)
    app.router.add_post("/api/connection", put_connection)
    app.router.add_delete("/api/connection", delete_connection)
    app.router.add_get("/api/overview", overview)
    app.router.add_get("/api/products", products)
    app.router.add_get("/api/product/{id}", product)
    app.router.add_get("/api/tables", tables)
    app.router.add_get("/api/table/{name}", table)
    app.router.add_post("/api/sql", run_sql)
    app.router.add_get("/api/suppliers", list_suppliers)
    app.router.add_post("/api/suppliers/probe", probe_supplier)
    app.router.add_post("/api/suppliers/feed-check", feed_check)
    app.router.add_post("/api/suppliers", add_supplier)
    app.router.add_patch("/api/suppliers/{code}", patch_supplier)
    app.router.add_delete("/api/suppliers/{code}", delete_supplier)
    app.router.add_get("/api/sync", sync_state)
    app.router.add_post("/api/suppliers/{code}/merge", passes(INGESTOR, "/merge/{code}", "POST"))
    app.router.add_post(r"/api/jobs/{id:\d+}/cancel", passes(INGESTOR, "/jobs/{id}/cancel", "POST"))
    app.router.add_post(r"/api/jobs/{id:\d+}/confirm", passes(INGESTOR, "/jobs/{id}/confirm-removals", "POST"))
    app.router.add_get("/api/reviews", reviews_list)
    app.router.add_post("/api/reviews", passes(INGESTOR, "/reviews", "POST"))
    app.router.add_get("/api/sync-settings", get_sync_settings)
    app.router.add_put("/api/sync-settings", put_sync_settings)
    app.router.add_get("/api/models", passes(TRAINER, "/status"))
    app.router.add_post("/api/models/train", passes(TRAINER, "/train", "POST"))
    app.router.add_post("/api/models/rollback", passes(TRAINER, "/rollback", "POST"))
    app.router.add_post(r"/api/models/{v:\d+}/activate", passes(TRAINER, "/models/{v}/activate", "POST"))
    app.router.add_post(r"/api/models/{v:\d+}/test-real", passes(TRAINER, "/models/{v}/test-real", "POST", timeout=900))
    print(f"Sightseeing console on http://{a.host}:{a.port}", flush=True)
    web.run_app(app, host=a.host, port=a.port, print=None)


if __name__ == "__main__":
    main()
