"""
SupplierSync developer console.

  python dashboard/server.py [--host 127.0.0.1] [--port 8810]

Starts with no database. Connect one in Settings (a PostgreSQL URL: local, Docker, Supabase, ...) and the
console reads the TBO schema in it. The connection is kept in dashboard/data/connection.json (git-ignored);
the password is never sent back to the browser.

  GET    /api/connection           current connection (password hidden), or connected=false
  POST   /api/connection/test      try a URL + schema without saving
  POST   /api/connection           test, then save
  DELETE /api/connection           forget the connection
  GET    /api/overview             row counts per table, suppliers, sync state
  GET    /api/hotels               hotels (filter: city, q; paged)
  GET    /api/hotel/<id>           one hotel: rooms, photos, amenities, supplier listings linked to it
  GET    /api/tables               tables in the schema with columns and row counts
  GET    /api/table/<name>         rows of one table (paged)
  POST   /api/sql                  run one query in a read-only transaction (5 s limit, 500 rows)
  GET    /api/suppliers            registered suppliers, sync state, and whether each one answers now
  POST   /api/suppliers/probe      ask a supplier URL who it is (its / endpoint)
  POST   /api/suppliers/feed-check check one feed URL: {kind: db|batch|stream, url}
  POST   /api/suppliers            register a supplier with its feeds (each must answer, unless force is set)
  PATCH  /api/suppliers/<code>     enable or disable, rename, or replace its feeds
  DELETE /api/suppliers/<code>     remove (refused while TBO holds listings from it)
  GET    /api/suppliers/<code>/schema   sample its feeds; its fields, TBO's columns, suggested mapping, saved mapping
  PUT    /api/suppliers/<code>/mapping  save the mapping: {links: [{tbo: "table.column", src: "kind:path", ...}]}
  GET    /api/sync                 every feed runner: status, position, events read, rate, last events
  POST   /api/suppliers/<code>/refresh  read the supplier's whole database once (batch and stream run by themselves)
  GET    /img/<file>               photo files, when Settings names a local photo folder
"""
import argparse
import asyncio
import datetime
import decimal
import json
import os
import re
import time
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import psycopg
from aiohttp import ClientSession, ClientTimeout, web
from psycopg import sql
from psycopg.types.json import Jsonb

HERE = os.path.dirname(os.path.abspath(__file__))
WEB = os.path.join(HERE, "web")
DATA = os.environ.get("DATA_DIR") or os.path.join(HERE, "data")
CONN_FILE = os.path.join(DATA, "connection.json")
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
CODE = re.compile(r"^[A-Za-z0-9_-]{1,16}$")
EXPECTED = ["meta", "hotel", "room_type", "photo", "amenity", "supplier", "supplier_listing", "supplier_room",
            "offer", "review_queue", "sync_state"]
SQL_ROWS, SQL_TIMEOUT_MS = 500, 5000


# ------------------------------------------------------------------ connection settings
def load_conn():
    try:
        with open(CONN_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return None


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
                database=(u.path or "/").lstrip("/") or None, user=u.username, schema=c["schema"],
                photos=c.get("photos") or "", photos_default=os.environ.get("PHOTOS_DIR", ""), saved_at=c.get("saved_at"))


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
    return web.json_response(public(c) if c else {"connected": False, "photos_default": os.environ.get("PHOTOS_DIR", "")})


async def _body(req):
    try:
        b = await req.json()
    except Exception:
        raise web.HTTPBadRequest(text=json.dumps({"error": "JSON body expected"}), content_type="application/json")
    url = (b.get("url") or "").strip()
    schema = (b.get("schema") or "tbo").strip()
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
    c = dict(url=url, schema=schema, label=(b.get("label") or "").strip(), photos=(b.get("photos") or "").strip(),
             saved_at=datetime.datetime.now().isoformat(timespec="seconds"))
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
            if "hotel" in names:
                out["cities"] = conn.execute("SELECT city, count(*) FROM hotel GROUP BY city ORDER BY 2 DESC, 1").fetchall()
            if "supplier" in names:
                cols, rows = rows_out(conn.execute(
                    "SELECT s.code, s.name, s.base_url, s.enabled, st.mode, st.position, st.updated_at, st.last_error, "
                    "(SELECT count(*) FROM supplier_listing l WHERE l.supplier = s.code) AS listings, "
                    "(SELECT count(*) FROM supplier_listing l WHERE l.supplier = s.code AND l.tbo_hotel_id IS NOT NULL) AS matched "
                    "FROM supplier s LEFT JOIN sync_state st ON st.supplier = s.code ORDER BY s.code"))
                out["suppliers"] = [dict(zip(cols, r)) for r in rows]
            if "meta" in names:
                out["meta"] = dict(conn.execute("SELECT k, v FROM meta ORDER BY k").fetchall())
            return out
    return web.json_response(await run(q))


async def hotels(req):
    c = need_conn(req)
    city, text = req.query.get("city", ""), req.query.get("q", "").strip()
    limit = max(1, min(int(req.query.get("limit", "60")), 500))
    offset = max(0, int(req.query.get("offset", "0")))

    def q():
        where, args = [], []
        if city:
            where.append("h.city = %s"); args.append(city)
        if text:
            where.append("(h.name ILIKE %s OR h.tbo_hotel_id ILIKE %s)"); args += [f"%{text}%"] * 2
        w = ("WHERE " + " AND ".join(where)) if where else ""
        with connect(c) as conn:
            total = conn.execute(f"SELECT count(*) FROM hotel h {w}", args).fetchone()[0]
            cols, rows = rows_out(conn.execute(
                f"SELECT h.tbo_hotel_id, h.name, h.chain, h.city, h.locality, h.stars, h.source, "
                f"(SELECT count(*) FROM room_type r WHERE r.tbo_hotel_id = h.tbo_hotel_id) AS rooms, "
                f"(SELECT count(*) FROM photo p WHERE p.tbo_hotel_id = h.tbo_hotel_id) AS photos, "
                f"(SELECT count(*) FROM amenity a WHERE a.tbo_hotel_id = h.tbo_hotel_id) AS amenities, "
                f"(SELECT array_agg(DISTINCT l.supplier) FROM supplier_listing l WHERE l.tbo_hotel_id = h.tbo_hotel_id "
                f"  AND NOT l.deleted) AS suppliers, "
                f"(SELECT p.file FROM photo p WHERE p.tbo_hotel_id = h.tbo_hotel_id ORDER BY (p.kind = 'facade') DESC, p.file "
                f"  LIMIT 1) AS cover "
                f"FROM hotel h {w} ORDER BY h.city, h.name LIMIT %s OFFSET %s", args + [limit, offset]))
            return dict(total=total, hotels=[dict(zip(cols, r)) for r in rows])
    return web.json_response(await run(q))


async def hotel(req):
    c = need_conn(req)
    hid = req.match_info["id"]

    def q():
        with connect(c) as conn:
            cols, rows = rows_out(conn.execute("SELECT * FROM hotel WHERE tbo_hotel_id = %s", (hid,)))
            if not rows:
                return None
            out = dict(hotel=dict(zip(cols, rows[0])))
            for key, query in (
                    ("rooms", "SELECT * FROM room_type WHERE tbo_hotel_id = %s ORDER BY tbo_room_id"),
                    ("photos", "SELECT * FROM photo WHERE tbo_hotel_id = %s ORDER BY file"),
                    ("amenities", "SELECT * FROM amenity WHERE tbo_hotel_id = %s ORDER BY amenity"),
                    ("listings", "SELECT listing_id, supplier, version, deleted, match_prob, matched_at, received_at, data "
                                 "FROM supplier_listing WHERE tbo_hotel_id = %s ORDER BY supplier, listing_id")):
                cl, rw = rows_out(conn.execute(query, (hid,)))
                out[key] = [dict(zip(cl, r)) for r in rw]
            return out
    out = await run(q)
    if out is None:
        raise web.HTTPNotFound(text=json.dumps({"error": "unknown hotel"}), content_type="application/json")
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
        raise ValueError("Use an http:// or https:// URL, e.g. http://supplier1:8000")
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
                hotels=body.get("hotels"), offers=body.get("offers"), position=body.get("position"))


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
                    info.update(name=head.get("supplier"), code=head.get("code"), hotels=head.get("hotels"),
                                offers=head.get("offers"), position=head.get("position"))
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


_FEEDS_READY = set()


def ensure_feeds_column(conn, c):
    """Databases created before feeds existed get the column the first time a supplier is written."""
    key = (c["url"], c["schema"])
    if key not in _FEEDS_READY:
        conn.execute("ALTER TABLE supplier ADD COLUMN IF NOT EXISTS feeds jsonb NOT NULL DEFAULT '[]'")
        _FEEDS_READY.add(key)


async def list_suppliers(req):
    c = need_conn(req)

    def q():
        with connect(c) as conn:
            cols, rows = rows_out(conn.execute(
                "SELECT s.code, s.name, s.base_url, s.enabled, COALESCE(to_jsonb(s) -> 'feeds', '[]') AS feeds, "
                "jsonb_array_length(COALESCE(to_jsonb(s) -> 'mapping' -> 'links', '[]')) AS mapped, "
                "st.mode, st.position, st.updated_at, st.last_error, "
                "(SELECT count(*) FROM supplier_listing l WHERE l.supplier = s.code) AS listings, "
                "(SELECT count(*) FROM supplier_listing l WHERE l.supplier = s.code AND l.tbo_hotel_id IS NOT NULL) AS matched "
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
            ensure_feeds_column(conn, c)
            if conn.execute("SELECT 1 FROM supplier WHERE code = %s", (code,)).fetchone():
                return False
            conn.execute("INSERT INTO supplier (code, name, base_url, enabled, feeds) VALUES (%s, %s, %s, %s, %s)",
                         (code, name, base_url, bool(b.get("enabled", True)), Jsonb(feeds)))
            return True
    if not await run(q):
        return jerr(409, f"A supplier with code {code} already exists")
    SYNC.kick.set()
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
                ensure_feeds_column(conn, c)
            return conn.execute(f"UPDATE supplier SET {', '.join(sets)} WHERE code = %s", (*args, code)).rowcount
    if not await run(q):
        return jerr(404, "unknown supplier")
    SYNC.kick.set()
    return web.json_response({"ok": True})


async def delete_supplier(req):
    c = need_conn(req)
    code = req.match_info["code"]

    def q():
        with connect(c) as conn:
            n = conn.execute("SELECT count(*) FROM supplier_listing WHERE supplier = %s", (code,)).fetchone()[0]
            if n:
                return f"TBO holds {n} listings from {code}; it can be disabled but not removed"
            with conn.transaction():
                conn.execute("DELETE FROM sync_state WHERE supplier = %s", (code,))
                if not conn.execute("DELETE FROM supplier WHERE code = %s", (code,)).rowcount:
                    return "unknown supplier"
            return None
    msg = await run(q)
    if msg:
        return jerr(409 if "holds" in msg else 404, msg)
    SYNC.kick.set()
    return web.json_response({"ok": True})


# ------------------------------------------------------------------ API: schema mapping (prototype)
# The supplier side is learned from real records: a sample of each feed is read and every JSON path in it is listed,
# with its types, example values and the feeds it came from. The TBO side is read from information_schema.
# suggest() is a first, explainable matcher: name similarity + known synonyms + where the field sits + type.
MAP_TABLES = {"hotel": "TBO's hotels, the master record", "room_type": "Room types of a TBO hotel",
              "photo": "Photos of a TBO hotel", "amenity": "Amenities of a TBO hotel",
              "offer": "Prices and availability, per supplier room",
              "supplier_listing": "Each supplier hotel as received", "supplier_room": "Each supplier room as received"}
SET_BY_TBO = {"tbo_hotel_id", "tbo_room_id", "source", "created_at", "updated_at", "matched_at", "match_prob", "received_at"}
# where a table's fields usually live in a supplier record: (record kind, parent path)
CONTEXT = {"hotel": [("upsert", "hotel")], "room_type": [("upsert", "rooms[]")], "supplier_room": [("upsert", "rooms[]"), ("upsert", "")],
           "photo": [("upsert", "photos[]")], "amenity": [("upsert", "amenities[]")],
           "supplier_listing": [("upsert", ""), ("delete", "")], "offer": [("rate", ""), ("rate", "offer")]}
SYNONYMS = [{"lat", "latitude"}, {"lon", "lng", "long", "longitude"}, {"phone", "tel", "telephone", "contact"},
            {"stars", "star", "rating", "category", "starrating"}, {"name", "title", "hotelname"},
            {"file", "url", "path", "image", "src"}, {"amenity", "amenities", "facility", "facilities"},
            {"roomname", "name", "roomtype"}, {"totalinr", "price", "amount", "total"}, {"board", "meal", "mealplan"},
            {"freecancelh", "cancellation", "cancel"}, {"payathotel", "payment", "pay"},
            {"available", "availability"}, {"roomsleft", "availability", "inventory"},
            {"maxoccupancy", "occupancy", "pax", "guests"}, {"sizem2", "size", "area"}, {"raw", "offer"},
            {"data", "$"}, {"supplier", "suppliercode"}, {"deleted", "kind"}]
NOTES = {("offer.total_inr", "price"): "Convert to INR and to the whole stay; add taxes when excluded (uses offer.currency, price_basis, taxes)",
         ("offer.free_cancel_h", "cancellation"): "Read the hours out of the text, e.g. '72 hours before check-in' -> 72",
         ("offer.pay_at_hotel", "payment"): "Text to yes / no, e.g. 'Pay at property' -> true",
         ("offer.available", "availability"): "Text to yes / no, e.g. 'Available, 2 left' -> true",
         ("offer.rooms_left", "availability"): "Read the number out of the text, e.g. 'Available, 2 left' -> 2",
         ("offer.board", "board"): "Normalise to RO / BB / HB / FB / AI",
         ("amenity.amenity", "amenities"): "Normalise names to TBO's list, e.g. 'AC' -> 'Air conditioning'",
         ("supplier_listing.deleted", "kind"): "true when a delete record arrives for the listing",
         ("room_type.room_name", "room_name"): "Rewrite to TBO's standard style, e.g. 'DLX KNG SV' -> 'Deluxe Room, 1 King Bed, Sea View'"}
NUM_TYPES = {"integer", "bigint", "smallint", "real", "double precision", "numeric"}


def _with_query(url, **kw):
    p = urlsplit(url)
    q = dict(parse_qsl(p.query))
    for k, v in kw.items():
        q.setdefault(k, str(v))
    return urlunsplit(p._replace(query=urlencode(q)))


async def sample_feed(kind, url, max_records=2500, seconds=6):
    """Read real records from one feed: the start of the dump, the first batch, or the stream replayed from 0."""
    recs = []
    async with ClientSession(timeout=ClientTimeout(total=seconds + 4)) as s:
        if kind == "db":
            async with s.get(url) as r:
                if r.status != 200:
                    raise ValueError(f"answered HTTP {r.status}")
                while len(recs) < max_records:
                    line = await r.content.readline()
                    if not line:
                        break
                    d = json.loads(line)
                    if isinstance(d, dict) and d.get("type") not in ("header", "end"):
                        recs.append(d)
        elif kind == "batch":
            async with s.get(_with_query(url, since=0, limit=1000)) as r:
                if r.status != 200:
                    raise ValueError(f"answered HTTP {r.status}")
                recs = [e for e in (await r.json(content_type=None)).get("events", []) if isinstance(e, dict)]
        else:
            async with s.get(_with_query(url, since=0), headers={"Accept": "text/event-stream"}) as r:
                if r.status != 200:
                    raise ValueError(f"answered HTTP {r.status}")
                end = time.monotonic() + seconds
                while len(recs) < 1000 and time.monotonic() < end:
                    try:
                        line = await asyncio.wait_for(r.content.readline(), max(0.1, end - time.monotonic()))
                    except asyncio.TimeoutError:
                        break
                    if not line:
                        break
                    if line.startswith(b"data:"):
                        try:
                            d = json.loads(line[5:])
                        except json.JSONDecodeError:
                            continue
                        if isinstance(d, dict):
                            recs.append(d)
    return recs


def _jtype(v):
    return "null" if v is None else "bool" if isinstance(v, bool) else "number" if isinstance(v, (int, float)) \
        else "string" if isinstance(v, str) else "object" if isinstance(v, dict) else "array"


def learn_fields(samples):
    """samples: {feed kind: [records]} -> fields {group:path -> stats}, groups, one example record per group and feed."""
    fields, groups, examples = {}, {}, {}

    def add(group, path, v, feed, depth):
        f = fields.setdefault(f"{group}:{path}", dict(id=f"{group}:{path}", group=group, path=path, depth=depth,
                                                      types=set(), examples=[], seen=0, nulls=0, feeds=set()))
        t = _jtype(v)
        f["seen"] += 1
        f["feeds"].add(feed)
        if t == "null":
            f["nulls"] += 1
        else:
            f["types"].add(t)
        if t in ("string", "number", "bool") and len(f["examples"]) < 4:
            ex = v if not isinstance(v, str) else v[:70]
            if ex not in f["examples"]:
                f["examples"].append(ex)

    def walk(group, v, path, feed, depth):
        if isinstance(v, dict):
            if path:
                add(group, path, v, feed, depth)
            for k, x in v.items():
                walk(group, x, f"{path}.{k}" if path else k, feed, depth + 1)
        elif isinstance(v, list):
            items = v[:8]
            if not items or not isinstance(items[0], dict):         # a list of plain values: one field, path[]
                for x in items or [None]:
                    add(group, path + "[]", x, feed, depth)
            else:
                add(group, path + "[]", {}, feed, depth)
                for x in items:
                    for k, y in x.items():
                        walk(group, y, f"{path}[].{k}", feed, depth + 1)
        else:
            add(group, path, v, feed, depth)

    for feed, recs in samples.items():
        for r in recs:
            g = str(r.get("kind") or r.get("type") or "record")
            gi = groups.setdefault(g, dict(records=0, feeds={}))
            gi["records"] += 1
            gi["feeds"][feed] = gi["feeds"].get(feed, 0) + 1
            examples.setdefault(g, {}).setdefault(feed, r)
            add(g, "$", r, feed, 0)
            walk(g, r, "", feed, 1)
    pref = ["upsert", "rate", "delete"]
    order = {g: i for i, g in enumerate(sorted(groups, key=lambda g: (pref.index(g) if g in pref else 9, -groups[g]["records"])))}
    groups = {g: groups[g] for g in sorted(groups, key=order.get)}
    out = sorted(fields.values(), key=lambda f: (order[f["group"]], f["path"] != "$", f["path"]))
    for f in out:
        f["types"], f["feeds"] = sorted(f["types"]) or ["null"], sorted(f["feeds"], key=list(FEED_KINDS).index)
    return out, groups, examples


def _norm(s):
    return re.sub(r"[^a-z0-9$]", "", s.lower())


def _leaf_parent(path):
    if path == "$":
        return "$", ""
    if path.endswith("[]") and "." not in path.rsplit("[]", 1)[0].split("[]")[-1]:
        base = path[:-2]
        return base.split(".")[-1].split("[]")[-1] or base, path
    head, _, leaf = path.rpartition(".")
    return leaf, head


def _name_score(col, leaf):
    a, b = _norm(col), _norm(leaf)
    if a == b:
        return 1.0
    if any(a in g and b in g for g in SYNONYMS):
        return 0.9
    from difflib import SequenceMatcher
    return 0.8 * SequenceMatcher(None, a, b).ratio()


def _type_ok(coltype, ftypes):
    """True / False, or None when the sample held only nulls (nothing to judge by)."""
    ft = set(ftypes) - {"null"}
    if not ft:
        return None
    if coltype == "jsonb":
        return bool(ft & {"object", "array"})
    if coltype in NUM_TYPES:
        return ft <= {"number"}
    if coltype == "boolean":
        return ft == {"bool"}
    return ft <= {"string"}


def suggest(tbo, fields):
    """Score every TBO column against every supplier field; keep the five best per column.
    Auto-link only fields that sit where the table's data lives (or are near-certain), and use a field once per table
    unless the match is near-certain."""
    cands, pool = {}, []
    for t in tbo:
        ctx = CONTEXT.get(t["table"], [])
        for c in t["columns"]:
            if c["locked"]:
                continue
            key, scored = f"{t['table']}.{c['name']}", []
            for f in fields:
                leaf, parent = _leaf_parent(f["path"])
                ctx_s = 1.0 if (f["group"], parent) in ctx else 0.4 if any(f["group"] == g for g, _ in ctx) else 0.0
                if ctx_s == 0:
                    continue
                name_s = _name_score(c["name"], leaf)
                ok = _type_ok(c["type"], f["types"])
                # values that look like the column (e.g. kind = "delete" for deleted) break ties between equal names
                looks = any(isinstance(e, str) and len(_norm(e)) >= 4 and _norm(e)[:5] == _norm(c["name"])[:5] for e in f["examples"])
                score = round(min(1.0, 0.5 * name_s + 0.35 * ctx_s + 0.15 * (1.0 if ok else 0.7 if ok is None else 0.3)
                                  + (0.04 if looks else 0)), 3)
                note = NOTES.get((key, leaf)) or ("No values in the sample to check the type against" if ok is None
                                                 else None if ok else f"Convert {'/'.join(f['types'])} to {c['type']}")
                scored.append(dict(src=f["id"], score=score, note=note, _ctx=ctx_s))
            scored.sort(key=lambda x: -x["score"])
            for x in scored[:5]:
                pool.append((x["score"], key, t["table"], x))
            cands[key] = [{k: v for k, v in x.items() if k != "_ctx"} for x in scored[:5]]
    links, done, used = [], set(), set()
    for score, key, table, x in sorted(pool, key=lambda p: -p[0]):
        reuse_ok = score >= 0.9 or (key, _leaf_parent(x["src"].split(":", 1)[1])[0]) in NOTES   # designed double use
        if key in done or score < 0.7 or (x["_ctx"] < 1 and score < 0.9) or ((table, x["src"]) in used and not reuse_ok):
            continue
        done.add(key)
        used.add((table, x["src"]))
        links.append(dict(tbo=key, how="auto", src=x["src"], score=score, note=x["note"]))
    order = list(cands)
    return cands, sorted(links, key=lambda l: order.index(l["tbo"]))


def tbo_columns(c):
    with connect(c) as conn:
        rows = conn.execute(
            "SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = ANY(%s) ORDER BY table_name, ordinal_position",
            (c["schema"], list(MAP_TABLES))).fetchall()
        mapping = conn.execute("SELECT COALESCE(to_jsonb(s) -> 'mapping', 'null') FROM supplier s WHERE code = %s",
                               (c["_code"],)).fetchone()
    by = {}
    for t, col, typ, null in rows:
        by.setdefault(t, []).append(dict(name=col, type=typ, nullable=null == "YES", locked=col in SET_BY_TBO))
    return [dict(table=t, about=MAP_TABLES[t], columns=by[t], kinds=sorted({k for k, _ in CONTEXT.get(t, [])}),
                 ctx=[[k, p] for k, p in CONTEXT.get(t, [])])
            for t in MAP_TABLES if t in by], (mapping[0] if mapping else None)


async def supplier_schema(req):
    c = need_conn(req)
    code = req.match_info["code"]
    sups = [s for s in json.loads((await list_suppliers_rows(c)).decode()) if s["code"] == code]
    if not sups:
        return jerr(404, "unknown supplier")
    s = sups[0]
    feeds = s["feeds"] or ([dict(kind=k, url=s["base_url"].rstrip("/") + "/" + k) for k in FEED_KINDS] if s["base_url"] else [])
    res = await asyncio.gather(*(sample_feed(f["kind"], f["url"]) for f in feeds), return_exceptions=True)
    samples, status = {}, []
    for f, r in zip(feeds, res):
        if isinstance(r, Exception):
            msg = str(r) if isinstance(r, ValueError) else f"no answer ({why(r)})"
            status.append(dict(kind=f["kind"], url=f["url"], ok=False, error=msg))
        else:
            samples[f["kind"]] = r
            status.append(dict(kind=f["kind"], url=f["url"], ok=True, records=len(r)))
    fields, groups, examples = learn_fields(samples)
    tbo, saved = await run(tbo_columns, dict(c, _code=code))
    cands, auto = suggest(tbo, fields)
    return web.json_response(dict(supplier=dict(code=s["code"], name=s["name"], feeds=feeds), feeds=status, groups=groups,
                                  fields=fields, examples=examples, tbo=tbo, candidates=cands, suggested=auto, saved=saved))


async def list_suppliers_rows(c):
    def q():
        with connect(c) as conn:
            cols, rows = rows_out(conn.execute(
                "SELECT code, name, base_url, COALESCE(to_jsonb(s) -> 'feeds', '[]') AS feeds FROM supplier s"))
            return json.dumps([dict(zip(cols, r)) for r in rows]).encode()
    return await run(q)


async def save_mapping(req):
    c = need_conn(req)
    code = req.match_info["code"]
    b = await req.json()
    links = b.get("links")
    if not isinstance(links, list):
        return jerr(400, "links must be a list")
    clean = []
    for l in links:
        if not isinstance(l, dict) or not isinstance(l.get("tbo"), str) or not isinstance(l.get("src"), str):
            return jerr(400, "each link needs tbo and src")
        clean.append({k: l.get(k) for k in ("tbo", "src", "how", "score", "note")})
    doc = dict(links=clean, saved_at=datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"))

    def q():
        with connect(c) as conn:
            conn.execute("ALTER TABLE supplier ADD COLUMN IF NOT EXISTS mapping jsonb")
            return conn.execute("UPDATE supplier SET mapping = %s WHERE code = %s", (Jsonb(doc), code)).rowcount
    if not await run(q):
        return jerr(404, "unknown supplier")
    return web.json_response(dict(ok=True, **doc))


# ------------------------------------------------------------------ sync runner
# Batch and stream feeds are always on: one background task per enabled supplier feed, started and stopped
# to match the supplier table. The whole database is read only when someone presses Refresh.
# For now each runner reads its feed and keeps its position and counts; the merge into TBO's tables plugs in
# at Runner.apply().
BATCH_EVERY = 10          # seconds between batch pulls once the backlog is read
BATCH_PAGE = 1000
RECONCILE_EVERY = 5


def _summary(e):
    k = e.get("kind")
    if k == "rate":
        o = e.get("offer") or {}
        p = o.get("price")
        return dict(kind=k, id=e.get("offer_id"), text=f"{e.get('room_listing_id') or ''}"
                    + (f" · {p} {o.get('currency') or ''}".rstrip() if p is not None else ""))
    if k == "upsert":
        return dict(kind=k, id=e.get("listing_id"), text=(e.get("hotel") or {}).get("name") or "")
    return dict(kind=k or "?", id=e.get("listing_id") or e.get("offer_id"), text="")


class Runner:
    """One feed of one supplier: what it has read and where it is."""

    def __init__(self, code, kind, url):
        self.code, self.kind, self.url = code, kind, url
        self.task = None
        self.status = "idle"          # batch/stream: starting | live | waiting | retrying | stopped; db: idle | reading | done | error
        self.error = None
        self.position = None          # supplier change-log position read up to
        self.supplier_position = None
        self.read = 0
        self.counts = {}
        self.started_at = None
        self.last_event_at = None
        self.last_pull_at = None
        self.last_pull_n = None
        self.next_pull_at = None
        self.hist = []                # (time, n) over the last minute, for the rate
        self.tail = []                # the last few events
        self.progress = None          # db refresh: (read, total)
        self.result = None            # db refresh: what the last one read

    def apply(self, events):
        """Where the merge goes. Today: count and remember the last few."""
        now = time.time()
        for e in events:
            k = e.get("kind") or "?"
            self.counts[k] = self.counts.get(k, 0) + 1
        self.read += len(events)
        if events:
            self.last_event_at = now
            self.hist.append((now, len(events)))
            self.tail = ([_summary(e) for e in events[-6:]][::-1] + self.tail)[:6]

    def rate(self):
        now = time.time()
        self.hist = [(t, n) for t, n in self.hist if now - t <= 60]
        if not self.hist:
            return 0.0
        span = max(10.0, min(60.0, now - (self.started_at or now)))
        return round(sum(n for _, n in self.hist) / span, 2)

    def out(self):
        return dict(code=self.code, kind=self.kind, url=self.url, status=self.status, error=self.error,
                    position=self.position, supplier_position=self.supplier_position, read=self.read, counts=self.counts,
                    started_at=self.started_at, last_event_at=self.last_event_at, last_pull_at=self.last_pull_at,
                    last_pull_n=self.last_pull_n, next_pull_at=self.next_pull_at, per_sec=self.rate(), tail=self.tail,
                    progress=self.progress, result=self.result, now=time.time())


class Sync:
    def __init__(self):
        self.runners = {}             # (code, kind) -> Runner
        self.kick = asyncio.Event()
        self.loop_task = None

    def get(self, code, kind, url):
        r = self.runners.get((code, kind))
        if r is None or r.url != url:
            if r and r.task:
                r.task.cancel()
            r = self.runners[(code, kind)] = Runner(code, kind, url)
        return r

    async def run(self):
        while True:
            try:
                await self.reconcile()
            except Exception as e:                       # no database yet, or it is down: try again later
                print("sync: " + str(e), flush=True)
            try:
                await asyncio.wait_for(self.kick.wait(), RECONCILE_EVERY)
            except asyncio.TimeoutError:
                pass
            self.kick.clear()

    async def reconcile(self):
        c = load_conn()
        if not c:
            rows = []
        else:
            def q():
                with connect(c) as conn:
                    return conn.execute("SELECT code, enabled, COALESCE(to_jsonb(s) -> 'feeds', '[]') FROM supplier s").fetchall()
            rows = await run(q)
        want = {}
        for code, enabled, feeds in rows:
            for f in feeds or []:
                if f.get("kind") in FEED_KINDS:
                    want[(code, f["kind"])] = (f["url"], enabled)
        for key, r in list(self.runners.items()):
            if key not in want:
                if r.task:
                    r.task.cancel()
                del self.runners[key]
        for (code, kind), (url, enabled) in want.items():
            r = self.get(code, kind, url)
            if kind == "db":
                continue
            alive = r.task and not r.task.done()
            if enabled and not alive:
                r.task = asyncio.create_task((self.batch if kind == "batch" else self.stream)(r))
            elif not enabled:
                if alive:
                    r.task.cancel()
                r.status = "stopped"

    async def batch(self, r):
        r.started_at, r.status, r.error = time.time(), "starting", None
        fails = 0
        async with ClientSession(timeout=ClientTimeout(total=20)) as s:
            while True:
                try:
                    if r.position is None:                   # first start: begin at the supplier's current position
                        async with s.get(_with_query(r.url, since=0, limit=1)) as resp:
                            r.position = (await resp.json(content_type=None)).get("position") or 0
                    async with s.get(_with_query(r.url, since=r.position, limit=BATCH_PAGE)) as resp:
                        if resp.status != 200:
                            raise ValueError(f"answered HTTP {resp.status}")
                        body = await resp.json(content_type=None)
                    ev = [e for e in body.get("events", []) if isinstance(e, dict)]
                    r.apply(ev)
                    r.position = body.get("next", r.position)
                    r.supplier_position = body.get("position")
                    r.last_pull_at, r.last_pull_n, r.error, fails = time.time(), len(ev), None, 0
                    if body.get("has_more"):
                        r.status, r.next_pull_at = "live", None
                        continue
                    r.status, r.next_pull_at = "waiting", time.time() + BATCH_EVERY
                    await asyncio.sleep(BATCH_EVERY)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    fails += 1
                    r.status, r.error = "retrying", str(e) if isinstance(e, ValueError) else f"no answer ({why(e)})"
                    r.next_pull_at = time.time() + min(30, 2 ** fails)
                    await asyncio.sleep(min(30, 2 ** fails))

    async def stream(self, r):
        r.started_at, r.status, r.error = time.time(), "starting", None
        fails = 0
        while True:
            try:
                url = r.url if r.position is None else _with_query(r.url, since=r.position)
                hdrs = {"Accept": "text/event-stream"}
                if r.position is not None:
                    hdrs["Last-Event-ID"] = str(r.position)
                async with ClientSession(timeout=ClientTimeout(total=None, sock_connect=5, sock_read=60)) as s:
                    async with s.get(url, headers=hdrs) as resp:
                        if resp.status != 200 or "text/event-stream" not in resp.headers.get("Content-Type", ""):
                            raise ValueError(f"not an event stream (HTTP {resp.status})")
                        r.status, r.error, fails = "live", None, 0
                        eid = data = None
                        while True:
                            line = await resp.content.readline()
                            if not line:
                                raise ValueError("stream closed by the supplier")
                            t = line.decode(errors="replace").rstrip("\r\n")
                            if t.startswith(":"):
                                m = re.search(r"position (\d+)", t)
                                if m:
                                    if r.position is None:
                                        r.position = int(m.group(1))
                                    r.supplier_position = int(m.group(1))
                            elif t.startswith("id:"):
                                eid = t[3:].strip()
                            elif t.startswith("data:"):
                                data = t[5:].strip()
                            elif t == "" and data is not None:
                                try:
                                    d = json.loads(data)
                                except json.JSONDecodeError:
                                    d = None
                                if isinstance(d, dict):
                                    r.apply([d])
                                if eid and eid.isdigit():
                                    r.position = int(eid)
                                    r.supplier_position = max(r.supplier_position or 0, r.position)
                                eid = data = None
            except asyncio.CancelledError:
                raise
            except Exception as e:
                fails += 1
                r.status, r.error = "retrying", str(e) if isinstance(e, ValueError) else f"no answer ({why(e)})"
                await asyncio.sleep(min(30, 2 ** fails))

    async def refresh_db(self, r):
        """Read the whole dump once."""
        r.status, r.error, r.progress = "reading", None, (0, None)
        t0 = time.time()
        head, counts, total = {}, {}, None
        try:
            async with ClientSession(timeout=ClientTimeout(total=None, sock_connect=5, sock_read=30)) as s:
                async with s.get(r.url) as resp:
                    if resp.status != 200:
                        raise ValueError(f"answered HTTP {resp.status}")
                    n = 0
                    async for line in resp.content:
                        if not line.strip():
                            continue
                        d = json.loads(line)
                        typ = d.get("type") if isinstance(d, dict) else None
                        if typ == "header":
                            head = d
                            total = (d.get("hotels") or 0) + (d.get("offers") or 0)
                        elif typ == "end":
                            break
                        elif isinstance(d, dict):
                            k = d.get("kind") or "?"
                            counts[k] = counts.get(k, 0) + 1
                            n += 1
                            if n % 250 == 0:
                                r.progress = (n, total)
                                await asyncio.sleep(0)
            r.progress = None
            r.result = dict(at=time.time(), seconds=round(time.time() - t0, 2), hotels=counts.get("upsert", 0),
                            offers=counts.get("rate", 0), position=head.get("position"), records=sum(counts.values()))
            r.status = "done"
        except asyncio.CancelledError:
            raise
        except Exception as e:
            r.progress, r.status = None, "error"
            r.error = str(e) if isinstance(e, ValueError) else f"no answer ({why(e)})"


SYNC = Sync()


async def sync_state(req):
    return web.json_response([r.out() for r in sorted(SYNC.runners.values(), key=lambda r: (r.kind, r.code))])


async def refresh_db(req):
    code = req.match_info["code"]
    await SYNC.reconcile()
    r = SYNC.runners.get((code, "db"))
    if r is None:
        return jerr(404, f"{code} has no whole-database feed")
    if r.status == "reading":
        return jerr(409, "A refresh is already running")
    r.status = "reading"                                  # before the task starts, so a second click is refused
    r.task = asyncio.create_task(SYNC.refresh_db(r))
    return web.json_response(r.out())


async def start_sync(app):
    SYNC.loop_task = asyncio.create_task(SYNC.run())


async def stop_sync(app):
    for r in SYNC.runners.values():
        if r.task:
            r.task.cancel()
    if SYNC.loop_task:
        SYNC.loop_task.cancel()


async def img(req):
    c = load_conn()
    if not c:
        raise web.HTTPNotFound()
    folder = c.get("photos") or os.environ.get("PHOTOS_DIR", "")
    if not folder or folder.startswith(("http://", "https://")):
        raise web.HTTPNotFound()
    folder = os.path.realpath(os.path.join(HERE, folder) if not os.path.isabs(folder) else folder)
    path = os.path.realpath(os.path.join(folder, req.match_info["file"]))
    if not path.startswith(folder + os.sep) or not os.path.isfile(path):
        raise web.HTTPNotFound()
    return web.FileResponse(path)


async def index(req):
    return web.FileResponse(os.path.join(WEB, "index.html"), headers={"Cache-Control": "no-cache"})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8810)
    a = ap.parse_args()
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/api/connection", get_connection)
    app.router.add_post("/api/connection/test", test_connection)
    app.router.add_post("/api/connection", put_connection)
    app.router.add_delete("/api/connection", delete_connection)
    app.router.add_get("/api/overview", overview)
    app.router.add_get("/api/hotels", hotels)
    app.router.add_get("/api/hotel/{id}", hotel)
    app.router.add_get("/api/tables", tables)
    app.router.add_get("/api/table/{name}", table)
    app.router.add_post("/api/sql", run_sql)
    app.router.add_get("/api/suppliers", list_suppliers)
    app.router.add_post("/api/suppliers/probe", probe_supplier)
    app.router.add_post("/api/suppliers/feed-check", feed_check)
    app.router.add_post("/api/suppliers", add_supplier)
    app.router.add_patch("/api/suppliers/{code}", patch_supplier)
    app.router.add_delete("/api/suppliers/{code}", delete_supplier)
    app.router.add_get("/api/suppliers/{code}/schema", supplier_schema)
    app.router.add_put("/api/suppliers/{code}/mapping", save_mapping)
    app.router.add_get("/api/sync", sync_state)
    app.router.add_post("/api/suppliers/{code}/refresh", refresh_db)
    app.router.add_get("/img/{file}", img)
    app.on_startup.append(start_sync)
    app.on_cleanup.append(stop_sync)
    print(f"SupplierSync console on http://{a.host}:{a.port}", flush=True)
    web.run_app(app, host=a.host, port=a.port, print=None)


if __name__ == "__main__":
    main()
