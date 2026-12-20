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
    return web.json_response({"ok": True})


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
    app.router.add_get("/img/{file}", img)
    print(f"SupplierSync console on http://{a.host}:{a.port}", flush=True)
    web.run_app(app, host=a.host, port=a.port, print=None)


if __name__ == "__main__":
    main()
