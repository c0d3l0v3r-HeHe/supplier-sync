"""
SupplierSync developer console.

  python dashboard/server.py [--host 127.0.0.1] [--port 8810]

Starts with no database. Connect one in Settings (a PostgreSQL URL: local, Docker, Supabase, ...) and the
console reads the TBO schema in it. The connection is kept in dashboard/data/connection.json (git-ignored);
the password is never sent back to the browser.

  GET    /api/connection           current connection (password hidden), or connected=false
  POST   /api/connection/test      try a URL + schema without saving
  POST   /api/connection           test, then save
  DELETE /api/connection           forget the connection (the console's only; the system keeps its database)
  (POST /api/connection with system=true also makes it the database of every service: CONFIG_DIR/database.url)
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
  GET    /api/sync                 every feed, the newest merge job of each supplier, totals (from the ingestor)
  POST   /api/suppliers/<code>/merge    merge the supplier's whole database; POST /api/jobs/<id>/cancel and /confirm
  GET    /api/reviews              unsure matches; POST: {listing_id, tbo_hotel_id, decision: same | different}
  GET    /api/tours                sightseeing suppliers; POST /api/tours/<code>/merge
  GET    /api/sync-settings        how the ingestor reads feeds: {"read_ahead": 1-8}; PUT the same to change it (kept in TBO's meta table)
  GET    /api/models               hotel model versions (from the trainer); POST /api/models/train, /rollback,
                                 /api/models/<v>/activate, /api/models/<v>/test-real
  GET    /api/computers            other computers running workers (node agents), their workers and partitions, this computer's
                                 workers, install commands; POST /api/computers/scan {subnet}: find node agents on the network
  POST   /api/computers            add one by address {address}; POST /api/computers/<id>/pair {code}, /image, /remove;
                                 PUT /api/computers/<id>/workers {count}
Agent port (AGENT_PORT, 8880; published at MAIN_HOST only by docker-compose.remote.yml, never the pages above):
  POST   /agent/poll               node agents call in every few seconds: who they are, how their workers are -> what is wanted
  GET    /img/<file>               photo files, when Settings names a local photo folder
"""
import argparse
import secrets
import hashlib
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
INGESTOR, TOURS = os.environ.get("INGESTOR", "http://localhost:8820"), os.environ.get("TOURS", "http://localhost:8850")
TRAINER = os.environ.get("TRAINER", "http://localhost:8860")    # hotel model versions
CONN_FILE = os.path.join(DATA, "connection.json")
# The database of the whole system. docker compose mounts the shared volume tbo-config at CONFIG_DIR; every service
# reads CONFIG_DIR/database.url when it starts and starts again on the new database when the file changes.
# No file: the services use TBO_DATABASE_URL from .env, or the bundled database (the console's TBO_URL).
SYS_FILE = os.path.join(os.environ["CONFIG_DIR"], "database.url") if os.environ.get("CONFIG_DIR") else ""
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
CODE = re.compile(r"^[A-Za-z0-9_-]{1,16}$")
EXPECTED = ["meta", "hotel", "room_type", "photo", "amenity", "supplier", "supplier_listing", "supplier_room",
            "offer", "review_queue", "sync_state"]
SQL_ROWS, SQL_TIMEOUT_MS = 500, 5000


# ------------------------------------------------------------------ connection settings
def load_conn():
    try:
        with open(CONN_FILE) as f:
            c = json.load(f)
        return None if c.get("disconnected") else c     # Disconnect: stays off until Save & connect, even with TBO_URL set
    except (FileNotFoundError, json.JSONDecodeError):
        return dict(url=os.environ["TBO_URL"], schema="tbo", label="TBO") if os.environ.get("TBO_URL") else None      # docker compose: connected from the start


def save_conn(c):
    os.makedirs(DATA, exist_ok=True)
    tmp = CONN_FILE + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(c, f, indent=2)
    os.replace(tmp, CONN_FILE)


def system_url():
    if SYS_FILE:
        try:
            with open(SYS_FILE) as f:
                u = f.read().strip()
            if u:
                return u
        except FileNotFoundError:
            pass
    return os.environ.get("TBO_URL", "")


def save_system(url):
    tmp = SYS_FILE + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    with os.fdopen(fd, "w") as f:
        f.write(url + "\n")
    os.replace(tmp, SYS_FILE)


def public_system(console_url=None):
    """Which database the services use (password hidden), and whether the console looks at the same one."""
    u = urlsplit(system_url())
    return dict(switchable=bool(SYS_FILE), host=u.hostname, port=u.port or 5432, database=(u.path or "/").lstrip("/") or None,
                user=u.username, same=bool(console_url) and console_url == system_url())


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
    out = public(c) if c else {"connected": False, "photos_default": os.environ.get("PHOTOS_DIR", "")}
    return web.json_response(dict(out, system=public_system(c and c["url"]), env_url=masked(os.environ.get("TBO_URL", ""))))


def masked(url):
    """The URL with its password replaced by dots: what the browser may show for the .env database."""
    u = urlsplit(url)
    if not u.hostname:
        return ""
    who = (u.username or "") + (":••••••" if u.password else "")
    return f"{u.scheme}://{who}@{u.netloc.rsplit('@', 1)[-1]}{u.path}"


async def _body(req):
    try:
        b = await req.json()
    except Exception:
        raise web.HTTPBadRequest(text=json.dumps({"error": "JSON body expected"}), content_type="application/json")
    url = (b.get("url") or "").strip()
    schema = (b.get("schema") or "tbo").strip()
    if b.get("from_env"):                     # the Bundled preset: the URL docker compose gave the console from .env
        url = os.environ.get("TBO_URL", "")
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
        print(f"save connection to {urlsplit(url).hostname or '?'}: refused: {e}", flush=True)
        return web.json_response({"ok": False, "error": str(e)}, status=400)
    whole = bool(b.get("system")) and bool(SYS_FILE)
    if whole and (schema != "tbo" or "?" in url):
        return web.json_response({"ok": False, "error": "For the whole system use schema tbo and a URL without ?options"}, status=400)
    c = dict(url=url, schema=schema, label=(b.get("label") or "").strip(), photos=(b.get("photos") or "").strip(),
             saved_at=datetime.datetime.now().isoformat(timespec="seconds"))
    save_conn(c)
    switched = whole and url != system_url()
    if switched:
        save_system(url)                      # every service starts again on this database within seconds
    print(f"save connection to {c['label'] or urlsplit(url).hostname}: saved, whole system {'switched' if switched else 'unchanged'}", flush=True)
    return web.json_response(dict(ok=True, **info, connection=public(c), system=public_system(url), switched=switched))


async def delete_connection(req):
    save_conn({"disconnected": True})          # not just removed: without a file the console would use TBO_URL again
    return web.json_response({"connected": False, "system": public_system()})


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


# ------------------------------------------------------------------ the running system: ingestor, tour service and trainer
async def ask(base, path, method="GET", body=None):
    """Pass a request on. -> (status, answer)"""
    try:
        async with ClientSession(timeout=ClientTimeout(total=90)) as s:
            async with s.request(method, base + path, json=body) as r:
                return r.status, await r.json(content_type=None)
    except Exception as e:
        return 502, {"error": f"the service at {base} does not answer ({why(e)})"}


def passes(base, path, method="GET"):
    async def f(req):
        status, d = await ask(base, path.format(**req.match_info), method, await req.json() if method == "POST" and req.can_read_body else None)
        return web.json_response(d, status=status)
    return f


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


async def config(req):
    """search_port, and which supplier each photo host belongs to: suppliers' photos are links the browser cannot
    open, so the page shows them through the traveller site, which passes them on."""
    hosts, c = {}, load_conn()
    if c:
        def q():
            with connect(c) as conn:
                return conn.execute("SELECT code, base_url FROM supplier WHERE base_url IS NOT NULL").fetchall()
        try:
            hosts = {urlsplit(u).netloc: code for code, u in await asyncio.to_thread(q)}
        except psycopg.Error:
            pass
    return web.json_response(dict(search_port=os.environ.get("SEARCH_PORT", "8840"), photo_hosts=hosts))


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


# ------------------------------------------------------------------ other computers running workers (node agents, node-agent/)
MAIN_HOST = os.environ.get("MAIN_HOST", "")                 # this computer on the local network; empty: only this computer
AGENT_PORT = 8870                                           # the older inbound way: this console connects to the agent
CALL_PORT = int(os.environ.get("AGENT_PORT", 8880))         # the default way: agents call this console here
COMPUTERS_SQL = """CREATE TABLE IF NOT EXISTS computer (
    id serial PRIMARY KEY, address text NOT NULL UNIQUE, agent_id text, name text, token text, workers int NOT NULL DEFAULT 0,
    info jsonb NOT NULL DEFAULT '{}', added_at timestamptz NOT NULL DEFAULT now(), last_seen timestamptz);
ALTER TABLE computer ADD COLUMN IF NOT EXISTS mode text NOT NULL DEFAULT 'inbound';
ALTER TABLE computer ADD COLUMN IF NOT EXISTS key_hash text;
ALTER TABLE computer ADD COLUMN IF NOT EXISTS code_hash text;
ALTER TABLE computer ADD COLUMN IF NOT EXISTS tries int NOT NULL DEFAULT 0;
ALTER TABLE computer ADD COLUMN IF NOT EXISTS new_code boolean NOT NULL DEFAULT false;
ALTER TABLE computer ADD COLUMN IF NOT EXISTS delivered boolean NOT NULL DEFAULT false;
ALTER TABLE computer ADD COLUMN IF NOT EXISTS image_nonce int NOT NULL DEFAULT 0;
ALTER TABLE computer ADD COLUMN IF NOT EXISTS status jsonb"""     # = databases/tbo/db/computers.sql
SEEN_FOR = 15                                               # an agent that called within this many seconds counts as reachable
OFF = ("Workers on other computers are off. On this computer run  sh node-agent/remote.sh on  : it opens Kafka, TBO's database and the "
       "trainer to the local network, then this card can find and add computers.")


async def jbody(req):
    try:
        b = await req.json()
        return b if isinstance(b, dict) else {}
    except Exception:
        return {}


COMP_FILE = os.path.join(DATA, "computers.json")
COMP_COLS = ("address", "agent_id", "name", "token", "workers", "info", "mode", "key_hash", "delivered")


def computers_db(fn):
    """Run fn(conn) on TBO's database, with the computer table in place. The table is also kept in the console's own volume
    (computers.json): emptying TBO's database (tests do) must not make the console forget computers whose workers still run."""
    c = load_conn()
    if not c:
        raise web.HTTPConflict(text=json.dumps({"error": "No database connected"}), content_type="application/json")

    def q():
        with connect(c) as conn:
            conn.execute(COMPUTERS_SQL)
            if not conn.execute("SELECT 1 FROM computer LIMIT 1").fetchone() and os.path.exists(COMP_FILE):
                with open(COMP_FILE) as f:
                    for r in json.load(f):
                        r = {"mode": "inbound", "delivered": False, **r}
                        conn.execute(f"INSERT INTO computer ({', '.join(COMP_COLS)}) VALUES ({', '.join(['%s'] * len(COMP_COLS))}) "
                                     "ON CONFLICT (address) DO NOTHING", [r.get(k) if k != "info" else Jsonb(r.get(k) or {}) for k in COMP_COLS])
            out = fn(conn)
            rows = [dict(zip(COMP_COLS, r)) for r in conn.execute(f"SELECT {', '.join(COMP_COLS)} FROM computer ORDER BY id").fetchall()]
        os.makedirs(DATA, exist_ok=True)
        tmp = COMP_FILE + ".tmp"
        with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
            json.dump(rows, f, default=str)
        os.replace(tmp, COMP_FILE)
        return out
    return run(q)


def remote_config():
    """Where workers on another computer connect: this computer's Kafka, database and trainer, at MAIN_HOST."""
    u = urlsplit(os.environ.get("TBO_URL", ""))
    netloc = f"{u.username}:{u.password}@{MAIN_HOST}:{os.environ.get('TBO_DB_PORT', '5434')}"
    trainer = f"http://{MAIN_HOST}:{os.environ.get('TRAINER_PORT', '8860')}"
    return dict(kafka=f"{MAIN_HOST}:29092", database_url=urlunsplit((u.scheme, netloc, u.path, "options=-csearch_path%3Dtbo", "")),
                models_url=trainer, image_url=f"{trainer}/share/sync-worker.tar.gz", partitions=int(os.environ.get("PARTITIONS", 16)))


async def agent(address, path, method="GET", body=None, token=None, timeout=4):
    """Ask a node agent. -> (status, answer)"""
    try:
        async with ClientSession(timeout=ClientTimeout(total=timeout)) as s:
            async with s.request(method, f"http://{address}{path}", json=body,
                                 headers={"Authorization": f"Bearer {token}"} if token else None) as r:
                return r.status, await r.json(content_type=None)
    except Exception as e:
        return 0, {"error": f"{address} does not answer ({why(e)})"}


def agent_address(a):
    a = (a or "").strip().removeprefix("http://").rstrip("/")
    if not re.fullmatch(r"[A-Za-z0-9.-]+(:\d{1,5})?", a):
        raise web.HTTPBadRequest(text=json.dumps({"error": "an address like 192.168.1.20 or 192.168.1.20:8870"}), content_type="application/json")
    return a if ":" in a else f"{a}:{AGENT_PORT}"


async def list_computers(req):
    cols = ("id", "address", "agent_id", "name", "token", "workers", "info", "added_at", "last_seen", "mode", "delivered", "status", "age")

    def get(c):          # agents that called in but were never added are forgotten after 10 minutes
        c.execute("DELETE FROM computer WHERE mode = 'outbound' AND token IS NULL AND last_seen < now() - interval '10 minutes'")
        return [dict(zip(cols, r)) for r in c.execute(
            "SELECT id, address, agent_id, name, token, workers, info, added_at, last_seen, mode, delivered, status, "
            "extract(epoch FROM now() - last_seen) FROM computer ORDER BY id").fetchall()]
    rows = await computers_db(get)

    async def live(r):
        if r["mode"] == "outbound":                       # it calls this console: what it said last time
            r["reachable"] = r["age"] is not None and r["age"] < SEEN_FOR
            r["error"] = None if r["reachable"] else ("has not called for " + (f"{int(r['age'])} s" if r["age"] is not None else "a while")
                                                      + ": is its agent running and the remote switch on here?")
            r["pairing"] = bool(r["token"]) and not r["delivered"]
            r["paired"] = bool(r.pop("token")) and r["delivered"]
            st = dict(r.pop("status") or {})
            r["status"] = dict(st, name=st.get("name") or r["name"]) if r["paired"] else None
            r["waiting"] = not r["paired"] and not r["pairing"]
            return r
        r.pop("status", None)
        r["waiting"] = False
        if r["token"]:
            st, d = await agent(r["address"], "/status", token=r["token"])
        else:
            st, d = await agent(r["address"], "/hello")
        r["reachable"], r["status"] = st == 200, d if st == 200 else None
        r["error"] = None if st == 200 else d.get("error")
        if st == 401:
            r["error"] = "the agent no longer knows this console (unpaired on that computer): add it again"
        r["paired"] = bool(r.pop("token")) and st != 401
        return r
    rows = await asyncio.gather(*(live(r) for r in rows))
    seen = [r["id"] for r in rows if r["reachable"] and r["mode"] != "outbound"]
    if seen:
        await computers_db(lambda c: c.execute("UPDATE computer SET last_seen = now() WHERE id = ANY(%s)", (seen,)))
    remote_hosts = {w.get("hostname") for r in rows if r["status"] for w in r["status"].get("workers", [])}
    st, d = await ask(INGESTOR, "/status")
    owners = d.get("workers", []) if st == 200 else []
    local = [w for w in owners if w["worker"] not in remote_hosts]
    remote_running = sum((r["status"] or {}).get("running", 0) for r in rows if r["paired"])
    parts = int(os.environ.get("PARTITIONS", 16))
    base = f"http://{MAIN_HOST}:{os.environ.get('TRAINER_PORT', '8860')}" if MAIN_HOST else None
    return web.json_response(jsonable_deep(dict(
        on=bool(MAIN_HOST), main_host=MAIN_HOST, off_note=OFF, partitions=parts,
        subnet=".".join(MAIN_HOST.split(".")[:3]) + ".0/24" if MAIN_HOST.count(".") == 3 else "",
        install=dict(windows=f"irm {base}/install.ps1 | iex", unix=f"curl -fsS {base}/install.sh | sh") if base else None,
        call_url=f"http://{MAIN_HOST}:{CALL_PORT}" if MAIN_HOST else None,
        local=dict(workers=len(local), partitions=sum(len(w["partitions"]) for w in local), names=[w["worker"] for w in local]),
        remote_running=remote_running, total_workers=len(local) + remote_running, computers=rows)))


def jsonable_deep(v):
    if isinstance(v, dict):
        return {k: jsonable_deep(x) for k, x in v.items()}
    if isinstance(v, list):
        return [jsonable_deep(x) for x in v]
    return jsonable(v)


async def scan_computers(req):
    """Ask every address of a /24 network for a node agent: about 2 s. Docker Desktop on Windows cannot broadcast from a
    container, so this computer asks instead of listening."""
    if not MAIN_HOST:
        return jerr(409, OFF)
    sub = ((await jbody(req)).get("subnet") or ".".join(MAIN_HOST.split(".")[:3]) + ".0/24").strip()
    m = re.fullmatch(r"(\d{1,3}\.\d{1,3}\.\d{1,3})\.0/24", sub)
    if not m or any(int(x) > 255 for x in m.group(1).split(".")):
        return jerr(400, "a network like 192.168.1.0/24")
    known = await computers_db(lambda c: {r[0]: r[1] for r in c.execute("SELECT address, token IS NOT NULL FROM computer").fetchall()})
    sem = asyncio.Semaphore(128)

    async def one(i):
        a = f"{m.group(1)}.{i}:{AGENT_PORT}"
        async with sem:
            st, d = await agent(a, "/hello", timeout=1.5)
        if st == 200 and d.get("agent") == "supplier-sync-node-agent":
            return dict(d, address=a, added=a in known, paired_here=known.get(a, False))
    t = time.time()
    found = [x for x in await asyncio.gather(*(one(i) for i in range(1, 255))) if x]
    return web.json_response(dict(subnet=sub, seconds=round(time.time() - t, 1), found=found))


async def add_computer(req):
    a = agent_address((await jbody(req)).get("address"))
    st, d = await agent(a, "/hello")
    if st != 200 or d.get("agent") != "supplier-sync-node-agent":
        return jerr(502, d.get("error") or f"{a} is not a SupplierSync node agent")
    cid = await computers_db(lambda c: c.execute(
        "INSERT INTO computer (address, agent_id, name, info, last_seen) VALUES (%s, %s, %s, %s, now()) ON CONFLICT (address) DO UPDATE "
        "SET agent_id = EXCLUDED.agent_id, name = EXCLUDED.name, info = EXCLUDED.info, last_seen = now() RETURNING id",
        (a, d.get("id"), d.get("name"), Jsonb(d))).fetchone()[0])
    return web.json_response(dict(d, id=cid, address=a, agent_id=d.get("id")))


async def computer_row(req):
    cid = int(req.match_info["id"])
    r = await computers_db(lambda c: c.execute("SELECT address, token, workers, name FROM computer WHERE id = %s", (cid,)).fetchone())
    if not r:
        raise web.HTTPNotFound(text=json.dumps({"error": "no such computer"}), content_type="application/json")
    return cid, r


async def pair_computer(req):
    if not MAIN_HOST:
        return jerr(409, OFF)
    cid, (address, _, _, _) = await computer_row(req)
    code = str((await jbody(req)).get("code", "")).replace(" ", "")
    if address.startswith("agent:"):                       # it called in: check the code against what it sent, give it a token
        def q(c):
            r = c.execute("SELECT agent_id, name, code_hash, tries, token, new_code FROM computer WHERE id = %s FOR UPDATE", (cid,)).fetchone()
            agent_id, name, code_hash, tries, token, new_code = r
            if token:
                return 409, f"{name} is already paired"
            if new_code:
                return 429, f"too many wrong codes: {name} shows a new code within a few seconds; type that one"
            if not code_hash:
                return 409, f"{name} shows no code now: open its page (http://localhost:8871 there)"
            if not secrets.compare_digest(hashlib.sha256(f"{agent_id}:{code}".encode()).hexdigest(), code_hash):
                tries += 1
                if tries >= 5:
                    c.execute("UPDATE computer SET tries = 0, new_code = true WHERE id = %s", (cid,))
                    return 429, "too many wrong codes: that computer shows a new code in a few seconds"
                c.execute("UPDATE computer SET tries = %s WHERE id = %s", (tries, cid))
                return 403, "wrong code: type the 6 digits shown on that computer (http://localhost:8871 there)"
            c.execute("UPDATE computer SET token = %s, delivered = false, tries = 0, code_hash = NULL WHERE id = %s",
                      (secrets.token_urlsafe(24), cid))
            return 200, name
        st, out = await computers_db(q)
        if st != 200:
            return jerr(st, out)
        return web.json_response(dict(paired=True, name=out, image=None, note="it picks this up at its next call, within a few seconds, "
                                                                              "then downloads the worker image (about a minute)"))
    st, d = await agent(address, "/pair", "POST", dict(code=code, main_host=MAIN_HOST, console=f"SupplierSync console on {MAIN_HOST}",
                                                     main_url=f"http://{MAIN_HOST}:{os.environ.get('TRAINER_PORT', '8860')}"))
    if st != 200:
        return jerr(st or 502, d.get("error", "pairing failed"))
    tok = d.pop("token")
    await computers_db(lambda c: c.execute("UPDATE computer SET token = %s, name = %s, info = %s, last_seen = now() WHERE id = %s",
                                           (tok, d.get("name"), Jsonb(d), cid)))
    st, cfg = await agent(address, "/config", "POST", remote_config(), token=tok)
    if st != 200:
        return jerr(st or 502, "paired, but the agent refused the connection details: " + cfg.get("error", ""))
    img = None
    if not (cfg.get("image") or {}).get("present"):                         # a new computer: send it the worker image straight away
        _, img = await agent(address, "/image", "POST", {}, token=tok)
    return web.json_response(dict(paired=True, name=d.get("name"), image=img))


async def computer_image(req):
    cid, (address, tok, _, _) = await computer_row(req)
    if address.startswith("agent:"):
        await computers_db(lambda c: c.execute("UPDATE computer SET image_nonce = image_nonce + 1 WHERE id = %s", (cid,)))
        return web.json_response(dict(image=dict(state="asked", note="it downloads the worker image again at its next call")))
    st, d = await agent(address, "/image", "POST", {"url": remote_config()["image_url"]} if MAIN_HOST else {}, token=tok)
    return web.json_response(d, status=st or 502)


async def computer_workers(req):
    cid, (address, tok, _, _) = await computer_row(req)
    try:
        n = int((await jbody(req)).get("count"))
    except (TypeError, ValueError):
        n = -1
    if not 0 <= n <= 16:
        return jerr(400, "workers on one computer: 0 to 16")
    await computers_db(lambda c: c.execute("UPDATE computer SET workers = %s WHERE id = %s", (n, cid)))
    if address.startswith("agent:"):                       # it reads this at its next call
        st = await computers_db(lambda c: c.execute("SELECT status FROM computer WHERE id = %s", (cid,)).fetchone()[0]) or {}
        mx = int((st.get("limits") or {}).get("max_workers", n))
        return web.json_response(dict(wanted=n, allowed=min(n, mx), limited_by_owner=n > mx, note="applied at its next call, within a few seconds"))
    if MAIN_HOST:                                                          # the address may have changed since pairing
        await agent(address, "/config", "POST", remote_config(), token=tok)
    st, d = await agent(address, "/workers", "PUT", {"count": n}, token=tok, timeout=60)
    return web.json_response(d, status=st or 502)


async def remove_computer(req):
    cid, (address, tok, _, name) = await computer_row(req)
    if address.startswith("agent:"):                       # at its next call it hears it was removed and stops its workers
        await computers_db(lambda c: c.execute("DELETE FROM computer WHERE id = %s", (cid,)))
        return web.json_response(dict(removed=True, workers_stopped="at its next call, within a few seconds"))
    st, d = (await agent(address, "/unpair", "POST", {}, token=tok, timeout=60)) if tok else (200, {})
    if st not in (200, 401) and not req.query.get("force"):
        return jerr(st or 502, f"{name or address} did not stop its workers ({d.get('error', '')}); remove anyway with force, then stop them there")
    await computers_db(lambda c: c.execute("DELETE FROM computer WHERE id = %s", (cid,)))
    return web.json_response(dict(removed=True, workers_stopped=st == 200))


_image_id = {"at": 0.0, "id": None}


async def worker_image_id():
    """The exported worker image's id (node-agent/share/sync-worker.id, served by the trainer): agents re-download when it changes."""
    if time.time() - _image_id["at"] > 30:
        st, _ = 0, None
        try:
            async with ClientSession(timeout=ClientTimeout(total=3)) as s:
                async with s.get(f"{TRAINER}/share/sync-worker.id") as r:
                    if r.status == 200:
                        _image_id["id"] = (await r.text()).strip() or None
        except Exception:
            pass
        _image_id["at"] = time.time()
    return _image_id["id"]


async def agent_poll(req):
    """A node agent calls in (every ~3 s). Not paired: it is listed as waiting, and gets nothing but 'waiting'. Paired (the admin
    typed its code here): it gets its token once, then with that token what is wanted: workers, addresses, the worker image."""
    if not MAIN_HOST:
        return jerr(409, "workers on other computers are off on the main computer")
    b = await jbody(req)
    agent_id, key = str(b.get("agent_id") or ""), str(b.get("key") or "")
    code_hash, hello = b.get("code_hash"), b.get("hello") if isinstance(b.get("hello"), dict) else {}
    if not re.fullmatch(r"[a-z0-9]{2,16}", agent_id) or not 20 <= len(key) <= 200:
        return jerr(400, "agent_id and key are needed")
    if code_hash is not None and not re.fullmatch(r"[0-9a-f]{64}", str(code_hash)):
        return jerr(400, "code_hash: 64 hex digits")
    token = req.headers.get("Authorization", "").removeprefix("Bearer ").strip() or None
    kh, address = hashlib.sha256(key.encode()).hexdigest(), f"agent:{agent_id}"
    name = str(hello.get("name") or agent_id)[:40]
    info = {k: hello.get(k) for k in ("os", "os_type", "cores", "memory", "docker", "version", "name", "id")}
    status = b.get("status") if isinstance(b.get("status"), dict) else None

    def q(c):
        r = c.execute("SELECT id, key_hash, token, delivered, workers, new_code, image_nonce FROM computer WHERE address = %s FOR UPDATE",
                      (address,)).fetchone()
        if token:                                            # paired: only with its own token and key
            if not r or not r[2] or not r[3] or r[1] != kh or not secrets.compare_digest(token, r[2]):
                return 401, dict(state="removed", error="not paired with this console: it was removed here")
            c.execute("UPDATE computer SET last_seen = now(), name = %s, info = %s, status = %s WHERE id = %s",
                      (name, Jsonb(info), Jsonb(status) if status is not None else None, r[0]))
            return 200, dict(state="paired", wanted=r[4], nonce=r[6])
        if not r:
            c.execute("INSERT INTO computer (address, agent_id, name, info, mode, key_hash, code_hash, last_seen) "
                      "VALUES (%s, %s, %s, %s, 'outbound', %s, %s, now())", (address, agent_id, name, Jsonb(info), kh, code_hash))
            return 200, dict(state="waiting")
        cid, row_kh, tok, delivered = r[0], r[1], r[2], r[3]
        if row_kh != kh:                                     # another install with the same id: only while nobody is paired
            if tok:
                return 409, dict(error="this agent id is paired with another install: give this one another id (reinstall)")
            c.execute("UPDATE computer SET key_hash = %s WHERE id = %s", (kh, cid))
        if tok and not delivered:                            # the admin typed the right code since its last call: hand over the token
            c.execute("UPDATE computer SET delivered = true, last_seen = now(), name = %s, info = %s WHERE id = %s", (name, Jsonb(info), cid))
            return 200, dict(state="paired", token=tok, wanted=r[4], nonce=r[6])
        if tok and delivered:                                # it had a token and lost it: unpaired on that computer
            c.execute("UPDATE computer SET token = NULL, delivered = false, workers = 0, status = NULL WHERE id = %s", (cid,))
        old_hash = c.execute("SELECT code_hash FROM computer WHERE id = %s", (cid,)).fetchone()[0]
        if r[5] and code_hash == old_hash:                   # too many wrong codes: it must show a new one first
            c.execute("UPDATE computer SET last_seen = now() WHERE id = %s", (cid,))
            return 200, dict(state="waiting", new_code=True)
        c.execute("UPDATE computer SET last_seen = now(), name = %s, info = %s, code_hash = %s, mode = 'outbound', new_code = false "
                  "WHERE id = %s", (name, Jsonb(info), code_hash, cid))
        return 200, dict(state="waiting")
    st, out = await computers_db(q)
    if st != 200:
        return web.json_response(out, status=st)
    if out["state"] == "paired":                             # only now: where to connect, with the database password
        cfg = remote_config()
        out.update(config=cfg, console=f"SupplierSync console on {MAIN_HOST}", main_host=MAIN_HOST,
                   image=dict(url=cfg["image_url"], id=await worker_image_id(), nonce=out.pop("nonce")))
    return web.json_response(out)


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
    app.router.add_post("/api/suppliers/{code}/merge", passes(INGESTOR, "/merge/{code}", "POST"))
    app.router.add_post(r"/api/jobs/{id:\d+}/cancel", passes(INGESTOR, "/jobs/{id}/cancel", "POST"))
    app.router.add_post(r"/api/jobs/{id:\d+}/confirm", passes(INGESTOR, "/jobs/{id}/confirm-removals", "POST"))
    app.router.add_get("/api/reviews", passes(INGESTOR, "/reviews"))
    app.router.add_post("/api/reviews", passes(INGESTOR, "/reviews", "POST"))
    app.router.add_get("/api/tours", passes(TOURS, "/status"))
    app.router.add_post("/api/tours/{code}/merge", passes(TOURS, "/merge/{code}", "POST"))
    app.router.add_get("/api/sync-settings", get_sync_settings)
    app.router.add_put("/api/sync-settings", put_sync_settings)
    app.router.add_get("/api/models", passes(TRAINER, "/status"))
    app.router.add_post("/api/models/train", passes(TRAINER, "/train", "POST"))
    app.router.add_post("/api/models/rollback", passes(TRAINER, "/rollback", "POST"))
    app.router.add_post(r"/api/models/{v:\d+}/activate", passes(TRAINER, "/models/{v}/activate", "POST"))
    app.router.add_post(r"/api/models/{v:\d+}/test-real", passes(TRAINER, "/models/{v}/test-real", "POST"))
    app.router.add_get("/api/computers", list_computers)
    app.router.add_post("/api/computers/scan", scan_computers)
    app.router.add_post("/api/computers", add_computer)
    app.router.add_post(r"/api/computers/{id:\d+}/pair", pair_computer)
    app.router.add_post(r"/api/computers/{id:\d+}/image", computer_image)
    app.router.add_put(r"/api/computers/{id:\d+}/workers", computer_workers)
    app.router.add_post(r"/api/computers/{id:\d+}/remove", remove_computer)
    app.router.add_get("/api/config", config)
    app.router.add_get("/img/{file}", img)
    calls = web.Application()                             # what other computers' agents reach; nothing else is on this port
    calls.router.add_post("/agent/poll", agent_poll)
    calls.router.add_get("/agent/hello", lambda _: web.json_response({"console": "supplier-sync", "on": bool(MAIN_HOST)}))

    async def serve():
        for application, port in ((app, a.port), (calls, CALL_PORT)):
            r = web.AppRunner(application)
            await r.setup()
            await web.TCPSite(r, a.host, port).start()
        print(f"SupplierSync console on http://{a.host}:{a.port}; node agents call it on port {CALL_PORT}", flush=True)
        await asyncio.Event().wait()
    asyncio.run(serve())


if __name__ == "__main__":
    main()
