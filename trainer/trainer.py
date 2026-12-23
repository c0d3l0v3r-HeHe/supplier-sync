"""
Hotel model versions: retrain from the review queue, test, activate, roll back.     python trainer.py   (port 8860)

A retrain makes a CANDIDATE and never switches the matcher: a person compares it with the active model and presses Activate.
The workers check the active version between batches (model_activation) and switch there. New changes use the new model at
once; hotels already linked are decided again at the next full merge.

  GET  /status                    active version, versions with their scores, review decisions available, the running job
  POST /train                     train a candidate on the simulated set + people's review decisions (at least MIN_DECISIONS)
  POST /models/{v}/activate       make version v the active one            {"by": "who"}  (optional)
  POST /rollback                  undo the last activation (again: the one before it), down to version 1
  POST /models/{v}/test-real      score version v on real hotels (OpenStreetMap <-> Wikidata); kept with the version
  GET  /models/active             {"version": v}: the version every worker should use
  GET  /models/{v}/file           the model file of version v: workers on other computers load models from here (MODELS_URL)
  GET  /install.sh, /install.ps1  one-line install of the node agent on another computer (Linux/macOS, Windows)
  GET  /share/{file}              the images other computers need (node-agent.tar.gz, sync-worker.tar.gz, and sync-worker.id, the
                                  worker image's id: agents download the image again when it changes; node-agent/remote.sh)

What is known about each version (scores, decisions used, parent) is kept next to its model file, in the models volume
(hotel_model_v<N>.meta.json, also for version 1), and copied into TBO's database. A new or reset database therefore gets the
descriptions back from the volume: emptying TBO's database does not lose them.
"""
import asyncio
import json
import os
import time
from pathlib import Path

import numpy as np
import psycopg
from aiohttp import web
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

import matchlib as ml

DB = os.environ["DATABASE_URL"]
MODELS = Path(os.environ.get("MODELS_DIR", "/models"))
BUILTIN = Path(os.environ.get("BUILTIN_MODEL", "/app/model/hotel_model.json"))
SCHEMA = Path(os.environ.get("MODELS_SQL", "/app/models.sql"))
MIN_DECISIONS = int(os.environ.get("MIN_DECISIONS", 50))
SHARE = Path(os.environ.get("SHARE_DIR", "/share"))
MAIN_HOST, PORT = os.environ.get("MAIN_HOST", ""), os.environ.get("TRAINER_PORT", "8860")
CALL_PORT = os.environ.get("AGENT_PORT", "8880")                 # where node agents call the console (docker-compose.remote.yml)
HELD_OUT = 0.2                                                   # share of decisions kept out of training, to score the candidate on


def q(sql, args=(), one=False):
    with psycopg.connect(DB, row_factory=dict_row, autocommit=True) as c:
        cur = c.execute(sql, args)
        rows = cur.fetchall() if cur.description else []
    return (rows[0] if rows else None) if one else rows


def file_of(v):
    return BUILTIN if v == 1 else MODELS / f"hotel_model_v{v}.json"


def active():
    r = q("SELECT version FROM model_activation ORDER BY id DESC LIMIT 1", one=True)
    return r["version"] if r else 1


def meta_file(v):
    return MODELS / f"hotel_model_v{v}.meta.json"


def shipped_meta():
    """Version 1's description as shipped with the worker image (thresholds, training, its scores when they were measured)."""
    try:
        return {k: x for k, x in json.loads(BUILTIN.with_name("hotel_model.meta.json").read_text()).items() if x is not None}
    except (OSError, ValueError):
        return {}


def kept_meta(v):
    """What the models volume keeps about version v: survives a new or emptied TBO database."""
    try:
        return json.loads(meta_file(v).read_text())
    except (OSError, ValueError):
        return {}


def meta_of(v, db_meta=None):
    """Shipped (v1) < TBO's database < the models volume: the volume is written last by every change, so it wins."""
    if db_meta is None:
        r = q("SELECT meta FROM model_version WHERE version = %s", (v,), one=True)
        db_meta = r["meta"] if r else {}
    return {**(shipped_meta() if v == 1 else {}), **(db_meta or {}), **kept_meta(v), "version": v}


def set_meta(v, **kw):
    m = {**meta_of(v), **kw}
    MODELS.mkdir(parents=True, exist_ok=True)
    tmp = meta_file(v).with_suffix(".tmp")
    tmp.write_text(json.dumps(m, indent=2))
    tmp.replace(meta_file(v))                                 # the volume first: it is what survives
    q("UPDATE model_version SET meta = %s WHERE version = %s", (Jsonb(m), v))


_synced = 0.0


def sync(force=False):
    """Make TBO's database agree with the models volume. Runs at start and again (at most every 10 s) when the status is read,
    so a database that was emptied or made new since gets version 1's description and the retrained versions back."""
    global _synced
    if not force and time.time() - _synced < 10:
        return
    with psycopg.connect(DB, autocommit=True) as c:
        c.execute(SCHEMA.read_text())                         # safe to run again; also creates version 1's row
    q("UPDATE model_version SET meta = %s WHERE version = 1 AND meta IS DISTINCT FROM %s", (Jsonb(meta_of(1)),) * 2)
    have = {r["version"] for r in q("SELECT version FROM model_version")}
    for f in sorted(MODELS.glob("hotel_model_v*.json")):
        stem = f.name[len("hotel_model_v"):-len(".json")]
        if not stem.isdigit() or int(stem) in have or int(stem) == 1:
            continue                                          # *.meta.json files do not match: their stem is not a number
        v, m = int(stem), kept_meta(int(stem))
        q("INSERT INTO model_version (version, file, origin, meta) VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
          (v, f.name, m.get("origin", "candidate"), Jsonb(m)))
        log_line(f"version {v}: description restored from the models volume")
    _synced = time.time()


def log_line(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def decisions():
    """People's decisions in the review queue, as (listing record, TBO hotel record, 1 same / 0 different)."""
    rows = q("""SELECT r.listing_id, r.tbo_hotel_id, r.decision, l.supplier, l.city lcity, l.data->'hotel' lh, h.city hcity,
                       coalesce(h.own, jsonb_build_object('name', h.name, 'address', h.address, 'lat', h.lat, 'lon', h.lon, 'phone', h.phone, 'stars', h.stars)) hh
                FROM review_queue r JOIN supplier_listing l USING (listing_id) JOIN hotel h ON h.tbo_hotel_id = r.tbo_hotel_id
                WHERE r.decision IN ('same', 'different') ORDER BY r.listing_id, r.tbo_hotel_id""")
    rec = lambda i, sup, city, h: ml.record(i, sup, h.get("name"), h.get("address"), city, h.get("lat"), h.get("lon"), h.get("phone"), h.get("stars"))
    return [(rec(f"L:{r['listing_id']}", r["supplier"], r["lcity"], r["lh"] or {}), rec(f"H:{r['tbo_hotel_id']}", "TBO", r["hcity"], r["hh"] or {}),
             int(r["decision"] == "same")) for r in rows]


def score_pairs(model_file, pairs):
    if not pairs:
        return np.zeros(0)
    out = ml.features(model_file, [x for a, b, _ in pairs for x in (a, b)], [(a["listing_id"], b["listing_id"]) for a, b, _ in pairs])
    return np.array([p for *_, p in out])


def held_out_score(model_file, pairs):
    m = json.loads(Path(model_file).read_text())
    p = score_pairs(model_file, pairs)
    y = np.array([lab for *_, lab in pairs])
    ok = int(((p >= m["t_high"]) == (y == 1)).sum())
    return dict(decisions=len(pairs), agrees_with_person=ok, share=round(ok / max(len(pairs), 1), 4))


def changes(model_file):
    """What the candidate would do differently with what TBO has now (an estimate; existing links change at the next full merge)."""
    m = json.loads(Path(model_file).read_text())
    rows = q("""SELECT l.listing_id, l.supplier, l.city, l.data->'hotel' lh, h.tbo_hotel_id, h.city hcity, h.own hh, 'linked' kind
                FROM supplier_listing l JOIN hotel h USING (tbo_hotel_id) WHERE NOT l.deleted AND h.source = 'catalogue' AND h.own IS NOT NULL
                UNION ALL
                SELECT l.listing_id, l.supplier, l.city, l.data->'hotel', h.tbo_hotel_id, h.city,
                       coalesce(h.own, jsonb_build_object('name', h.name, 'address', h.address, 'lat', h.lat, 'lon', h.lon, 'phone', h.phone, 'stars', h.stars)), 'review'
                FROM review_queue r JOIN supplier_listing l USING (listing_id) JOIN hotel h ON h.tbo_hotel_id = r.tbo_hotel_id WHERE r.decision IS NULL""")
    rec = lambda i, sup, city, h: ml.record(i, sup, h.get("name"), h.get("address"), city, h.get("lat"), h.get("lon"), h.get("phone"), h.get("stars"))
    pairs = [(rec(f"L:{r['listing_id']}", r["supplier"], r["city"], r["lh"] or {}), rec(f"H:{r['tbo_hotel_id']}", "TBO", r["hcity"], r["hh"] or {}), 0) for r in rows]
    p = score_pairs(model_file, pairs)
    linked = np.array([r["kind"] == "linked" for r in rows])
    return dict(linked_to_catalogue=int(linked.sum()), would_no_longer_link=int((linked & (p < m["t_high"])).sum()),
                pending_reviews=int((~linked).sum()), would_link_without_a_person=int((~linked & (p >= m["t_high"])).sum()))


class Service:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.job = dict(state="idle")

    def step(self, s):
        self.job.update(step=s, at=round(time.time() - self.job["started"], 1))
        print(f"train: {s}", flush=True)

    def _train(self):
        pairs = decisions()
        rng = np.random.default_rng(0)
        order = rng.permutation(len(pairs))
        k = max(1, int(round(HELD_OUT * len(pairs))))
        test, train = [pairs[i] for i in order[:k]], [pairs[i] for i in order[k:]]
        parent = active()
        model, info = ml.train(train, progress=self.step)
        v = (q("SELECT max(version) v FROM model_version", one=True)["v"] or 1) + 1
        MODELS.mkdir(parents=True, exist_ok=True)
        (MODELS / f"hotel_model_v{v}.json").write_text(json.dumps(model))
        q("INSERT INTO model_version (version, file, origin) VALUES (%s, %s, 'candidate')", (v, f"hotel_model_v{v}.json"))
        set_meta(v, origin="candidate")
        self.job["version"] = v
        self.step("scoring on the simulated test set")
        sim = ml.sim_scores(file_of(v))
        psim = meta_of(parent).get("sim")
        if not psim:
            psim = ml.sim_scores(file_of(parent))
            set_meta(parent, sim=psim)
        self.step("scoring on held-out review decisions")
        held = dict(candidate=held_out_score(file_of(v), test), active=held_out_score(file_of(parent), test))
        self.step("comparing with what TBO has now")
        set_meta(v, created_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"), source="retrained from the review queue", parent=parent,
                 review_decisions=len(pairs), review_decisions_trained=len(train), review_decisions_held_out=len(test), **info,
                 sim=sim, held_out=held, changes=changes(file_of(v)), compared_with=dict(version=parent, sim=psim))

    async def train(self, _):
        n = len(await asyncio.to_thread(decisions))
        if n < MIN_DECISIONS:
            return web.json_response({"error": f"{n} of {MIN_DECISIONS} decisions"}, status=409)
        if self.lock.locked():
            return web.json_response({"error": "busy: a training or a test is running"}, status=409)

        async def run():
            async with self.lock:
                self.job = dict(state="running", started=time.time(), step="starting")
                try:
                    await asyncio.to_thread(self._train)
                    self.job.update(state="done", step="candidate ready", finished=time.time())
                except Exception as e:                 # shown in the console; the active model is untouched
                    self.job.update(state="failed", error=f"{type(e).__name__}: {e}", finished=time.time())
                    print("train failed:", self.job["error"], flush=True)
        asyncio.create_task(run())
        return web.json_response({"started": True, "decisions": n})

    async def status(self, _):
        def get():
            try:
                sync()
            except Exception as e:                    # the status still answers; the next read tries again
                log_line("sync:", type(e).__name__, e)
            a = active()
            vs = q("SELECT version, file, origin, meta, created_at::text FROM model_version ORDER BY version")
            for v in vs:
                v["meta"] = meta_of(v["version"], v["meta"])
            n = q("SELECT count(*) n FROM review_queue WHERE decision IN ('same', 'different')", one=True)["n"]
            return dict(active=a, decisions=n, min_decisions=MIN_DECISIONS, versions=[dict(v, active=v["version"] == a) for v in vs],
                        history=q("SELECT version, by_whom, at::text FROM model_activation ORDER BY id DESC LIMIT 20"))
        job = dict(self.job, at=round(time.time() - self.job["started"], 1)) if self.job.get("state") == "running" else self.job
        return web.json_response(dict(await asyncio.to_thread(get), job=job))

    async def activate(self, req):
        v = int(req.match_info["v"])
        try:
            b = await req.json()
        except ValueError:
            b = {}
        row = await asyncio.to_thread(q, "SELECT version FROM model_version WHERE version = %s", (v,), True)
        if not row or not file_of(v).exists():
            return web.json_response({"error": f"no model version {v}"}, status=404)
        await asyncio.to_thread(q, "INSERT INTO model_activation (version, by_whom) VALUES (%s, %s)", (v, b.get("by", "console")))
        print(f"activated version {v}", flush=True)
        return await self.status(req)

    async def rollback(self, req):
        def previous():                                # replay the history as a stack: an activation pushes, a rollback pops
            stack = [1]
            for r in q("SELECT version, by_whom FROM model_activation ORDER BY id"):
                if r["by_whom"] == "rollback" and len(stack) > 1:
                    stack.pop()
                else:
                    stack.append(r["version"])
            return stack[-1], (stack[-2] if len(stack) > 1 else None)
        cur, prev = await asyncio.to_thread(previous)
        if prev is None:
            return web.json_response({"error": "nothing to roll back to: version 1, shipped with the workers, is active"}, status=409)
        await asyncio.to_thread(q, "INSERT INTO model_activation (version, by_whom) VALUES (%s, 'rollback')", (prev,))
        print(f"rolled back from version {cur} to {prev}", flush=True)
        return await self.status(req)

    async def test_real(self, req):
        v = int(req.match_info["v"])
        if not file_of(v).exists():
            return web.json_response({"error": f"no model version {v}"}, status=404)
        if self.lock.locked():
            return web.json_response({"error": "busy: a training or a test is running"}, status=409)
        async with self.lock:
            t = time.time()
            try:
                r = await asyncio.to_thread(ml.real_scores, file_of(v))
            except Exception as e:
                log_line(f"real-data test of version {v} failed:", type(e).__name__, e)
                return web.json_response({"error": f"the real-data test failed: {type(e).__name__}: {e}"}, status=500)
            r = dict(r, tested_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"), seconds=round(time.time() - t, 1))
            await asyncio.to_thread(set_meta, v, real=r)
        log_line(f"real-data test of version {v}: {r['auto_right_pct']}% right, {r['wrong']} wrong, {r['seconds']} s")
        return web.json_response(r)


async def active_version(_):
    return web.json_response({"version": await asyncio.to_thread(active)})


async def model_file(req):
    v = int(req.match_info["v"])
    if not file_of(v).exists():
        return web.json_response({"error": f"no model version {v}"}, status=404)
    return web.FileResponse(file_of(v), headers={"Content-Type": "application/json"})


async def share(req):
    f = req.match_info["file"]
    if f not in ("node-agent.tar.gz", "sync-worker.tar.gz", "sync-worker.id") or not (SHARE / f).is_file():
        return web.json_response({"error": f"{f} is not exported: run  sh node-agent/remote.sh export  on the main computer"}, status=404)
    return web.FileResponse(SHARE / f)


INSTALL_SH = """#!/bin/sh
# Installs the SupplierSync node agent: this computer can then run sync workers for the main computer at {main}.
set -e
curl -fsS {base}/share/node-agent.tar.gz | docker load
docker rm -f supplier-sync-agent >/dev/null 2>&1 || true
docker run -d --name supplier-sync-agent --restart unless-stopped -p 127.0.0.1:8871:8871 \\
  -v /var/run/docker.sock:/var/run/docker.sock -v supplier-sync-agent:/data \\
  -e COMPUTER_NAME="$(hostname)" -e MAIN_URL={base} -e CONTROL_URL={control} hackvoyage/node-agent >/dev/null
echo "Node agent started. It calls the main computer at {control}; nothing here has to accept connections."
echo "Its page, with the 6-digit pairing code: http://localhost:8871"
"""

INSTALL_PS1 = """# Installs the SupplierSync node agent: this computer can then run sync workers for the main computer at {main}.
# Needs Docker Desktop (WSL 2). Run in PowerShell:  irm {base}/install.ps1 | iex
$base = "{base}"
$tmp = Join-Path $env:TEMP "node-agent.tar.gz"
Write-Host "Downloading the node agent from $base ..."
Invoke-WebRequest "$base/share/node-agent.tar.gz" -OutFile $tmp -UseBasicParsing
docker load -i $tmp
if ($LASTEXITCODE -ne 0) {{ Write-Host "docker load failed: is Docker Desktop running?" -ForegroundColor Red; return }}
docker rm -f supplier-sync-agent *> $null
docker run -d --name supplier-sync-agent --restart unless-stopped -p 127.0.0.1:8871:8871 `
  -v /var/run/docker.sock:/var/run/docker.sock -v supplier-sync-agent:/data `
  -e COMPUTER_NAME=$env:COMPUTERNAME -e MAIN_URL=$base -e CONTROL_URL={control} hackvoyage/node-agent | Out-Null
if ($LASTEXITCODE -ne 0) {{ Write-Host "the agent did not start" -ForegroundColor Red; return }}
Remove-Item $tmp
Write-Host "Node agent started. It calls the main computer at {control}: nothing on this computer has to accept connections."
Write-Host "Its page, with the 6-digit pairing code: http://localhost:8871"
Write-Host "Then on the main computer: console > Settings > Computers > Waiting to be added > type the code > Add."
"""


def install(kind):
    async def f(req):
        if not MAIN_HOST:
            return web.Response(text="Workers on other computers are off: run  sh node-agent/remote.sh on  on the main computer\n", status=409)
        base, control = f"http://{MAIN_HOST}:{PORT}", f"http://{MAIN_HOST}:{CALL_PORT}"
        return web.Response(text=(INSTALL_SH if kind == "sh" else INSTALL_PS1).format(main=MAIN_HOST, base=base, control=control),
                            content_type="text/plain")
    return f


def prepare():
    """Tables (also on databases made before they existed), and every version's description from the image and the models volume."""
    MODELS.mkdir(parents=True, exist_ok=True)
    for _ in range(60):
        try:
            return sync(force=True)
        except psycopg.OperationalError:
            time.sleep(2)


def main():
    prepare()
    s = Service()
    app = web.Application()
    app.add_routes([web.get("/status", s.status), web.get("/health", lambda _: web.json_response({"ok": True})), web.post("/train", s.train),
                    web.post(r"/models/{v:\d+}/activate", s.activate), web.post("/rollback", s.rollback),
                    web.post(r"/models/{v:\d+}/test-real", s.test_real), web.get("/models/active", active_version),
                    web.get(r"/models/{v:\d+}/file", model_file), web.get("/share/{file}", share),
                    web.get("/install.sh", install("sh")), web.get("/install.ps1", install("ps1"))])
    web.run_app(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8860)), print=None)


if __name__ == "__main__":
    main()
