"""
Tour matcher model versions: retrain from the unsure matches people decided, test, activate, roll back.   python trainer.py (port 8860)
A copy of trainer/trainer.py, changed for tours (schema sightseeing, volume sightseeing-models, no other computers).

A retrain makes a CANDIDATE and never switches the matcher: a person compares it with the active model and presses Activate.
The workers check the active version between batches (model_activation) and switch there. New changes use the new model at
once; tours already linked are decided again at the next whole-database merge.

  GET  /status                    active version, versions with their scores, decisions available, the running job
  POST /train                     train a candidate on the simulated tours + people's decisions (at least MIN_DECISIONS)
  POST /models/{v}/activate       make version v the active one            {"by": "who"}  (optional)
  POST /rollback                  undo the last activation (again: the one before it), down to version 1
  POST /models/{v}/test-real      score version v on real attractions (OpenStreetMap <-> Wikidata); kept with the version
  GET  /models/active             {"version": v}
  GET  /models/{v}/file           the model file of version v

What is known about each version (scores, decisions used, parent) is kept next to its model file in the models volume
(tour_model_v<N>.meta.json, also for version 1) and copied into the database, so emptying the database does not lose it.
"""
import asyncio
import json
import os
import tempfile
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
BUILTIN = Path(os.environ.get("BUILTIN_MODEL", "/app/model/tour_model.json"))
SCHEMA = Path(os.environ.get("SCHEMA_SQL", "/app/schema.sql"))
MIN_DECISIONS = int(os.environ.get("MIN_DECISIONS", 25))
HELD_OUT = 0.2                                                   # share of decisions (training cities) kept out of training, to score the candidate on


def q(sql, args=(), one=False):
    with psycopg.connect(DB, row_factory=dict_row, autocommit=True) as c:
        cur = c.execute(sql, args)
        rows = cur.fetchall() if cur.description else []
    return (rows[0] if rows else None) if one else rows


def file_of(v):
    return BUILTIN if v == 1 else MODELS / f"tour_model_v{v}.json"


def active():
    r = q("SELECT version FROM model_activation ORDER BY id DESC LIMIT 1", one=True)
    return r["version"] if r else 1


def meta_file(v):
    return MODELS / f"tour_model_v{v}.meta.json"


def shipped_meta():
    """Version 1's description as shipped with the worker image (thresholds, training, its scores when they were measured)."""
    try:
        return {k: x for k, x in json.loads(BUILTIN.with_name("tour_model.meta.json").read_text()).items() if x is not None}
    except (OSError, ValueError):
        return {}


def kept_meta(v):
    try:
        return json.loads(meta_file(v).read_text())
    except (OSError, ValueError):
        return {}


def meta_of(v, db_meta=None):
    """Shipped (v1) < the database < the models volume: the volume is written last by every change, so it wins."""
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
    """Make the database agree with the models volume (at start, and at most every 10 s when the status is read)."""
    global _synced
    if not force and time.time() - _synced < 10:
        return
    with psycopg.connect(DB) as c:
        c.execute(SCHEMA.read_text())                         # safe to run again; also creates version 1's row
    q("UPDATE model_version SET meta = %s WHERE version = 1 AND meta IS DISTINCT FROM %s", (Jsonb(meta_of(1)),) * 2)
    have = {r["version"] for r in q("SELECT version FROM model_version")}
    for f in sorted(MODELS.glob("tour_model_v*.json")):
        stem = f.name[len("tour_model_v"):-len(".json")]
        if not stem.isdigit() or int(stem) in have or int(stem) == 1:
            continue
        v, m = int(stem), kept_meta(int(stem))
        q("INSERT INTO model_version (version, file, origin, meta) VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING", (v, f.name, m.get("origin", "candidate"), Jsonb(m)))
        log_line(f"version {v}: description restored from the models volume")
    _synced = time.time()


def log_line(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def decisions():
    """People's decisions under Unsure matches, as (tour record, the product's tour it was shown with, 1 same / 0 different)."""
    rows = q("""SELECT r.listing_id a, l.supplier asup, l.city acity, l.data adata, r.other_listing_id b, o.supplier bsup, o.city bcity, o.data bdata, r.decision
                FROM review_queue r JOIN supplier_listing l USING (listing_id) JOIN supplier_listing o ON o.listing_id = r.other_listing_id
                WHERE r.decision IN ('same', 'different') ORDER BY r.listing_id, r.product_id""")
    rec = lambda i, sup, city, d: ml.record(i, sup, city, (d or {}).get("tour") or {}, (d or {}).get("options") or [])
    return [(rec(r["a"], r["asup"], r["acity"], r["adata"]), rec(r["b"], r["bsup"], r["bcity"], r["bdata"]), int(r["decision"] == "same")) for r in rows]


def score_pairs(model_file, pairs):
    if not pairs:
        return np.zeros(0)
    recs = {x["listing_id"]: x for a, b, _ in pairs for x in (a, b)}
    out = {(a, b): p for a, b, _, p, _ in ml.features(model_file, list(recs.values()), [(a["listing_id"], b["listing_id"]) for a, b, _ in pairs])}
    return np.array([out[(a["listing_id"], b["listing_id"])] for a, b, _ in pairs])


def held_out_score(model_file, pairs):
    """How a model would treat decisions it was not trained on: as the person did (links a "same" pair, keeps a "different" one
    apart), still asks a person (a score between t_low and t_high), or the other way round."""
    m = json.loads(Path(model_file).read_text())
    p = score_pairs(model_file, pairs)
    y = np.array([lab for *_, lab in pairs])
    link, apart = p >= m["t_high"], p < m["t_low"]
    agree = int(((y == 1) & link).sum() + ((y == 0) & apart).sum())
    wrong = int(((y == 1) & apart).sum() + ((y == 0) & link).sum())
    return dict(decisions=len(pairs), agrees_with_person=agree, asks_a_person=len(pairs) - agree - wrong, disagrees=wrong,
                share=round(agree / max(len(pairs), 1), 4))


def changes(model_file):
    """What the candidate would do differently with what TBO has now (an estimate; existing links change at the next whole merge)."""
    m = json.loads(Path(model_file).read_text())
    rows = q("""SELECT l.listing_id a, l.supplier asup, l.city acity, l.data adata, o.listing_id b, o.supplier bsup, o.city bcity, o.data bdata, 'linked' kind
                FROM supplier_listing l JOIN LATERAL (SELECT * FROM supplier_listing x WHERE x.product_id = l.product_id AND x.listing_id <> l.listing_id
                  AND NOT x.deleted ORDER BY x.listing_id LIMIT 1) o ON true WHERE NOT l.deleted AND l.linked_by = 'model'
                UNION ALL
                SELECT l.listing_id, l.supplier, l.city, l.data, o.listing_id, o.supplier, o.city, o.data, 'review'
                FROM review_queue r JOIN supplier_listing l USING (listing_id) JOIN supplier_listing o ON o.listing_id = r.other_listing_id WHERE r.decision IS NULL""")
    rec = lambda i, sup, city, d: ml.record(i, sup, city, (d or {}).get("tour") or {}, (d or {}).get("options") or [])
    pairs = [(rec(r["a"], r["asup"], r["acity"], r["adata"]), rec(r["b"], r["bsup"], r["bcity"], r["bdata"]), 0) for r in rows]
    p = score_pairs(model_file, pairs)
    linked = np.array([r["kind"] == "linked" for r in rows], dtype=bool)
    return dict(linked_by_model=int(linked.sum()), would_no_longer_link=int((linked & (p < m["t_high"])).sum()),
                pending_reviews=int((~linked).sum()), would_link_without_a_person=int((~linked & (p >= m["t_high"])).sum()))


class Service:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.job = dict(state="idle")

    def step(self, s):
        self.job.update(step=s, at=round(time.time() - self.job["started"], 1))
        print(f"train: {s}", flush=True)

    def _train(self):
        """Decisions about tours of the test cities are never trained on (the simulated test score stays clean): they are kept
        aside with 20% of the others, to score the candidate."""
        pairs = decisions()
        test_cities = set(ml.split()[3])
        mine = [x for x in pairs if x[0]["city"] not in test_cities]
        order = np.random.default_rng(0).permutation(len(mine))
        k = int(round(HELD_OUT * len(mine)))
        test = [mine[i] for i in order[:k]] + [x for x in pairs if x[0]["city"] in test_cities]
        train = [mine[i] for i in order[k:]]
        parent = active()
        with tempfile.TemporaryDirectory() as tmp:
            model, info = ml.train(train, tmp=tmp, progress=self.step)
        v = (q("SELECT max(version) v FROM model_version", one=True)["v"] or 1) + 1
        MODELS.mkdir(parents=True, exist_ok=True)
        part = MODELS / f"tour_model_v{v}.json.tmp"
        part.write_text(json.dumps(model))
        part.replace(MODELS / f"tour_model_v{v}.json")
        q("INSERT INTO model_version (version, file, origin) VALUES (%s, %s, 'candidate')", (v, f"tour_model_v{v}.json"))
        set_meta(v, origin="candidate")
        self.job["version"] = v
        self.step("scoring on the simulated test cities")
        sim = ml.sim_scores(file_of(v))
        psim = meta_of(parent).get("sim")
        if not psim:
            psim = ml.sim_scores(file_of(parent))
            set_meta(parent, sim=psim)
        self.step("scoring on held-out decisions")
        held = dict(candidate=held_out_score(file_of(v), test), active=held_out_score(file_of(parent), test))
        self.step("comparing with what TBO has now")
        set_meta(v, created_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"), source="retrained from the unsure matches", parent=parent,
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
                        history=q("SELECT version, by_whom, at::text FROM model_activation ORDER BY id DESC LIMIT 20"), real_data=ml.has_real())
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
        log_line(f"activated version {v}")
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
        log_line(f"rolled back from version {cur} to {prev}")
        return await self.status(req)

    async def test_real(self, req):
        v = int(req.match_info["v"])
        if not file_of(v).exists():
            return web.json_response({"error": f"no model version {v}"}, status=404)
        if not ml.has_real():
            return web.json_response({"error": "this trainer image has no real attractions to test on"}, status=404)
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


def prepare():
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
                    web.get(r"/models/{v:\d+}/file", model_file)])
    web.run_app(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8860)), print=None)


if __name__ == "__main__":
    main()
