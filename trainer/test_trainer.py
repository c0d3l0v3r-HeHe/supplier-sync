"""
Offline test: a version's description (real-data and simulated scores, ...) survives an emptied or new TBO database, because it is
kept in the models volume. PostgreSQL is faked by a dict standing for the model_version table.
    python3 -m unittest trainer/test_trainer.py
"""
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
TMP = Path(tempfile.mkdtemp())
(TMP / "img").mkdir()
(TMP / "img" / "hotel_model.json").write_text("{}")
(TMP / "img" / "hotel_model.meta.json").write_text(json.dumps(dict(version=1, t_high=0.47, t_low=0.09, origin="shipped", sim=None, real=None)))
os.environ.update(DATABASE_URL="postgresql://unused", MODELS_DIR=str(TMP / "models"), BUILTIN_MODEL=str(TMP / "img" / "hotel_model.json"))
sys.path.insert(0, str(HERE))
import trainer as tr                                               # noqa: E402


class FakeDB:
    """model_version as {version: {"file", "origin", "meta"}}; only the statements the trainer's description code uses."""

    def __init__(self):
        self.rows = {}

    def reset(self):                                               # fresh.sh: a new database; models.sql makes version 1's row
        self.rows = {}

    def q(self, sql, args=(), one=False):
        s = " ".join(sql.split())
        if s.startswith("SELECT meta FROM model_version WHERE version"):
            r = self.rows.get(args[0])
            out = [dict(meta=r["meta"])] if r else []
        elif s.startswith("UPDATE model_version SET meta = %s WHERE version = 1 AND meta IS DISTINCT FROM"):
            if 1 in self.rows:
                self.rows[1]["meta"] = args[0].obj
            out = []
        elif s.startswith("UPDATE model_version SET meta = %s WHERE version = %s"):
            if args[1] in self.rows:
                self.rows[args[1]]["meta"] = args[0].obj
            out = []
        elif s.startswith("SELECT version FROM model_version"):
            out = [dict(version=v) for v in self.rows]
        elif s.startswith("INSERT INTO model_version (version, file, origin, meta)"):
            self.rows.setdefault(args[0], dict(file=args[1], origin=args[2], meta=args[3].obj))
            out = []
        elif s.startswith("INSERT INTO model_version (version, file, origin)"):
            self.rows.setdefault(args[0], dict(file=args[1], origin="candidate", meta={}))
            out = []
        else:
            raise AssertionError(f"unexpected SQL in the test: {s[:80]}")
        return (out[0] if out else None) if one else out


class FakeConn:
    def __init__(self, db):
        self.db = db

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql):                                        # models.sql: CREATE IF NOT EXISTS ...; version 1's row
        self.db.rows.setdefault(1, dict(file="builtin", origin="shipped", meta={}))


class Descriptions(unittest.TestCase):
    def setUp(self):
        self.db = FakeDB()
        tr.q = self.db.q
        tr.psycopg.connect = lambda *a, **k: FakeConn(self.db)
        tr.SCHEMA = TMP / "img" / "hotel_model.json"               # read only for its text
        tr.MODELS.mkdir(parents=True, exist_ok=True)
        for f in tr.MODELS.glob("*"):
            f.unlink()
        tr.sync(force=True)

    def test_shipped_description_without_scores_shows_not_tested(self):
        m = tr.meta_of(1)
        self.assertEqual(m["t_high"], 0.47)
        self.assertNotIn("real", m)                                # null in the shipped file: the console says "not tested"

    def test_real_result_survives_a_new_database(self):
        tr.set_meta(1, real=dict(auto_right_pct=80.0, wrong=8))
        self.assertEqual(self.db.rows[1]["meta"]["real"]["wrong"], 8)
        self.db.reset()                                            # fresh.sh
        tr.sync(force=True)
        self.assertEqual(self.db.rows[1]["meta"]["real"]["auto_right_pct"], 80.0, "refilled from the models volume")
        self.assertEqual(tr.meta_of(1)["real"]["wrong"], 8)

    def test_retrained_versions_come_back(self):
        (tr.MODELS / "hotel_model_v2.json").write_text("{}")
        self.db.q("INSERT INTO model_version (version, file, origin) VALUES (%s, %s, 'candidate')", (2, "hotel_model_v2.json"))
        tr.set_meta(2, origin="candidate", review_decisions=83, real=dict(auto_right_pct=82.4, wrong=11))
        self.db.reset()
        tr.sync(force=True)
        self.assertIn(2, self.db.rows)
        self.assertEqual(self.db.rows[2]["meta"]["review_decisions"], 83)
        self.assertEqual(tr.meta_of(2)["real"]["wrong"], 11)
        self.assertFalse((tr.MODELS / "hotel_model_v2.meta.json").name.split("_v")[1].split(".")[0] == "", "meta files are not versions")

    def test_volume_wins_over_an_older_database_copy(self):
        tr.set_meta(1, real=dict(auto_right_pct=80.0, wrong=8))
        self.db.rows[1]["meta"] = dict(self.db.rows[1]["meta"], real=dict(auto_right_pct=1.0, wrong=99))   # stale copy
        self.assertEqual(tr.meta_of(1)["real"]["wrong"], 8)


if __name__ == "__main__":
    unittest.main()
