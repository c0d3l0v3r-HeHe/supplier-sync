"""
Test 6, correct: once TBO has caught up, TBO equals the load suppliers' current data, value by value.

  offers   every live offer of LA and LB is in TBO with the supplier's version, price (INR, total stay), board, availability and
           rooms left; offers whose room was taken away are gone; nothing else is there
  hotels   every listing has the supplier's version, name, address, phone, stars and rooms; none is deleted
  damage   evaluate.py's checks (one supplier twice in one hotel, unmapped rooms, unreadable messages, ...) all pass, and no LA
           change is still held back by the ingestor

The other tests call verify() after every measurement. Run alone, it checks the system as it is now:
    python3 tests/batch_api/Correct/correct.py         (after any batch API test, before the system is restored)
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import results as R   # noqa: E402
from common import system as S   # noqa: E402
from common.compare import LISTINGS_SQL, OFFERS_SQL, compare   # noqa: E402
from common.gen import World   # noqa: E402


def verify(world, label=""):
    t = time.time()
    c = compare(world, S.DB.query(OFFERS_SQL), S.DB.query(LISTINGS_SQL))
    c["damage"] = S.intact()
    c["held_la_changes"] = int(S.DB.query("SELECT count(*) FROM held_event WHERE supplier='LA'")[0][0])
    c["ok"] = c["ok"] and not c["damage"] and c["held_la_changes"] == 0
    c["label"], c["seconds"] = label, round(time.time() - t, 2)
    S.log(f"  correct{' (' + label + ')' if label else ''}: {'PASS' if c['ok'] else 'FAIL'} — offers {c['offers']['in_tbo']}/{c['offers']['expected']}, "
          f"missing {c['offers']['missing']}, extra {c['offers']['extra']}, wrong {c['offers']['wrong']}; hotels missing {c['hotels']['missing']}, "
          f"wrong {c['hotels']['wrong']}; damage {c['damage'] or 'none'}")
    return c


def rows(points):
    """For the table: one row per check made during a run."""
    return [dict(test=p.get("test"), label=p.get("label"), ok=p["ok"], offers=p["offers"]["in_tbo"], missing=p["offers"]["missing"] + p["hotels"]["missing"],
                 extra=p["offers"]["extra"] + p["hotels"]["extra"], wrong=p["offers"]["wrong"] + p["hotels"]["wrong"], damage=", ".join(p["damage"]) or "none")
            for p in points]


def main():
    st = json.loads((S.RESULTS / "state.json").read_text())
    w = World(st["spec"]["seed"], st["spec"]["per_city"], st["spec"]["overlap"])
    for seg in st["segments"]:
        w.apply(seg)
    S.settled(w.seq)
    c = verify(w, "standalone")
    data = R.new("correct_now", False, dict(segments=len(st["segments"])))
    data["points"] = [dict(c, test="standalone")]
    R.save(data)
    raise SystemExit(not c["ok"])


if __name__ == "__main__":
    main()
