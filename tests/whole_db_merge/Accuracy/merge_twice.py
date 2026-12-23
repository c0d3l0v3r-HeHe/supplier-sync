"""
Merge twice: merging the same dumps again must change nothing.     python3 tests/whole_db_merge/Accuracy/merge_twice.py

After A, B and C are merged, all three are merged again (the suppliers are paused, so the dumps are the same). Every row of every TBO
table is compared before and after: hotels, listings, rooms, room types, offers, amenities, photos, reviews. Only bookkeeping columns
(when it was received or matched, the last dump that contained it, ...) may change; they are counted apart.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from common import score, system   # noqa: E402


def measure():
    before = score.state()
    m = system.merge(["A", "B", "C"])
    d = score.diff(before, score.state())
    counts = {t: dict(added=len(x["added"]), removed=len(x["removed"]), changed=len(x["changed"]), bookkeeping_only=x["bookkeeping_only"]) for t, x in d.items()}
    examples = {t: (x["added"] + x["removed"] + x["changed"])[:5] for t, x in d.items() if x["added"] or x["removed"] or x["changed"]}
    ok = not examples
    return dict(test="merge_twice", ok=ok, seconds=m["seconds"], tables=counts, examples=examples, rows=sum(len(v) for v in before.values()),
                hotels_added=counts["hotel"]["added"], bookkeeping_columns=score.BOOKKEEPING)


if __name__ == "__main__":
    import accuracy
    accuracy.standalone(["order:together", "merge_twice"])
