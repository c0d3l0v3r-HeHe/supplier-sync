"""
Merge order: does the order suppliers are merged in change the result?      python3 tests/whole_db_merge/Accuracy/order.py [--quick]

From an empty TBO database each time, with 4 workers: A then B then C, C then B then A, B then A then C, and all three at once.
Compared: which supplier hotels ended up together (and with which of TBO's own hotels), which were left for a person, and the
hotel F1 against the answer key. Every order should give the same catalogue.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from common import score, system   # noqa: E402

ORDERS = ["A,B,C", "C,B,A", "B,A,C", "together"]


def merge_abc(order="together", workers=4):
    reset = system.fast_reset(workers)
    m = system.merge(["A", "B", "C"]) if order == "together" else system.merge(order.split(","), together=False)
    return m, reset


def measure(order, reference=None):
    """reference: the groups of the first order, to count the differences."""
    m, reset = merge_abc(order)
    rows = score.links()
    g = score.groups(rows)
    out = dict(test="order", order=order, seconds=m["seconds"], reset=reset, score=score.scores(rows, score.abc_key(), score.catalogue_key()),
               fingerprint=score.fingerprint(rows), groups=len(g), held=sorted(r["listing_id"] for r in rows if not r["tbo_hotel_id"]),
               group_list=sorted(sorted(x) for x in g))
    if reference is not None:
        ref = {frozenset(x) for x in reference["group_list"]}
        out["groups_differing"] = len(ref ^ g)
        out["held_differing"] = len(set(reference["held"]) ^ set(out["held"]))
        out["listings_in_differing_groups"] = len({i for x in ref ^ g for i in x if "-M" not in i and not i.startswith("TBO-")})
    return out


if __name__ == "__main__":
    import accuracy
    accuracy.standalone(["order"])
