"""
100 changed hotels: exactly those change.                          python3 tests/whole_db_merge/Accuracy/hundred_changed.py

After A, B and C are merged, A's dump is served again with 100 hotels changed (version + 1, another phone number, another star rating;
common/server.py /changed/db) and merged. Then: exactly those 100 listings changed; any other row that changed belongs to them (their
TBO hotel, its rooms, amenities, reviews, and the match score of other suppliers' listings of that hotel); nothing else did. Afterwards A's feed points at A again.
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from common import score, system   # noqa: E402


def measure():
    rows = lambda: {r["listing_id"]: r for r in system.sql("SELECT listing_id, tbo_hotel_id, match_prob, version, deleted, md5(data::text) data FROM supplier_listing")}
    before, l0 = score.state(), rows()
    system.set_db_feed("A", f"{system.TEST}/changed/db")
    try:
        m = system.merge(["A"])
    finally:
        system.set_db_feed("A", "http://supplier1:8000/db")
    ids = set(json.loads(system.get_inside("/changed/ids")))
    after, l1 = score.state(), rows()
    d = score.diff(before, after)
    links0, links1 = ({k: r["tbo_hotel_id"] for k, r in x.items()} for x in (l0, l1))
    hotels = {links0.get(i) for i in ids} | {links1.get(i) for i in ids}
    hotels.discard(None)
    # a listing's own data (what the supplier sent) vs only its link or match score, which other suppliers' listings of the same hotel share
    sent = lambda r: (r["version"], r["deleted"], r["data"])
    data_changed = {k for k in l0.keys() & l1.keys() if sent(l0[k]) != sent(l1[k])}
    rescored = sorted(k for k in set(d["supplier_listing"]["changed"]) - data_changed)
    owner = {   # which changed row belongs to one of the 100
        "supplier_listing": lambda k: k in ids or links0.get(k) in hotels or links1.get(k) in hotels,
        "supplier_room": lambda k: k.rsplit("-", 1)[0] in ids,
        "review_queue": lambda k: k.split("|")[0] in ids or k.split("|")[1] in hotels,
        "hotel": lambda k: k in hotels,
        "room_type": lambda k: k.rsplit("-", 1)[0] in hotels,
        "amenity": lambda k: k.split("|")[0] in hotels,
        "photo": lambda k: k.split("|")[0] in hotels,
        "offer": lambda k: False,
    }
    unrelated = {t: [k for k in x["added"] + x["removed"] + x["changed"] if not owner[t](k)] for t, x in d.items()}
    changed_listings = data_changed
    relinked = sorted(i for i in ids if links0.get(i) != links1.get(i))
    return dict(test="hundred_changed", seconds=m["seconds"], chosen=len(ids), listings_changed=len(changed_listings),
                exactly_those=changed_listings == ids, missing=sorted(ids - changed_listings)[:10], extra=sorted(changed_listings - ids)[:10],
                unrelated={t: len(v) for t, v in unrelated.items()}, unrelated_examples={t: v[:5] for t, v in unrelated.items() if v},
                related={t: len(x["added"]) + len(x["removed"]) + len(x["changed"]) for t, x in d.items()}, relinked=len(relinked), relinked_examples=relinked[:10],
                rescored_others=len([k for k in rescored if k not in ids]), rescored_examples=[k for k in rescored if k not in ids][:5],
                ok=changed_listings == ids and not any(unrelated.values()))


if __name__ == "__main__":
    import accuracy
    accuracy.standalone(["order:together", "hundred_changed"])
