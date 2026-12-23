"""
Correct: TBO equals the test suppliers' current data, value by value, once it has caught up.

  hotels   every listing with the supplier's version; removed ones kept as removed (tombstones); phone and star rating as last sent
  offers   every offer of a hotel that is still there, with the supplier's version, price (INR, total stay), availability, rooms left;
           none for removed hotels
Nothing missing, nothing extra, no value different; and evaluate.py's consistency checks find nothing (among them: one supplier twice in
one hotel, deleted hotels still linked, offers whose room is unknown) - a change saved twice would show there.
"""
import json

from . import system

SHOW = 5


def _hotel(data):
    d = data if isinstance(data, dict) else json.loads(data)
    return d.get("hotel", d)


def compare(suppliers):
    codes = [s.code for s in suppliers]
    want_l, want_o = {}, {}
    for s in suppliers:
        l, o = s.expected()
        want_l.update(l)
        want_o.update(o)
    got_l = {r[0]: r[1:] for r in system.DB.q("SELECT listing_id, version, deleted, data FROM supplier_listing WHERE supplier = ANY(%s)", (codes,))}
    got_o = {r[0]: r[1:] for r in system.DB.q("SELECT offer_id, version, total_inr, available, rooms_left FROM offer WHERE supplier = ANY(%s)", (codes,))}
    bad = dict(hotels_missing=[], hotels_extra=[], hotels_different=[], offers_missing=[], offers_extra=[], offers_different=[])
    for lid, (v, deleted, phone, stars) in want_l.items():
        g = got_l.get(lid)
        if g is None:
            bad["hotels_missing"].append(lid)
            continue
        gv, gdel, data = g
        h = _hotel(data) if not deleted else {}
        if gv != v or bool(gdel) != deleted or (not deleted and (h.get("phone") != phone or float(h.get("stars") or 0) != float(stars or 0))):
            bad["hotels_different"].append(dict(id=lid, want=[v, deleted, phone, stars], got=[gv, bool(gdel), h.get("phone"), h.get("stars")]))
    bad["hotels_extra"] = sorted(set(got_l) - set(want_l))
    for oid, (v, price, avail, left) in want_o.items():
        g = got_o.get(oid)
        if g is None:
            bad["offers_missing"].append(oid)
            continue
        gv, total, gav, gleft = g
        if gv != v or total is None or abs(float(total) - price) > 0.01 or bool(gav) != avail or (gleft if gleft is not None else 0) != left:
            bad["offers_different"].append(dict(id=oid, want=[v, price, avail, left], got=[gv, None if total is None else float(total), gav, gleft]))
    bad["offers_extra"] = sorted(set(got_o) - set(want_o))
    damaged = system.damage()
    counts = {k: len(v) for k, v in bad.items()}
    return dict(ok=not any(counts.values()) and not damaged, suppliers=codes, hotels=len(want_l), offers=len(want_o), **counts,
                damaged=damaged, examples={k: v[:SHOW] for k, v in bad.items() if v})
