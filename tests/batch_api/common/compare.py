"""TBO against the load suppliers' current data, value by value. Pure: the rows come in, the counts go out (unit-checked offline)."""

OFFERS_SQL = ("SELECT offer_id, version, total_inr::float8, board, available, rooms_left FROM offer WHERE supplier IN ('LA','LB')")
LISTINGS_SQL = ("SELECT listing_id, version, deleted, data->'hotel'->>'name', data->'hotel'->>'address', data->'hotel'->>'phone', "
                "(data->'hotel'->>'stars')::float8, (SELECT string_agg(r->>'room_listing_id', ',' ORDER BY r->>'room_listing_id') "
                "FROM jsonb_array_elements(data->'rooms') r) FROM supplier_listing WHERE supplier IN ('LA','LB')")


def _b(x):
    return x if isinstance(x, bool) else str(x).lower() in ("t", "true", "1")


def _n(x):
    return None if x in (None, "") else int(float(x))


def expected(world):
    offers, listings = {}, {}
    for oid, o in world.offers.items():
        allot = int(o["offer"]["availability"].split()[1])
        offers[oid] = (o["version"], float(o["offer"]["price"]), o["offer"]["board"], allot > 0, allot)
    for lid, h in world.hotels.items():
        x = h["hotel"]
        listings[lid] = (h["version"], x["name"], x["address"], x["phone"], float(x["stars"]), ",".join(sorted(r["room_listing_id"] for r in h["rooms"])))
    return offers, listings


def compare(world, offer_rows, listing_rows, limit=5):
    want_o, want_l = expected(world)
    got_o = {r[0]: (_n(r[1]), None if r[2] in (None, "") else round(float(r[2]), 2), r[3], _b(r[4]), _n(r[5])) for r in offer_rows}
    got_l, deleted = {}, set()
    for r in listing_rows:
        if _b(r[2]):
            deleted.add(r[0])
            continue
        got_l[r[0]] = (_n(r[1]), r[3], r[4], r[5], None if r[6] in (None, "") else float(r[6]), r[7] or "")
    out = {}
    for name, want, got in (("offers", want_o, got_o), ("hotels", want_l, got_l)):
        missing = sorted(set(want) - set(got))
        extra = sorted(set(got) - set(want))
        wrong = sorted(k for k in set(want) & set(got) if want[k] != got[k])
        out[name] = dict(expected=len(want), in_tbo=len(got), missing=len(missing), extra=len(extra), wrong=len(wrong),
                         examples=dict(missing=missing[:limit], extra=extra[:limit], wrong=[dict(id=k, supplier=want[k], tbo=got[k]) for k in wrong[:limit]]))
    out["hotels"]["deleted_in_tbo"] = len(deleted)
    removed = [o for o in got_o if o not in want_o and o.startswith("LA-")]
    out["removed_offers_still_in_tbo"] = len(removed)
    out["ok"] = all(out[k]["missing"] == 0 and out[k]["extra"] == 0 and out[k]["wrong"] == 0 for k in ("offers", "hotels")) and not deleted
    return out
