"""A supplier's price and terms -> one form that can be compared. The same rules as worker/src/convert.rs (tests/prices.py compares the two)."""
import re

FX = {"INR": 1.0, "USD": 85.0, "AED": 23.1, "THB": 2.5, "SGD": 65.0, "GBP": 110.0}
NIGHTS, HOTEL_TAX = 2, 0.12
CANCEL = [(re.compile(r"free cancellation until (\d+) hours? before", re.I), 1), (re.compile(r"refundable until (\d+) day", re.I), 24),
          (re.compile(r"cxl (\d+)\s*hrs? prior", re.I), 1)]
BOARD = {"room only": "RO", "ro": "RO", "breakfast included": "BB", "bb": "BB", "bed & breakfast": "BB", "bed and breakfast": "BB", "half board": "HB", "hb": "HB"}
LATER = {"pay at property", "postpaid", "pah", "pay at hotel"}


def free_cancel(t):
    if re.search(r"non[\s-]?ref", t, re.I):
        return None
    return next((int(m.group(1)) * k for rx, k in CANCEL if (m := rx.search(t))), None)


def availability(t):
    u = t.strip().upper()
    if m := re.match(r"ALLOT\s+(\d+)", u):
        return int(m.group(1)) > 0, int(m.group(1))
    if u.startswith("AVAILABLE"):
        m = re.search(r"(\d+)\s+LEFT", u)
        return True, int(m.group(1)) if m else None
    return False, 0


def convert(e):
    """e: a supplier's "rate" message."""
    o = e["offer"]
    v = lambda k: str(o.get(k) or "")
    try:
        total = float(o["price"]) * FX[v("currency")]
    except (KeyError, TypeError, ValueError):
        total = None
    if total is not None:
        total *= (NIGHTS if "night" in v("price_basis").lower() else 1) * (1 + HOTEL_TAX if v("taxes").lower().startswith("excl") else 1)
        total = round(total, 2)
    ok, left = availability(v("availability"))
    return dict(id=e["offer_id"], room=e["room_listing_id"], supplier=e["supplier"], version=e["version"], total=total, board=BOARD.get(v("board").strip().lower()),
                cancel_h=free_cancel(v("cancellation")), pay_later=v("payment").strip().lower() in LATER, available=ok, left=left)
