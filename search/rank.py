"""
Which offer is best, and why. A score of 0 to 100 from five parts, each 0 to 1:
  price         the going low price for comparable hotels (or for this room) / this price
  cancellation  free until 24 h before: 1, 48 h: 0.85, 72 h: 0.7, earlier: 0.5, non-refundable: 0
  payment       1 when it can be paid later
  reliability   the supplier's own booking history: share confirmed, less for prices that changed at the last check
  listing       how complete the hotel's page is: photos, amenities, phone, stars, address
"""
WEIGHTS = dict(price=45, cancellation=15, payment=10, reliability=20, listing=10)
MONEY = lambda x: "₹" + indian(round(x))


def indian(n):
    s = str(n)
    head, tail = s[:-3], s[-3:]
    while head:
        tail, head = head[-2:] + "," + tail, head[:-2]
    return tail


def reliability(confirmed, changed, n):
    """Few bookings: close to a cautious 90%. Then 0.7 -> 0 and 1.0 -> 1, so that the differences between suppliers count."""
    share, moved = (confirmed + 18) / (n + 20), (changed + 2) / (n + 20)
    return dict(confirmed=round(share, 3), changed=round(moved, 3), n=n, score=max(0.0, min(1.0, (share * (1 - moved / 2) - 0.7) / 0.3)))


def low_price(totals):
    """The 10th percentile: one odd price does not set the scale."""
    t = sorted(totals)
    return t[len(t) // 10] if t else None


def completeness(h):
    return round((min(h["n_photos"], 4) / 4 * 4 + min(h["n_amenities"], 6) / 6 * 3 + bool(h["phone"]) + bool(h["stars"]) + bool(h["address"])) / 10, 2)


def score(o, low, rel, listing):
    c = o["cancel_h"]
    parts = dict(price=min(1.0, low / o["total"]) if low else 0.5, cancellation=0.0 if c is None else 1.0 if c <= 24 else .85 if c <= 48 else .7 if c <= 72 else .5,
                 payment=float(bool(o["pay_later"])), reliability=rel["score"] if rel else 0.5, listing=listing)
    return round(sum(WEIGHTS[k] * v for k, v in parts.items()), 1), {k: round(v, 2) for k, v in parts.items()}


def reasons(o, parts, rel, saving=0, rivals=0, kind="hotel"):
    """The two or three things that speak for this offer, strongest first."""
    out = []
    if saving >= 1:
        out.append((3, f"{MONEY(saving)} less than the next supplier for the same {'room' if kind == 'hotel' else 'tour'}"))
    elif rivals:
        out.append((0.5, f"Compared with {rivals} other supplier{'s' if rivals > 1 else ''}"))
    if parts["price"] >= .8:
        out.append((WEIGHTS["price"] * parts["price"] / 20, "Low price for its class" if kind == "hotel" else "Low price for this place"))
    if o["cancel_h"] is not None:
        out.append((WEIGHTS["cancellation"] * parts["cancellation"] / 10, f"Free cancellation until {o['cancel_h']} h before"))
    if o["pay_later"]:
        out.append((.9, "Pay later"))
    if rel and rel["confirmed"] >= .9:
        out.append((1.2, f"Supplier confirms {rel['confirmed']:.0%} of bookings"))
    if parts["listing"] >= .9 and kind == "hotel":
        out.append((.6, "Complete photos and details"))
    return [t for _, t in sorted(out, key=lambda x: -x[0])[:3]]
