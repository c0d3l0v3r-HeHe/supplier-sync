"""
The stub tour suppliers' catalogue and rate plans. The stubs serve it, setup.py loads the same products and listings into the
sightseeing tables, and the tests compute the prices they expect from it. Made up, and the same every time.

  12 products in Goa and Jaipur (STUB-T01 ... STUB-T12)
  STUB-P  sells all 12   INR   pay later   free cancellation until 24 hours before   high season 20 Dec - 5 Jan (x1.30)   closed 26 Jan
  STUB-Q  sells 1-8      USD   prepaid     free cancellation until 48 hours before   high season 15 Dec - 10 Jan (x1.25), low 1 Jun - 30 Sep (x0.80)
  STUB-R  sells the odd  AED   prepaid     non-refundable                            peak 20 - 31 Mar (x1.40), never on Sundays
  Every listing: option STD, 12 seats at 09:00 and at 14:00, children half price. Even products also PVT: 6 seats at 10:00, adults only.
  Products 3, 6, 9, 12 run on Monday, Wednesday, Friday and Saturday only. Product 2 is closed 1 to 3 March 2027.
"""
FX = {"INR": 1.0, "USD": 85.0, "AED": 23.1}           # the same rates as common/offers.py
CITY = {i: "Goa" if i <= 6 else "Jaipur" for i in range(1, 13)}
NAMES = ["Old Goa churches walk", "Dudhsagar falls day trip", "Mandovi sunset cruise", "Spice farm with lunch", "Fort Aguada and the beaches", "Chorao island birding",
         "Amber Fort morning", "Old city food walk", "Nahargarh sunset", "Hot air balloon ride", "Block printing workshop", "Jantar Mantar and City Palace"]
SUPPLIERS = {
    "STUB-P": dict(name="Stub tour supplier P", currency="INR", payment="pay later", cancellation="Free cancellation until 24 hours before",
                   seasons=[("2026-12-20", "2027-01-05", 1.30)], closed=["2027-01-26"], no_weekday=[], sells=range(1, 13)),
    "STUB-Q": dict(name="Stub tour supplier Q", currency="USD", payment="prepaid", cancellation="Free cancellation until 48 hours before",
                   seasons=[("2026-12-15", "2027-01-10", 1.25), ("2027-06-01", "2027-09-30", 0.80)], closed=[], no_weekday=[], sells=range(1, 9)),
    "STUB-R": dict(name="Stub tour supplier R", currency="AED", payment="prepaid", cancellation="Non-refundable",
                   seasons=[("2027-03-20", "2027-03-31", 1.40)], closed=[], no_weekday=[6], sells=range(1, 13, 2)),
}
SHIFT = {"STUB-P": (1.00, 0.04), "STUB-Q": (0.98, -0.03), "STUB-R": (1.01, 0.05)}   # each supplier's own price level, varying by product


def product_id(i):
    return f"STUB-T{i:02d}"


def listing_id(code, i):
    return f"S{code[-1]}-{i:02d}"


def listings(code):
    """{listing_id: rate plan} for one stub supplier."""
    s, out = SUPPLIERS[code], {}
    base, step = SHIFT[code]
    for i in s["sells"]:
        inr = (1200 + 350 * i) * (base + step * ((i % 3) - 1))
        adult = round(inr / FX[s["currency"]], 2)
        options = [dict(option_id="STD", option_name="Shared group", slots=["09:00", "14:00"], seats=12, adult=adult, child=round(adult / 2, 2))]
        if i % 2 == 0:
            options.append(dict(option_id="PVT", option_name="Private", slots=["10:00"], seats=6, adult=round(adult * 2.5, 2), child=None))
        out[listing_id(code, i)] = dict(listing_id=listing_id(code, i), product_id=product_id(i), title=NAMES[i - 1], city=CITY[i], options=options,
                                       weekdays=[d for d in ([0, 2, 4, 5] if i % 3 == 0 else range(7)) if d not in s["no_weekday"]],
                                       closed=s["closed"] + (["2027-03-01", "2027-03-02", "2027-03-03"] if i == 2 else []), seasons=list(s["seasons"]))
    return out


def factor(plan, date):
    """Season factor of a date: the last matching season wins (a rate plan change is added at the end)."""
    f = 1.0
    for a, b, x in plan["seasons"]:
        if a <= date <= b:
            f = x
    return f


def price(plan, option, date, adults, children):
    """What the stub charges, in its currency. None: children are not allowed on this option."""
    if children and option["child"] is None:
        return None
    return round((option["adult"] * adults + (option["child"] or 0) * children) * factor(plan, date), 2)
