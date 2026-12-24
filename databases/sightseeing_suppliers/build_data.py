"""
Builds the seed data of the three sightseeing suppliers P, Q and R from the existing tour suppliers X, Y and Z.

    python3 databases/sightseeing_suppliers/build_data.py

P sells what X sells, Q what Y sells and R what Z sells, in the same words (title, description, inclusions, duration, city,
location). What this adds, the same way on every run (fixed seed):

  - an operator: the company that runs the tour. One real tour has one operator, and each supplier writes its name in its own way
    (R often leaves it out)
  - departure times, the same for one real tour at every supplier (a supplier may sell only some of them)
  - options: one per listing, or two for some guided tours (English or Hindi guide; the same tour, the same price)
  - a rate plan per option for 2027: weekdays it runs, time slots, seats per slot, seasons with a price factor, adult and child
    price, currency, cancellation, payment, closed dates. No row per date
  - 10% of each supplier's listings are held back: the simulator releases them later as new tours
  - what makes real feeds hard, on purpose: Q shortens a place to its first word in 8% of titles ("Explore Burj with licensed
    guide"), Q and R state another duration than the others for 8% of tours ("2 hrs" for a 90-minute tour), and R gives 60% of
    its tours of several places, 15% of its guided tours and 5% of its tickets a title that names no place ("AGRA SIGHTSEEING HALF DAY CITY TOUR
    W/ GUIDE"), with the places in the description only

Written here: data/<code>/listings.jsonl, rateplans.jsonl, new_listings.jsonl. The answer key (which listing is which real tour)
goes to tests/sightseeing/truth/listings_truth.csv, never into the suppliers' data.
"""
import csv
import hashlib
import json
import random
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SOURCE = {"P": "X", "Q": "Y", "R": "Z"}
YEAR_FROM, YEAR_TO = "2027-01-01", "2027-12-31"
DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
SEASONS = {                     # busy times per country: a factor on the price
    "IN": [("2027-01-01", "2027-03-31", 1.10), ("2027-10-01", "2027-12-31", 1.15)],
    "AE": [("2027-01-01", "2027-03-15", 1.10), ("2027-11-15", "2027-12-31", 1.20)],
    "TH": [("2027-01-01", "2027-02-28", 1.10), ("2027-11-01", "2027-12-31", 1.15)],
    "SG": [("2027-06-01", "2027-08-31", 1.10), ("2027-12-15", "2027-12-31", 1.20)],
    "GB": [("2027-06-15", "2027-09-15", 1.20), ("2027-12-15", "2027-12-31", 1.25)]}
HOLIDAYS = {"IN": ["2027-01-26", "2027-08-15", "2027-10-02"], "AE": ["2027-12-02"], "TH": ["2027-04-13", "2027-04-14"],
            "SG": ["2027-08-09"], "GB": ["2027-12-25", "2027-12-26"]}
OP_WORDS = ["Heritage", "City", "Royal", "Explore", "Local", "Sunrise", "Golden", "Classic"]
OP_KINDS = ["Tours", "Travels", "Experiences", "Excursions"]


def rng_of(*parts):
    """A random generator of its own for each thing, so adding one listing does not change the others."""
    return random.Random(int(hashlib.sha1("|".join(map(str, parts)).encode()).hexdigest()[:12], 16))


def operator(city, product):
    r = rng_of("operator", city)
    pool = sorted({f"{city} {w} {k}" for w, k in zip(r.sample(OP_WORDS, 5), r.choices(OP_KINDS, k=5))})
    return pool[rng_of("op", product).randrange(len(pool))]


def operator_as(code, name, listing):
    """How each supplier writes the operator's name."""
    r = rng_of("opname", listing)
    if code == "P":
        return None if r.random() < 0.10 else name
    if code == "Q":
        return None if r.random() < 0.40 else (name + " Pvt Ltd" if r.random() < 0.3 else name)
    if r.random() < 0.60:
        return None
    return name.upper().replace("TOURS", "TRS").replace("TRAVELS", "TRVL").replace("EXPERIENCES", "EXP")


def departures(product, minutes, inclusions):
    r = rng_of("times", product)
    if minutes and minutes >= 480:
        return ["08:00"]
    if "dinner" in inclusions:
        return sorted(r.sample(["18:00", "18:30", "19:00"], 1))
    if inclusions == ["ticket"] or inclusions == ["skip_line", "ticket"] or inclusions == ["audio_guide", "ticket"]:
        return sorted(r.sample(["09:00", "10:00", "11:00", "13:00", "15:00", "16:00"], r.randint(2, 4)))
    return sorted(r.sample(["08:00", "09:00", "09:30", "10:00", "14:00", "15:00"], r.randint(1, 2)))


def weekdays(product):
    r = rng_of("days", product)
    x = r.random()
    if x < 0.65:
        return DAYS
    if x < 0.85:
        shut = r.choice(DAYS)
        return [d for d in DAYS if d != shut]
    return DAYS[1:]                                              # closed on Mondays, like many museums


SHORTER = {60: "90 min", 90: "2 hrs", 120: "90 min", 240: "3 hours", 480: "7 hours"}


def shorten_place(title, places):
    """The first word of the first place the title names, instead of its whole name."""
    for name in sorted(places, key=len, reverse=True):
        m = re.search(re.escape(name), title, re.I)
        first = name.split()[0]
        if m and " " in name and len(first) >= 4:
            return title[:m.start()] + title[m.start():m.start() + len(first)] + title[m.end():]
    return title


def other_duration(code, minutes, text):
    """Q and R round some durations differently from the other suppliers."""
    if minutes not in SHORTER:
        return text
    v = SHORTER[minutes]
    return v.upper().replace(" HOURS", "HRS").replace(" HRS", "HRS").replace(" MIN", "MIN") if code == "R" else v


def generic_title(title, city, several):
    """A wholesaler's title that names no place: the city and a word, then the kind of tour as before."""
    m = re.search(r" (FULL DAY CITY TOUR|HALF DAY CITY TOUR|GUIDED TOUR|ENTRY)\b", title)
    if not m:
        return None
    return f"{city.upper()} {'SIGHTSEEING' if several else 'LANDMARK'}{title[m.start():]}", title[:m.start()]


def per_person(src):
    """The price one adult pays, taxes included, in the supplier's currency. A group price is shared by the 2 adults it is for."""
    v = float(src["price"])
    if m := re.search(r"excluded \((\d+)%", src["taxes"]):
        v *= 1 + int(m.group(1)) / 100
    if "group" in src["price_basis"].lower():
        v /= 2
    return round(v, 2)


def build():
    attractions = {a["attraction_id"]: a for a in csv.DictReader(open(ROOT / "databases/tbo/catalogue/attractions.csv"))}
    truth = {r["listing_id"]: r for r in csv.DictReader(open(ROOT / "tests/truth/tour_listings_truth.csv"))}
    key_rows = []
    for code, src_code in SOURCE.items():
        rows = [json.loads(x) for x in open(ROOT / f"databases/tour_suppliers/data/{src_code}.jsonl")]
        out = HERE / "data" / code
        out.mkdir(parents=True, exist_ok=True)
        live, plans, held = [], [], []
        for src in rows:
            t = truth[src["listing_id"]]
            lid = f"{code}-{src['listing_id'][2:]}"
            product, inc = t["product_id"], sorted(t["inclusions"].split("|"))
            minutes = int(t["minutes"]) if t["minutes"] else None
            first = attractions[t["attraction_qids"].split("|")[0]]
            country, city = first["country"], first["city"]
            r = rng_of("listing", lid)
            times = departures(product, minutes, inc)
            if len(times) > 1 and r.random() < 0.3:
                times = sorted(r.sample(times, r.randint(1, len(times) - 1)))
            options = [dict(option_id=f"{lid}-1", name="Standard")]
            if "guide" in inc and r.random() < 0.3:
                options = [dict(option_id=f"{lid}-1", name="English-speaking guide"), dict(option_id=f"{lid}-2", name="Hindi-speaking guide")]
            adult = per_person(src)
            private = t["private"] == "True"
            child = adult if private else round(adult * (0.5 if inc in (["ticket"], ["skip_line", "ticket"]) else 0.7), 2)
            seats = 6 if private else (rng_of("seats", product).randint(60, 200) if "guide" not in inc else rng_of("seats", product).randint(12, 40))
            closed = sorted(set((HOLIDAYS[country] if rng_of("hol", product).random() < 0.2 else [])
                                + [f"2027-{rng_of('closed', product, i).randint(1, 12):02d}-{rng_of('closed', product, i, 'd').randint(1, 28):02d}"
                                   for i in range(rng_of("nclosed", product).randint(0, 2))]))
            title, duration = src["title"], src["duration"]
            if code == "Q" and rng_of("short", lid).random() < 0.08:
                title = shorten_place(title, [attractions[q]["name"] for q in t["attraction_qids"].split("|")])
            if code in "QR" and rng_of("dur", lid).random() < 0.08:
                duration = other_duration(code, minutes, duration)
            description = src["description"]
            several = "|" in t["attraction_qids"]
            if code == "R" and rng_of("generic", lid).random() < (0.6 if several else 0.15 if "guide" in inc else 0.05):
                if g := generic_title(title, city, several):
                    title, description = g[0], f"VISITS {g[1].replace(' & ', ', ')}. {description}".strip()
            tour = dict(title=title, description=description, includes=src["includes"], excludes=src["excludes"],
                        duration=duration, city=src["city"], lat=src["lat"], lon=src["lon"], operator=operator_as(code, operator(city, product), lid),
                        from_price=src["price"], currency=src["currency"], price_basis=src["price_basis"], taxes=src["taxes"],
                        cancellation=src["cancellation"], payment=src["payment"], start_times=times)
            msg = dict(kind="upsert", listing_id=lid, supplier=code, version=1, tour=tour, options=options)
            mine = [dict(kind="rateplan", plan_id=f"{o['option_id']}-base", listing_id=lid, option_id=o["option_id"], supplier=code, version=1, priority=0,
                         **{"from": YEAR_FROM, "to": YEAR_TO},
                         plan=dict(weekdays=weekdays(product), slots=times, seats=seats,
                                   seasons=[{"from": a, "to": b, "factor": f} for a, b, f in SEASONS[country]],
                                   adult_price=adult, child_price=child, currency=src["currency"], cancellation=src["cancellation"],
                                   payment=src["payment"], closed_dates=closed)) for o in options]
            if rng_of("held", lid).random() < 0.10:
                held.append(dict(listing=msg, rateplans=mine))
            else:
                live.append(msg)
                plans += mine
            key_rows.append(dict(listing_id=lid, product_id=product, attraction_qids=t["attraction_qids"], inclusions=t["inclusions"], access=t["access"],
                                 private=t["private"], minutes=t["minutes"], operator=operator(city, product), held_back=int(bool(held and held[-1]["listing"] is msg))))
        for name, items in (("listings", live), ("rateplans", plans), ("new_listings", held)):
            with open(out / f"{name}.jsonl", "w") as f:
                f.writelines(json.dumps(x, ensure_ascii=False, separators=(",", ":")) + "\n" for x in items)
        print(f"{code} (from {src_code}): {len(live)} tours, {len(plans)} rate plans, {len(held)} held back")
    with open(ROOT / "tests/sightseeing/truth/listings_truth.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(key_rows[0]))
        w.writeheader()
        w.writerows(key_rows)


if __name__ == "__main__":
    build()
