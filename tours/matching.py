"""
Reads a tour as each supplier words it, and decides which product it is.

Two tours are the same product only if ALL of these agree: city, the set of attractions, what is included, shared or private,
standard or premium access, and the duration. A ticket and a guided tour of the same place are different products, so are the same
tour with and without lunch. No similarity score decides this: a traveller who paid for lunch must get lunch. Only the attraction names
are compared loosely (typos, abbreviations, OpenStreetMap or Wikidata name), against TBO's list of places in that city.
"""
import hashlib
import re
import unicodedata
from itertools import combinations

from rapidfuzz import fuzz

FX = {"INR": 1.0, "USD": 85.0, "AED": 23.1, "THB": 2.5, "SGD": 65.0, "GBP": 110.0}
ADULTS = 2
SHORT = {"mus": "museum", "pal": "palace", "tmpl": "temple", "intl": "international", "natl": "national", "st": "saint"}
CONTENT = {                                                    # what can be included, in every wording seen in the feeds
    "guide": r"(?<!audio )(?<!self-)\bguide\b", "audio_guide": r"audio (guide|tour)|self-guided", "lunch": r"\blunch\b", "dinner": r"\bdinner\b",
    "transfer": r"pick-?up|drop-?off|hotel transfers?|return transport|\btrf\b", "skip_line": r"skip-the-line|fast[- ]track|priority entrance|no waiting in line",
    "ticket": r"ticket|entrance fee|admission|\btkt\b"}
CONTENT = {k: re.compile(v, re.I) for k, v in CONTENT.items()}
NOT_INCL = re.compile(r"please note:[^.]*not included\.?|not included:[^.]*\.?|(audio guide|[a-z]+) not incl\b", re.I)
KINDS = re.compile(r":? (entry ticket|guided tour)\b.*$| (guided tour|entry)( tkt)?( w/ .*| premium.*)?$|( (half|full) day city tour.*)$", re.I)
OK, SURE_GAP = 80, 4                                           # an attraction name must score 80 of 100, and 4 more than the next best


def simple(s):
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower().replace("'", "")
    return " ".join(SHORT.get(w, w) for w in re.sub(r"[^a-z0-9]+", " ", s).split() if w != "the")


class Places:
    """TBO's attractions of every city, and the search for the ones a title names."""

    def __init__(self, rows):
        self.by_city = {}
        for a in rows:
            c = self.by_city.setdefault(simple(a["city"]), dict(name=a["city"], places=[]))
            c["places"].append(dict(id=a["attraction_id"], name=a["name"], lat=a["lat"], lon=a["lon"], names={simple(n) for n in (a["name"], a["other_name"]) if n}))

    def best(self, text, city):
        """The place this text names, or None when none is close enough or two are equally close."""
        t = simple(text)
        forms = {t, re.sub(rf" {re.escape(simple(city['name']))}$", "", t)} - {""}
        score = lambda p: max((max(fuzz.ratio(f, n), fuzz.token_sort_ratio(f, n)) for f in forms for n in p["names"]), default=0)
        top = sorted(((score(p), p["id"]) for p in city["places"]), reverse=True)[:2]
        if not top or top[0][0] < OK or (len(top) > 1 and top[0][0] < 100 and top[0][0] - top[1][0] < SURE_GAP):
            return 0, None
        return top[0]

    def find(self, text, city):
        """Titles join places with " & ", but some places have one in their own name: try every way to cut, keep the best."""
        parts = re.split(r" & ", text)
        best = (0, None)
        for n in range(len(parts)):
            for cuts in combinations(range(1, len(parts)), n):
                pieces = [" & ".join(parts[a:b]) for a, b in zip((0, *cuts), (*cuts, len(parts)))]
                hits = [self.best(p, city) for p in pieces]
                if all(h[1] for h in hits):
                    best = max(best, (min(h[0] for h in hits), [h[1] for h in hits]), key=lambda x: x[0])
        return best[1]


def names_part(title):
    """The title without the supplier's own words around the places."""
    t = re.sub(r"^(visit|explore|experience|discover) ", "", title, flags=re.I)
    t = re.sub(r"^(full|half)-day city tour: ", "", t, flags=re.I)
    t = re.sub(r" - private tour for your group only$| - premium access.*$| \(private\).*$", "", t, flags=re.I)
    t = KINDS.sub("", t)
    return re.sub(r" with (?:(?!&).)*$", "", t)


def minutes(t):
    t = t.lower()
    if "half day" in t:
        return 240
    if "full day" in t:
        return 480
    if m := re.search(r"([\d.]+)\s*(h|min)", t):
        return round(float(m.group(1)) * (60 if m.group(2) == "h" else 1))
    return None


def price(r):
    """Total in rupees for 2 adults, taxes included."""
    v = r["price"] * FX[r["currency"]] * (1 if "group" in r["price_basis"].lower() else ADULTS)
    if m := re.search(r"excluded \((\d+)%", r["taxes"]):
        v *= 1 + int(m.group(1)) / 100
    return round(v, 2)


def cancel_hours(t):
    if re.search(r"non[- ]?ref|cannot be cancelled", t, re.I):
        return None
    m = re.search(r"(\d+)\s*(hours?|hrs?|days?)", t, re.I)
    return int(m.group(1)) * (24 if m.group(2).lower().startswith("day") else 1) if m else None


def read(r, places):
    """A supplier's tour -> its attributes, or why it could not be read."""
    city = places.by_city.get(simple(r["city"]))
    if not city:
        return dict(problem=f"unknown city {r['city']}")
    text = NOT_INCL.sub(" ", f"{r['title']} . {r['includes'] or r['description']}")
    full = f"{r['title']} {r['description']} {r['includes']}"
    inc = sorted({k for k, rx in CONTENT.items() if rx.search(text)} | {"ticket"})
    out = dict(city=city["name"], attractions=places.find(names_part(r["title"]), city), inclusions=inc, minutes=minutes(r["duration"]),
               private=bool(re.search(r"private|\bpvt\b|per group", f"{full} {r['price_basis']}", re.I)), access="premium" if re.search(r"premium|vip", full, re.I) else "standard")
    if not out["attractions"]:
        out["problem"] = "no attraction of this city matches the title clearly"
    return out


def key(p):
    """Everything but the duration."""
    return (p["city"], tuple(sorted(p["attractions"])), tuple(p["inclusions"]), p["private"], p["access"])


def tour_id(k, m):
    return "TOUR-" + hashlib.sha1(repr((k, m)).encode()).hexdigest()[:10].upper()     # from the content, so the order of suppliers does not matter


def match(listings):
    """listings: {id: attributes} of every supplier -> {id: tour_id or None}, {tour_id: (key, minutes)}, {id: why not}.
    A tour sent without a duration joins the only product that is the same in everything else; with several, a person has to say."""
    known = {}
    for p in listings.values():
        if not p.get("problem") and p["minutes"]:
            known.setdefault(key(p), set()).add(p["minutes"])
    link, tours, notes = {}, {}, {}
    for i, p in listings.items():
        if p.get("problem"):
            link[i], notes[i] = None, p["problem"]
            continue
        k, m = key(p), p["minutes"]
        if not m and len(known.get(k, ())) > 1:
            link[i], notes[i] = None, f"no duration, and products of {' and '.join(str(x) for x in sorted(known[k]))} minutes exist"
            continue
        m = m or next(iter(known.get(k, ())), None)
        link[i] = tour_id(k, m)
        tours[link[i]] = (k, m)
    return link, tours, notes


def title(k, m, name_of):
    """TBO's own wording, from the attributes."""
    _, att, inc, private, access = k
    what = "Tour" if len(att) > 1 else "Guided tour" if "guide" in inc else "Entry with audio guide" if "audio_guide" in inc else "Entry ticket"
    extra = [t for c, t in (("skip_line", "fast-track entry"), ("transfer", "hotel transfers"), ("lunch", "lunch"), ("dinner", "dinner")) if c in inc]
    s = f"{' & '.join(name_of[a] for a in att)}: {what}"
    s += f" with {', '.join(extra[:-1]) + ' and ' + extra[-1] if len(extra) > 1 else extra[0]}" if extra else ""
    return s + (", premium access" if access == "premium" else "") + (" (private)" if private else "")
