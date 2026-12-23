"""
Draws the supplier-sync architecture diagrams as SVG (editable source) and PNG (for slides).

  python make_diagrams.py            writes plan1.svg, plan2.svg, plan3.svg, matching.svg, schema_mapping.svg (+ .png if Chrome is found)

Every box describes what the prototype in "2nd submission/system" actually does; nothing here is planned-only.
Colours: InsightOS palette (lime #BAF91A, light lime #E2FF99, violet #876DFF, ink #101312, white).
"""
import shutil
import subprocess
from html import escape
from pathlib import Path

OUT = Path(__file__).resolve().parent
LIME, LIGHT, VIOLET, INK, WHITE, GREY, MUTED = "#BAF91A", "#E2FF99", "#876DFF", "#101312", "#FFFFFF", "#F3F4F1", "#5C615E"
FONT = "Geist, 'Inter', 'Helvetica Neue', Arial, sans-serif"
MONO = "'Geist Mono', 'JetBrains Mono', Menlo, monospace"

STYLES = {                      # fill, stroke, title colour, text colour
    "supplier": (LIGHT, INK, INK, INK),
    "compute": (WHITE, INK, INK, MUTED),
    "accent": (LIME, INK, INK, INK),
    "kafka": (VIOLET, VIOLET, WHITE, WHITE),
    "store": (INK, INK, LIME, "#D9DCD7"),
    "ui": (GREY, INK, INK, MUTED),
}


class Svg:
    def __init__(self, w, h, title, subtitle):
        self.w, self.h, self.parts = w, h, []
        self.text(40, 58, title, 30, INK, weight=700)
        self.text(40, 88, subtitle, 15, MUTED)

    def text(self, x, y, s, size=14, color=INK, weight=400, anchor="start", mono=False):
        fam = MONO if mono else FONT
        self.parts.append(f'<text x="{x}" y="{y}" font-family="{fam}" font-size="{size}" font-weight="{weight}" '
                          f'fill="{color}" text-anchor="{anchor}" xml:space="preserve">{escape(s)}</text>')

    def box(self, x, y, w, h, title, lines=(), kind="compute", tag=None):
        fill, stroke, tc, lc = STYLES[kind]
        self.parts.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="14" fill="{fill}" stroke="{stroke}" stroke-width="1.6"/>')
        self.text(x + 16, y + 28, title, 16, tc, weight=650)
        if tag:
            tw = 9 + 7.2 * len(tag)
            self.parts.append(f'<rect x="{x + w - tw - 12}" y="{y + 12}" width="{tw}" height="22" rx="11" fill="{LIME if kind != "accent" else INK}"/>')
            self.text(x + w - tw / 2 - 12, y + 27, tag, 11.5, INK if kind != "accent" else LIME, weight=600, anchor="middle", mono=True)
        for i, ln in enumerate(lines):
            mono = ln.startswith("`")
            self.text(x + 16, y + 52 + i * 20, ln.strip("`"), 13 if mono else 13.5, lc, mono=mono)

    def group(self, x, y, w, h, label):
        self.parts.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="20" fill="none" stroke="{INK}" '
                          f'stroke-width="1.2" stroke-dasharray="6 6"/>')
        self.parts.append(f'<rect x="{x + 18}" y="{y - 11}" width="{8 + 7.6 * len(label)}" height="22" fill="{WHITE}"/>')
        self.text(x + 22, y + 5, label, 12.5, MUTED, weight=600, mono=True)

    def arrow(self, pts, label=None, at=None, color=INK, dashed=False):
        d = "M" + " L".join(f"{x},{y}" for x, y in pts)
        dash = ' stroke-dasharray="5 5"' if dashed else ""
        mk = "url(#av)" if color == VIOLET else "url(#a)"
        self.parts.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="1.8"{dash} marker-end="{mk}"/>')
        if label:
            lx, ly = at or ((pts[0][0] + pts[-1][0]) / 2, (pts[0][1] + pts[-1][1]) / 2 - 8)
            tw = 10 + 6.9 * len(label)
            self.parts.append(f'<rect x="{lx - tw / 2}" y="{ly - 14}" width="{tw}" height="20" rx="6" fill="{WHITE}" opacity="0.95"/>')
            self.text(lx, ly, label, 12, MUTED, anchor="middle", mono=True)

    def legend(self, x, y, items):
        for i, (kind, label) in enumerate(items):
            fill, stroke = STYLES[kind][:2]
            cx = x + i * 190
            self.parts.append(f'<rect x="{cx}" y="{y}" width="18" height="18" rx="5" fill="{fill}" stroke="{stroke}"/>')
            self.text(cx + 26, y + 14, label, 13, MUTED)

    def note(self, x, y, lines, size=13):
        for i, ln in enumerate(lines):
            self.text(x, y + i * 20, ln, size, MUTED)

    def save(self, name):
        defs = (f'<defs><marker id="a" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">'
                f'<path d="M0,0 L10,5 L0,10 z" fill="{INK}"/></marker>'
                f'<marker id="av" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">'
                f'<path d="M0,0 L10,5 L0,10 z" fill="{VIOLET}"/></marker></defs>')
        svg = (f'<svg xmlns="http://www.w3.org/2000/svg" width="{self.w}" height="{self.h}" viewBox="0 0 {self.w} {self.h}">'
               f'{defs}<rect width="100%" height="100%" fill="{WHITE}"/>' + "\n".join(self.parts) + "</svg>")
        (OUT / f"{name}.svg").write_text(svg)
        return OUT / f"{name}.svg"


LEGEND = [("supplier", "supplier data"), ("compute", "our service"), ("kafka", "Kafka topic"),
          ("store", "database / cache"), ("ui", "user-facing")]


def suppliers(s, x, y, gap=118):
    for i, (sup, desc) in enumerate([("A", "JSON, full field set"), ("B", "XML-style, shorter names"), ("C", "bed bank, abbreviations")]):
        s.box(x, y + i * gap, 230, 96, f"Supplier {sup}", [desc, "dump · batch · events"], "supplier")
    return [(x + 230, y + i * gap + 48) for i in range(3)]


def query_side(s, x, y):
    """UI box at y, query service below it at y + 120 (150 tall)."""
    s.box(x, y, 300, 74, "Dashboard / search UI", ["hotels, rooms, cheapest offer"], "ui")
    y += 120
    s.box(x, y, 300, 150, "Query service", ["1  mapping lookup (PostgreSQL)", "2  offers from Redis cache",
                                              "3  miss → supplier APIs in parallel,", "    8 s timeout, convert answers", "4  rank by total price (INR)"],
          "compute", tag="D")
    s.arrow([(x + 150, y), (x + 150, y - 44)], "answers", at=(x + 150, y - 16))


# ------------------------------------------------------------------ Plan 1
def plan1():
    s = Svg(1600, 880, "Plan 1 · PostgreSQL + job workers",
            "Ingestion writes every supplier message into PostgreSQL; matcher workers claim jobs from a table. No message broker.")
    outs = suppliers(s, 40, 150)
    s.box(330, 210, 250, 170, "Ingestion", ["upsert by version", "(old versions ignored)", "1,000 messages per transaction",
                                           "one 'match' or 'rate' job", "per message"], "compute", tag="A·B·C")
    for (x, y) in outs:
        s.arrow([(x, y), (300, y), (300, 295), (328, 295)])

    s.group(640, 130, 520, 530, "PostgreSQL")
    s.box(665, 160, 225, 210, "Staging", ["`p1_listing", "`p1_token", "`p1_offer_raw", "`p1_job", "raw listings, blocking tokens,", "rates, work queue"], "store")
    s.box(910, 160, 225, 210, "Master (TBO side)", ["`hotel_map", "`room_listing · room_map", "`offer_conv", "`review_queue", "merged hotels, rooms, offers"], "store")
    s.arrow([(580, 295), (663, 295)], "write")

    s.box(665, 430, 470, 200, "Matcher workers × N", [
        "claim 20 jobs: FOR UPDATE SKIP LOCKED",
        "jobs held > 30 s by a dead worker are taken over",
        "match job: block in SQL (2 km box + rare tokens)",
        "  → 12 features → random forest → resolve",
        "  under a per-city advisory lock (no duplicate hotels)",
        "rate job: convert offer → write cache",
        "rooms re-mapped for every hotel touched"], "accent")
    s.arrow([(760, 370), (760, 428)], "jobs")
    s.arrow([(1030, 428), (1030, 372)], "hotels")

    query_side(s, 1240, 140)
    s.arrow([(1135, 330), (1238, 330)], "lookup")
    s.box(1240, 470, 300, 110, "Redis offer cache", ["`rates:<room_listing_id>", "converted offers per room"], "store")
    s.arrow([(1135, 525), (1238, 525)], "rates")
    s.arrow([(1390, 470), (1390, 412)], "offers", at=(1390, 446))
    s.note(40, 730, ["Scenarios: A = bulk merge of a full dump · B = batch of changes · C = event stream · D = queries.",
                     "Strength: one database, simplest to run. Limit: the database is also the queue, so ingestion, matching and queries compete for it."])
    s.legend(40, 810, LEGEND)
    return s.save("plan1")


# ------------------------------------------------------------------ Plan 2 / 3 share the Kafka layout
def kafka_plan(name, title, subtitle, matcher_title, matcher_lines, tag, notes):
    s = Svg(1960, 940, title, subtitle)
    outs = suppliers(s, 40, 150)
    s.box(330, 225, 220, 140, "Producer", ["one event per change", "content keyed by city,", "rates keyed by room"], "compute", tag="A·B·C")
    for (x, y) in outs:
        s.arrow([(x, y), (300, y), (300, 295), (328, 295)])

    s.group(600, 130, 300, 520, "Kafka (KRaft, 1 broker)")
    topics = [("events.content", "8 partitions · key: city"), ("events.rates", "8 partitions · key: room"),
              ("listings.matched", "8 partitions · scored pairs"), ("errors", "1 partition")]
    ty = {}
    for i, (t, d) in enumerate(topics):
        y = 160 + i * 120
        s.box(620, y, 260, 92, t, [d], "kafka")
        ty[t] = y + 46
    s.arrow([(550, 270), (590, 270), (590, ty["events.content"]), (618, ty["events.content"])], color=VIOLET)
    s.arrow([(550, 320), (590, 320), (590, ty["events.rates"]), (618, ty["events.rates"])], color=VIOLET)

    s.box(950, 140, 300, 190, matcher_title, matcher_lines, "accent", tag=tag)
    s.arrow([(880, ty["events.content"]), (948, ty["events.content"])], "read", color=VIOLET)
    s.arrow([(1100, 330), (1100, 380), (910, 380), (910, ty["listings.matched"]), (882, ty["listings.matched"])], "write pairs", at=(1010, 372), color=VIOLET)

    s.box(950, 430, 300, 170, "Master writer", ["bulk: best pairs first, one", "  partner per supplier (union-find)",
                                                "events: versions + tombstones,", "  join best hotel or start one,", "  re-map rooms of hotels touched"], "compute")
    s.arrow([(880, ty["listings.matched"] + 20), (920, ty["listings.matched"] + 20), (920, 515), (948, 515)], color=VIOLET)

    s.box(950, 650, 300, 150, "Offer-cache consumers × N", ["group offer-cache", "convert each offer:", "total INR, board, refund rule,",
                                                             "pay at hotel"], "compute")
    s.arrow([(880, ty["events.rates"] + 20), (930, ty["events.rates"] + 20), (930, 725), (948, 725)], color=VIOLET)

    s.box(1310, 430, 260, 150, "PostgreSQL (TBO side)", ["`hotel_map", "`room_listing · room_map", "`offer_conv", "`review_queue"], "store")
    s.arrow([(1250, 505), (1308, 505)], "upsert")
    s.box(1310, 650, 260, 110, "Redis offer cache", ["`rates:<room_listing_id>"], "store")
    s.arrow([(1250, 705), (1308, 705)], "write")
    query_side(s, 1630, 260)
    s.arrow([(1570, 450), (1628, 450)], "lookup")
    s.arrow([(1570, 705), (1600, 705), (1600, 500), (1628, 500)], "offers", at=(1600, 610))
    s.note(40, 840, notes)
    s.legend(40, 900, LEGEND)
    return s.save(name)


def plan2():
    return kafka_plan(
        "plan2", "Plan 2 · Kafka event log + Spark matcher",
        "Every supplier change is written once to Kafka; each consumer reads at its own pace and restarts from its last committed offset.",
        "Spark matcher", ["batch: read events.content to the end,", "  match every city in parallel",
                          "stream: Structured Streaming,", "  10 s micro-batch trigger,", "  per-city state", "same Python core (features + model)"],
        "Spark",
        ["Scenario A uses the batch job; B and C use the streaming job. The 10 s trigger is Spark's batching interval, so a change waits for the next batch.",
         "Strength: replay and crash recovery from the log; a second cluster (Spark) to run."])


def plan3():
    return kafka_plan(
        "plan3", "Plan 3 · Kafka event log + Rust matcher",
        "Same topics, writer and caches as Plan 2; only the matcher changes: a Rust Kafka consumer instead of Spark.",
        "Rust matcher", ["rdkafka consumer, rayon threads", "bulk: read to the end, all cities",
                         "  in parallel", "stream: batch closes after 100 ms", "  or 2,000 messages, then commit",
                         "trees exported from Python, parity-tested"],
        "Rust",
        ["No trigger interval: the stream loop polls continuously and scores whatever has arrived, so a change is matched within one short batch.",
         "Strength: fastest matcher, Kafka is the only cluster. Cost: features re-implemented in Rust and kept identical by a parity test."])


# ------------------------------------------------------------------ matching algorithm
def matching():
    s = Svg(1600, 1040, "Hotel matching algorithm (shared by all three plans)",
            "Plans differ in how data moves; these steps and the trained model are the same everywhere. Plan 3 runs steps 1–4 in Rust.")
    W, H, G = 350, 250, 40
    row1 = [
        ("1  Normalise", ["lower-case, '&' → 'and', strip punctuation", "expand abbreviations", "  htl → hotel, rd → road, ste → suite",
                          "core name: drop generic and city words", "phone: last 10 digits; house number", "rare-word tokens for blocking"], "compute", None),
        ("2  Block", ["only compare within one city", "candidate = a listing from another", "  supplier that is",
                      "  · within 2 km (0.02° grid), or", "  · shares a rare token (in ≤ max(3,", "    2%) of the city's listings)"], "compute", None),
        ("3  Compare: 12 features", ["`name_jw  name_tsr  name_tset", "`name_tfidf  core_jw  core_tset", "`addr_tset  addr_tfidf  house_eq",
                                     "`geo_km  phone_eq  star_diff", "string similarity, char-trigram", "TF-IDF, distance, exact keys"], "compute", None),
        ("4  Score", ["random forest, 300 trees", "trained on a separate training set", "output: match probability p",
                      "(Plan 3: same trees, exported", " to JSON for Rust)"], "accent", None),
    ]
    x0, y1 = 40, 140
    for i, (t, lines, kind, tag) in enumerate(row1):
        x = x0 + i * (W + 40)
        s.box(x, y1, W - 10, H, t, lines, kind, tag)
        if i:
            s.arrow([(x - 50, y1 + H / 2), (x - 2, y1 + H / 2)])

    # decide
    y2 = 470
    s.box(40, y2, 520, 230, "5  Decide (two thresholds)", ["thresholds learnt from out-of-fold scores on training data"], "compute")
    bands = [(LIME, INK, "p ≥ t_high (0.55)", "accept the pair (F1-best threshold)"),
             (LIGHT, INK, "0.24 ≤ p < 0.55", "review_queue: a person decides"),
             (GREY, MUTED, "p < t_low (0.24)", "keep separate (recall ≥ 99.5% above)")]
    for i, (f, c, a, b) in enumerate(bands):
        yy = y2 + 80 + i * 46
        s.parts.append(f'<rect x="60" y="{yy}" width="480" height="38" rx="10" fill="{f}" stroke="{INK}" stroke-width="1"/>')
        s.text(76, yy + 24, a, 13, c, weight=650, mono=True)
        s.text(260, yy + 24, b, 13, c)
    s.arrow([(1550 - 160, y1 + H), (1550 - 160, 430), (300, 430), (300, y2 - 2)])

    s.box(600, y2, 460, 230, "6  Resolve into hotels", [
        "bulk: take accepted pairs best first;", "  at most one partner per other supplier;",
        "  union-find never puts two listings of", "  one supplier in the same hotel",
        "events: join the best accepted candidate's", "  hotel, else start a new hotel",
        "versions + tombstones: late or repeated", "  events change nothing"], "accent")
    s.arrow([(560, y2 + 40), (598, y2 + 40)], "accepted")

    s.box(1100, y2, 460, 230, "Result: hotel_map", ["one hotel key per real hotel", "`listing_id → hotel_key, supplier, version",
                                                    "every later step works inside", "one matched hotel only"], "store")
    s.arrow([(1060, y2 + 115), (1098, y2 + 115)])

    y3 = 760
    s.box(40, y3, 480, 210, "7  Map rooms (inside one hotel)", ["parse each supplier's room name:", "  A 'Deluxe Room, 1 King Bed, Sea View'",
                                                               "  B 'Deluxe King Sea Facing'   C 'DLX KNG SV'", "class must agree; bed and view must not", "  conflict; ties → closest price, same board",
                                                               "one room per supplier per room type"], "compute")
    s.box(560, y3, 480, 210, "8  Convert offers", ["total price in INR (currency, per-night", "  vs per-stay basis, taxes)",
                                                   "board: RO / BB / ...", "free-cancellation hours, non-refundable",
                                                   "pay at hotel, availability", "→ comparable offers, cheapest first"], "compute")
    s.box(1080, y3, 480, 210, "9  Enrich the golden record", ["amenities: rules map each supplier's wording", "  to one name; 'nearby …' lines rejected",
                                                             "photos: perceptual hash (dHash) on 4 centre", "  crops; same photo if ≤ 10 bits apart;",
                                                             "  keep the largest copy", "(demo: Goa and Dubai)"], "compute")
    s.arrow([(1330, y2 + 230), (1330, 735), (280, 735), (280, y3 - 2)])
    s.arrow([(520, y3 + 105), (558, y3 + 105)])
    s.arrow([(1040, y3 + 105), (1078, y3 + 105)])
    s.legend(40, 1000, [("compute", "step"), ("accent", "learnt / decision"), ("store", "stored result")])
    return s.save("matching")


# ------------------------------------------------------------------ schema auto-mapping (dashboard, suggest() in server.py)
def schema_mapping():
    s = Svg(1600, 1120, "Schema auto-mapping: supplier fields → TBO columns",
            "What the dashboard's Auto-map does (suggest() in dashboard/server.py). Every number here is the one the code uses.")
    y1, h1 = 130, 200
    s.box(40, y1, 560, h1, "1  Learn the supplier's fields from real records", [
        "/db: first 2,500 records · /batch: since 0, 1,000 events", "/stream: replayed from 0 (up to 1,000 or 6 s)",
        "flatten every record into paths, per record kind:", "`upsert:hotel.name   upsert:rooms[].room_name",
        "`rate:offer.price     delete:kind", "keep types, example values, feeds it came from"], "supplier")
    s.box(40, y1 + h1 + 30, 560, 170, "2  Read TBO's columns", [
        "information_schema.columns for 7 tables:", "`hotel  room_type  photo  amenity",
        "`offer  supplier_listing  supplier_room", "columns TBO fills itself are locked (ids,", "  timestamps, source): never mapped"], "store")
    s.box(660, y1 + 110, 300, 190, "3  Pair them up", [
        "every open TBO column", "× every supplier field", "", "skip a field from the wrong", "kind of record (a price field", "is never a hotel column)"], "compute")
    s.arrow([(600, y1 + 100), (630, y1 + 100), (630, y1 + 170), (658, y1 + 170)])
    s.arrow([(600, y1 + h1 + 115), (630, y1 + h1 + 115), (630, y1 + 240), (658, y1 + 240)])

    # four signals
    sx, sy, sw, sh = 1010, 130, 550, 96
    sig = [("Name", "× 0.50", ["same after normalising → 1.0 · known synonym → 0.9", "  (lon~lng, url~file, payment~pay_at_hotel)", "else 0.8 × string similarity"]),
           ("Context", "× 0.35", ["field sits where the table's data lives → 1.0", "  (rooms[].* → room_type, offer.* → offer)", "same record kind, elsewhere → 0.4"]),
           ("Type", "× 0.15", ["fits the column → 1.0", "only nulls in the sample → 0.7", "mismatch → 0.3, and a 'convert' note"]),
           ("Values", "+ 0.04", ["example values look like the column", "  kind = \"delete\" → deleted", "  (breaks ties between equal names)"])]
    for i, (t, wgt, lines) in enumerate(sig):
        y = sy + i * (sh + 12)
        s.box(sx, y, sw, sh, t, [], "compute", tag=wgt)
        for j, ln in enumerate(lines):
            s.text(sx + 130, y + 30 + j * 20, ln, 13, MUTED)
        s.arrow([(960, y1 + 205), (985, y1 + 205), (985, y + sh / 2), (sx - 2, y + sh / 2)])

    y2 = 600
    s.box(1010, y2, 550, 150, "4  Score", ["`score = 0.50·name + 0.35·context + 0.15·type (+0.04)",
                                            "the 5 best fields per TBO column are kept:", "they are the 'Best matches' when you click a column"], "accent")
    s.arrow([(1285, sy + 4 * (sh + 12) - 12), (1285, y2 - 2)])

    s.box(40, y2, 920, 250, "5  Decide: best scores first, one pass", ["a link is made automatically only when it is safe; everything else waits for a person"], "compute")
    bands = [(LIME, INK, "score ≥ 0.70 and context 1.0", "auto-link"),
             (LIME, INK, "score ≥ 0.90", "auto-link, even if off-context or the field is already used in that table"),
             (LIGHT, INK, "field already used in that table", "only for a designed double use: availability → available + rooms_left"),
             (GREY, MUTED, "anything else", "left empty: shown with its best matches, a person links it")]
    for i, (f, c, a, b) in enumerate(bands):
        yy = y2 + 72 + i * 42
        s.parts.append(f'<rect x="60" y="{yy}" width="880" height="34" rx="10" fill="{f}" stroke="{INK}" stroke-width="1"/>')
        s.text(76, yy + 22, a, 12.5, c, weight=650, mono=True)
        s.text(370, yy + 22, b, 13, c)
    s.arrow([(1008, y2 + 75), (962, y2 + 75)])

    y3 = 900
    s.box(40, y3, 560, 170, "6  Flag what needs converting", ["known pairs carry a rule, e.g.", "`rate:offer.price → offer.total_inr",
                                                               "  to INR, whole stay, taxes in", "`amenities[] → amenity: 'AC' → 'Air conditioning'",
                                                               "type mismatches and wrong-kind links too"], "compute")
    s.box(640, y3, 440, 170, "7  A person reviews", ["auto links show their score (auto · 95%)", "click a column, pick a field, or drag",
                                                    "a field onto a column (manual)", "× unlinks; Auto-map refills empty ones"], "ui")
    s.box(1120, y3, 440, 170, "Saved: supplier.mapping", ["`{links: [{tbo: 'hotel.name',", "`  src: 'upsert:hotel.name',",
                                                          "`  how: 'auto', score: 1.0, note}]}", "read later by the sync worker"], "store")
    s.arrow([(300, y2 + 250), (300, y3 - 2)])
    s.arrow([(600, y3 + 85), (638, y3 + 85)])
    s.arrow([(1080, y3 + 85), (1118, y3 + 85)])

    s.text(40, 1100, "Measured on supplier 2 (46 fields): 34 of 37 open TBO columns auto-linked; the 3 left empty (hotel.chain, hotel.locality, photo.kind) are not sent by the supplier.", 13, MUTED)
    return s.save("schema_mapping")


def to_png(svg):
    chrome = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
    if not chrome:
        return None
    w, h = (int(v) for v in svg.read_text().split('viewBox="0 0 ')[1].split('"')[0].split())
    html = svg.with_suffix(".render.html")
    html.write_text('<html><head><link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Geist:wght@400;600;700'
                    '&family=Geist+Mono:wght@400;600&display=block"><style>body{margin:0}</style></head><body>'
                    + svg.read_text() + "</body></html>")
    png = svg.with_suffix(".png")
    subprocess.run([chrome, "--headless=new", "--disable-gpu", "--hide-scrollbars", "--force-device-scale-factor=2",
                    "--virtual-time-budget=4000", f"--window-size={w},{h}", f"--screenshot={png}", html.as_uri()],
                   check=True, capture_output=True)
    html.unlink()
    return png


if __name__ == "__main__":
    for f in (plan1, plan2, plan3, matching, schema_mapping):
        svg = f()
        print(svg.name, "->", to_png(svg) or "no Chrome: SVG only")
