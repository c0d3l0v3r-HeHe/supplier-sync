"""Draws architecture (suppliers -> database) and search (database -> traveller), as .svg and .png:   python3 docs/make_diagram.py"""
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


def architecture():
    s = Svg(1960, 1180, "Supplier sync · Kafka + Rust workers, keyed by city",
            "Full database, batch and stream take the same road. Everything about a city is handled by one worker, in one place, once.")
    # suppliers
    for i, (sup, feeds) in enumerate([("A", "/db · /batch"), ("B", "/db · /stream"), ("C", "/db · /batch · /stream")]):
        y = 190 + i * 130
        s.box(40, y, 230, 96, f"Supplier {sup}", [f"`{feeds}", "own ids, names, currency"], "supplier")
        s.arrow([(270, y + 48), (300, y + 48), (300, 368), (338, 368)])
    s.box(40, 600, 230, 96, "Merge database button", ["`POST /merge/A", "any supplier, any time"], "ui")
    s.arrow([(270, 648), (455, 648), (455, 552)], "start a dump", at=(370, 632))
    # ingestor
    s.box(340, 190, 250, 360, "Ingestor", ["only producer", "", "1  dump → file, checked:", "    cut off = refused", "2  finds the TBO city:", "    Bangalore = Bengaluru",
                                          "3  price or delete: city of", "    the hotel it belongs to", "4  hotel not seen yet:", "    the event waits", "5  saves each feed's position,", "    in order, once Kafka has it"], "compute")
    # kafka
    s.group(660, 150, 330, 480, "Kafka · 7 days · key = city")
    for i, (t, d) in enumerate([("supplier.stream", "live changes · read first"), ("supplier.batch", "pulled changes"), ("supplier.db", "full dumps, then an end marker")]):
        y = 190 + i * 145
        s.box(685, y, 280, 112, t, ["16 partitions · 1 per city", d], "kafka")
        s.arrow([(590, y + 56), (683, y + 56)], color=VIOLET)
    # workers
    s.group(1070, 150, 360, 480, "Rust workers · one consumer group")
    for i, (n, c) in enumerate([("Worker 1", "Bali, Bangkok, Bengaluru, Chennai"), ("Worker 2", "Dubai, Goa, Hyderabad, Jaipur"),
                                ("Worker 3", "Kochi, Kolkata, London, Mumbai"), ("Worker 4", "New Delhi, Phuket, Singapore, Udaipur")]):
        y = 180 + i * 110
        s.box(1095, y, 310, 88, n, [c], "accent")
        s.arrow([(990, 390), (1042, 390), (1042, y + 44), (1093, y + 44)], color=VIOLET)
        s.arrow([(1405, y + 44), (1470, y + 44), (1470, 345), (1528, 345)])
    s.text(1250, 652, "one worker per city at a time; more workers, here or on other computers = fewer cities each", 12.5, MUTED, anchor="middle")
    # database
    s.box(1530, 190, 390, 300, "PostgreSQL · TBO", ["`hotel · room_type · amenity · photo", "`supplier_listing  → which TBO hotel", "`supplier_room     → which room type",
                                                   "`offer             → total in INR", "`review_queue      → a person decides", "`bundled tbo-db, or your own URL", "`partition_state",
                                                   "`  offsets + epoch, saved in the SAME", "`  transaction as the hotels"], "store")
    s.box(1530, 545, 390, 86, "Photo enricher", ["downloads photos, drops copies, adds the new ones"], "compute")
    s.arrow([(1650, 490), (1650, 543)])
    s.arrow([(1800, 545), (1800, 492)])
    # inside a worker
    s.group(40, 720, 1880, 220, "Inside a worker, for every hotel")
    steps = [("1  Version", ["older than what we have?", "skip it. Deleted hotels", "leave a mark, so they", "cannot come back"]),
             ("2  Block", ["same city, and within", "2 km, or same phone,", "name, house number or", "a word (≤ 50 hotels)"]),
             ("3  Match", ["12 similarity scores", "random forest,", "300 trees → 0 to 1", "active model version"]),
             ("4  Decide", ["≥ t_high: link, best first", "t_low–t_high, or two in", "0.05: a person decides", "nothing near: new hotel"]),
             ("5  Merge", ["rooms to room types,", "one supplier at most", "once per hotel"]),
             ("6  Enrich", ["fill empty fields,", "amenities in one", "wording, prices in INR"]),
             ("7  Save", ["everything and the Kafka", "offsets in one", "transaction"])]
    for i, (t, ln) in enumerate(steps):
        x = 65 + i * 265
        s.box(x, 760, 238, 150, t, ln, "accent" if i == 2 else "store" if i == 6 else "compute")
        if i:
            s.arrow([(x - 27, 835), (x - 2, 835)])
    s.text(40, 985, "Why the same hotel is not written twice", 16, INK, weight=650)
    s.note(40, 1010, ["Two suppliers bring the same new hotel at once: both messages have the same city, so one worker takes them one after the other and links the second to the first.",
                      "A worker crashes: before the save, nothing was written and Kafka sends the messages again; after it, the saved offsets show they are done and they are skipped.",
                      "A worker loses its cities but does not know yet: the epoch in partition_state has moved on, so its save is refused.",
                      "The last end marker of a dump re-settles each city as a whole, so the result does not depend on which supplier came first."], 13.5)
    s.legend(40, 1125, [("supplier", "supplier data"), ("compute", "our service"), ("accent", "matcher"), ("kafka", "Kafka topic"), ("store", "database"), ("ui", "user-facing")])
    return s.save("architecture")


def search():
    s = Svg(1560, 800, "Search and booking · prices are asked for, not copied",
            "What a hotel is comes from PostgreSQL. What it costs right now comes from the suppliers, with Redis in between.")
    s.box(40, 330, 220, 110, "Traveller", ["`localhost:8840", "search, compare, book"], "ui")
    s.box(370, 170, 330, 430, "Search service", ["1  hotels of the city, from memory", "    (read again every 5 s)", "2  prices from Redis", "3  missing: ask all suppliers at once,", "    8 s at most, show each answer as", "    it arrives",
                                                   "4  no answer: last known price,", "    marked as old", "5  rank, and say why", "", "before booking: ask the supplier again;", "sold out: next best supplier, same room", "", "one key per booking: never twice", "3 failures in a row: rest 20 s"], "compute")
    s.arrow([(260, 385), (368, 385)])
    s.box(850, 150, 300, 96, "PostgreSQL · TBO", ["hotels, rooms, photos, links,", "last known prices, bookings"], "store")
    s.arrow([(700, 205), (848, 205)])
    s.box(850, 320, 300, 96, "Redis", ["`offers:<room>   newest version wins", "`full:<listing>  15 minutes"], "accent")
    s.arrow([(700, 368), (848, 368)])
    for i, (c, t) in enumerate([("A", "answers in about 0.3 s"), ("B", "answers in about 0.6 s"), ("C", "answers in about 1.2 s")]):
        s.box(850 + 235 * i, 560, 215, 96, f"Supplier {c}", ["`/rates · /book", t], "supplier")
    s.arrow([(700, 530), (957, 530), (957, 558)])
    s.arrow([(957, 530), (1192, 530), (1192, 558)])
    s.arrow([(1192, 530), (1427, 530), (1427, 558)], "all at once", at=(1070, 520))
    s.box(1270, 320, 250, 96, "Kafka", ["price changes from the", "batch and stream feeds"], "kafka")
    s.arrow([(1270, 368), (1152, 368)], "pushed", at=(1210, 358), color=VIOLET)
    s.note(40, 710, ["Ranking, 100 points: price 45 · supplier's booking history 20 · cancellation 15 · pay later 10 · complete listing 10",
                     "Redis away: suppliers are asked. A supplier away: the others and its last known prices. PostgreSQL and Kafka away: search still works, booking waits."], 13.5)
    return s.save("search")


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
    for f in (architecture(), search()):
        print(f.name, "->", to_png(f) or "no Chrome: SVG only")
