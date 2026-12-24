"""C4 diagrams of the system, from the whole system down to the code inside the Rust worker, as .svg and .png in docs/c4/:

    python3 docs/make_c4.py

  1-context            who uses the system, and the outside systems it talks to
  2-containers         the services in docker-compose and how they talk
  2b-kafka-pipeline    supplier feeds -> ingestor -> 3 topics x 16 partitions -> the worker group
  3-worker-components  the parts of the Rust worker (worker/src)
  4a-worker-batch      code: one batch of messages through a worker, and the failure paths
  4b-worker-matching   code: one hotel listing, from event to saved hotel
  5-dependencies       which service depends on which: HTTP, Kafka, SQL, and start-up order
  6-model-loop         review queue -> retrain -> candidate -> activate -> workers switch
  7-remote-workers     workers on another computer: install, the agent calls in, pair, download the image, owner's limits
  8-sightseeing-mediator  the sightseeing pipeline and the mediator beside the hotel side, on the same Kafka, PostgreSQL and Redis
  9-own-database       your own PostgreSQL: the console or .env chooses it, tbo-init sets it up, every service moves to it

Short labels, large text: for engineers who read the code next. Same colours as make_diagram.py.
"""
from pathlib import Path

import make_diagram as md
from make_diagram import GREY, INK, LIGHT, MUTED, STYLES, VIOLET, WHITE, Svg, to_png

OUT = Path(__file__).resolve().parent / "c4"
OUT.mkdir(exist_ok=True)
md.OUT = OUT                                        # Svg.save writes here

LH = 26                                             # line height inside a box
NAMES = {"ui": "person", "accent": "our system / core", "supplier": "outside (simulated)", "compute": "container / component",
         "kafka": "Kafka", "store": "data store"}


def page(w, h, title, subtitle):
    s = Svg(w, h, "", "")
    s.parts = []
    s.text(40, 64, title, 34, INK, weight=700)
    s.text(40, 100, subtitle, 18, MUTED)
    return s


def box(s, x, y, w, title, lines=(), kind="compute", tag=None, h=None):
    """A C4 element: name, then short lines. A line starting with ` is set in mono (technology, file)."""
    fill, stroke, tc, lc = STYLES[kind]
    h = h or (58 + LH * len(lines) if lines else 60)
    s.parts.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="14" fill="{fill}" stroke="{stroke}" stroke-width="1.8"/>')
    s.text(x + 20, y + 38, title, 22, tc, weight=650)
    if tag:
        tw = 14 + 9.5 * len(tag)
        s.parts.append(f'<rect x="{x + w - tw - 14}" y="{y + 16}" width="{tw}" height="28" rx="14" fill="{INK if kind == "accent" else LIGHT}"/>')
        s.text(x + w - tw / 2 - 14, y + 36, tag, 15, LIGHT if kind == "accent" else INK, weight=600, anchor="middle", mono=True)
    for i, ln in enumerate(lines):
        mono = ln.startswith("`")
        s.text(x + 20, y + 68 + i * LH, ln.strip("`"), 16 if mono else 17, lc, mono=mono)
    return h


def person(s, x, y, w, title):
    box(s, x, y, w, title, ["`[Person]"], "ui")
    cx = x + w - 34
    s.parts.append(f'<circle cx="{cx}" cy="{y + 26}" r="9" fill="none" stroke="{INK}" stroke-width="1.8"/>'
                   f'<path d="M{cx - 16},{y + 56} Q{cx},{y + 32} {cx + 16},{y + 56}" fill="none" stroke="{INK}" stroke-width="1.8"/>')


def arrow(s, pts, label=None, at=None, color=INK, dashed=False):
    d = "M" + " L".join(f"{x},{y}" for x, y in pts)
    dash = ' stroke-dasharray="6 6"' if dashed else ""
    mk = "url(#av)" if color == VIOLET else "url(#a)"
    s.parts.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="2"{dash} marker-end="{mk}"/>')
    if label:
        lx, ly = at or ((pts[0][0] + pts[-1][0]) / 2, (pts[0][1] + pts[-1][1]) / 2)
        tw = 14 + 9.2 * len(label)
        s.parts.append(f'<rect x="{lx - tw / 2}" y="{ly - 13}" width="{tw}" height="26" rx="6" fill="{WHITE}"/>')
        s.text(lx, ly + 5, label, 15, INK, anchor="middle", mono=True)


def line(s, pts, color=INK):
    s.parts.append('<path d="M' + " L".join(f"{x},{y}" for x, y in pts) + f'" fill="none" stroke="{color}" stroke-width="2"/>')


def group(s, x, y, w, h, label):
    s.parts.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="20" fill="none" stroke="{INK}" stroke-width="1.4" stroke-dasharray="7 7"/>')
    s.parts.append(f'<rect x="{x + 18}" y="{y - 13}" width="{16 + 9.5 * len(label)}" height="26" fill="{WHITE}"/>')
    s.text(x + 26, y + 6, label, 16, INK, weight=600, mono=True)


def legend(s, x, y, kinds, extra=()):
    cx = x
    for k in kinds:
        k, name = k if isinstance(k, tuple) else (k, NAMES[k])
        fill, stroke = STYLES[k][:2]
        s.parts.append(f'<rect x="{cx}" y="{y}" width="22" height="22" rx="6" fill="{fill}" stroke="{stroke}"/>')
        s.text(cx + 32, y + 17, name, 16, MUTED)
        cx += 70 + 8.6 * len(name)
    for dashed, label in extra:
        dash = ' stroke-dasharray="6 6"' if dashed else ""
        s.parts.append(f'<path d="M{cx},{y + 11} L{cx + 40},{y + 11}" stroke="{INK}" stroke-width="2"{dash} marker-end="url(#a)"/>')
        s.text(cx + 52, y + 17, label, 16, MUTED)
        cx += 90 + 8.6 * len(label)


def footer(s, level):
    s.text(s.w - 40, s.h - 22, f"C4 · {level}", 14, MUTED, anchor="end", mono=True)


# ---------------------------------------------------------------------------------------------------------- 1  context
def context():
    s = page(1840, 860, "C4 · 1 · System context", "Who uses it, and what it talks to.")
    person(s, 60, 170, 320, "Traveller")
    person(s, 60, 360, 320, "TBO operations")
    person(s, 60, 550, 320, "Seller of tours")
    box(s, 660, 150, 480, "TBO Supplier Sync", ["`[Software system]", "hotels and tours from many", "suppliers → one catalogue", "",
                                                  "one virtual schema for live", "prices and availability"], "accent", h=540)
    box(s, 1420, 170, 380, "Hotel suppliers", ["`A · B · C (simulated)"], "supplier")
    box(s, 1420, 330, 380, "Tour suppliers", ["`X · Y · Z (simulated)"], "supplier")
    box(s, 1420, 490, 380, "Sightseeing suppliers", ["`P · Q · R (simulated)"], "supplier")
    box(s, 1420, 630, 380, "PostgreSQL", ["`bundled, or your own URL"], "store")
    arrow(s, [(380, 212), (658, 212)], "search, prices")
    arrow(s, [(380, 402), (658, 402)], "merge, review, settings")
    arrow(s, [(380, 592), (658, 592)], "offers, book")
    arrow(s, [(1140, 212), (1418, 212)], "feeds, rates, book")
    arrow(s, [(1140, 372), (1418, 372)], "tour lists")
    arrow(s, [(1140, 532), (1418, 532)], "feeds, quotes, book")
    arrow(s, [(1140, 672), (1418, 672)], "SQL")
    legend(s, 40, 780, ["ui", "accent", "supplier", "store"])
    footer(s, "level 1 of 4")
    return s.save("1-context")


# ---------------------------------------------------------------------------------------------------------- 2  containers
def containers():
    s = page(2380, 1480, "C4 · 2 · Containers",
             "The services in docker-compose.yml, and workers on other computers. PostgreSQL is the bundled one or your own (diagram 9).")
    person(s, 380, 110, 300, "TBO operations")
    person(s, 1580, 110, 320, "Traveller")
    person(s, 1990, 110, 310, "Seller of tours")
    group(s, 340, 260, 2000, 850, "TBO Supplier Sync · main computer")
    box(s, 380, 290, 300, "Console", ["`Python"])
    box(s, 1180, 290, 300, "Redis", ["`live prices"], "store")
    box(s, 1580, 290, 320, "Search", ["`Python · traveller API"])
    box(s, 380, 500, 300, "Ingestor", ["`Python · only producer"])
    box(s, 780, 500, 300, "Kafka", ["`3 topics × 16 partitions", "`:29092 for other computers"], "kafka")
    box(s, 1180, 500, 300, "Sync workers", ["`Rust · rdkafka"], "accent", tag="×N")
    box(s, 1580, 500, 320, "PostgreSQL", ["`bundled or your own", "`tbo · sightseeing · mediator"], "store")
    box(s, 380, 740, 300, "Tours", ["`Python"])
    box(s, 780, 740, 300, "Trainer", ["`Python · scikit-learn", "`serves models, installs"])
    box(s, 1180, 740, 300, "Models volume", ["`hotel_model_v<N>.json"], "store")
    box(s, 1180, 960, 300, "Photo enricher", ["`Rust · same image"])
    box(s, 40, 500, 250, "Hotel suppliers", ["`A · B · C"], "supplier")
    box(s, 40, 740, 250, "Tour suppliers", ["`X · Y · Z"], "supplier")
    # beside the hotel side: the virtual schema, sightseeing (diagram 8) and the database chosen in the console (diagram 9)
    box(s, 1990, 290, 310, "Mediator", ["`Python · :8870", "`one virtual schema", "`asks suppliers live"], "accent")
    box(s, 1990, 500, 310, "Sightseeing", ["`ingestor · tour workers", "`trainer · console :8831", "`diagram 8"])
    box(s, 1990, 740, 310, "DB setup", ["`tbo-init · empty database:", "`schema + catalogue"])
    box(s, 1990, 940, 310, "Database URL", ["`/config/database.url", "`written by the console", "`services restart on it"], "store")

    arrow(s, [(620, 194), (620, 288)], "browser", at=(620, 214))
    arrow(s, [(1740, 194), (1740, 288)], "browser", at=(1740, 214))
    arrow(s, [(2145, 194), (2145, 288)], "offers, book", at=(2145, 214))
    arrow(s, [(1620, 290), (1620, 240), (165, 240), (165, 498)], "rates, booking", at=(1000, 240))
    arrow(s, [(290, 542), (378, 542)], "HTTP")
    arrow(s, [(680, 542), (778, 542)], "produce", color=VIOLET)
    arrow(s, [(1080, 542), (1178, 542)], "consume", color=VIOLET)
    arrow(s, [(1480, 542), (1578, 542)], "SQL")
    arrow(s, [(530, 374), (530, 498)], "HTTP")
    arrow(s, [(380, 340), (360, 340), (360, 760), (378, 760)])
    arrow(s, [(360, 700), (730, 700), (730, 770), (778, 770)], "HTTP", at=(600, 700))
    arrow(s, [(1330, 586), (1330, 738)], "read", at=(1330, 710))
    arrow(s, [(1080, 782), (1178, 782)], "write", at=(1150, 782))
    arrow(s, [(1000, 850), (1000, 870), (1720, 870), (1720, 612)], "SQL", at=(1600, 870))
    arrow(s, [(930, 500), (930, 445), (1660, 445), (1660, 376)], "price feed", at=(1300, 445), color=VIOLET)
    arrow(s, [(1578, 332), (1482, 332)], "cache")
    arrow(s, [(1840, 374), (1840, 498)], "SQL")
    arrow(s, [(530, 584), (530, 670), (1680, 670), (1680, 612)], "SQL", at=(900, 670))
    arrow(s, [(1480, 1002), (1800, 1002), (1800, 612)], "SQL", at=(1640, 1002))
    arrow(s, [(530, 824), (530, 915), (1760, 915), (1760, 612)], "SQL", at=(1200, 915))
    arrow(s, [(378, 800), (292, 800)], "HTTP")
    arrow(s, [(1988, 400), (1950, 400), (1950, 522), (1902, 522)], "SQL", at=(1950, 455))
    arrow(s, [(1988, 562), (1902, 562)])
    arrow(s, [(1988, 790), (1950, 790), (1950, 598), (1902, 598)], "SQL", at=(1950, 700))
    arrow(s, [(2145, 938), (2145, 852)], "read", at=(2145, 895))

    # another computer on the same network
    group(s, 340, 1190, 2000, 190, "Another computer · same network")
    person(s, 40, 1260, 250, "Its owner")
    box(s, 380, 1250, 300, "Node agent", ["`Python · calls out"])
    box(s, 980, 1250, 300, "Remote workers", ["`Rust · same image"], "accent", tag="×N")
    arrow(s, [(290, 1302), (378, 1302)], "limits", at=(334, 1340))
    arrow(s, [(680, 1292), (978, 1292)], "starts", at=(830, 1292))
    arrow(s, [(378, 1270), (320, 1270), (320, 316), (378, 316)], "poll :8880", at=(320, 1150))
    arrow(s, [(600, 1250), (600, 1150), (850, 1150), (850, 852)], "install, image", at=(720, 1150))
    arrow(s, [(1020, 1250), (1020, 1080), (950, 1080), (950, 852)], "models", at=(1020, 1160))
    arrow(s, [(1100, 1250), (1100, 640), (1050, 640), (1050, 612)], ":29092", at=(1100, 1215), color=VIOLET)
    arrow(s, [(1280, 1300), (1870, 1300), (1870, 612)], "SQL :5434", at=(1600, 1300))
    legend(s, 40, 1420, ["ui", "accent", "compute", "kafka", "store", "supplier"])
    footer(s, "level 2 of 4")
    return s.save("2-containers")


# ---------------------------------------------------------------------------------------------------------- 2b  Kafka zoom
def kafka_pipeline():
    s = page(2200, 940, "C4 · 2b · Feeds → Kafka → workers", "Key = city. Same partition number in all 3 topics, so one worker owns a city. Workers on other computers join the same group.")
    for i, (sup, feeds) in enumerate([("A", "`db · batch"), ("B", "`db · stream"), ("C", "`db · batch · stream")]):
        y = 180 + i * 140
        box(s, 40, y, 260, f"Supplier {sup}", [feeds], "supplier")
        line(s, [(300, y + 42), (330, y + 42)])
    line(s, [(330, 222), (330, 502)])
    box(s, 40, 640, 260, "Merge button", ["`console"], "ui")

    group(s, 370, 140, 640, 520, "Ingestor")
    box(s, 400, 190, 280, "Feed readers", ["`batch · stream"])
    box(s, 400, 420, 280, "Dump jobs", ["`db · checked first"])
    box(s, 730, 250, 250, "Router", ["`city → partition", "named city first"], "accent")
    box(s, 730, 440, 250, "Saver", ["`read-ahead 4", "send, then save, in order"])
    arrow(s, [(855, 360), (855, 438)])
    arrow(s, [(330, 232), (398, 232)])
    arrow(s, [(330, 462), (398, 462)])
    arrow(s, [(680, 232), (700, 232), (700, 290), (728, 290)])
    arrow(s, [(680, 462), (712, 462), (712, 330), (728, 330)])
    arrow(s, [(300, 682), (540, 682), (540, 506)], "start dump", at=(420, 682))

    kx, cw = 1090, 42
    group(s, 1060, 140, 720, 520, "Kafka")
    for w in range(4):
        s.parts.append(f'<rect x="{kx - 5 + w * 4 * cw}" y="172" width="{4 * cw}" height="460" rx="10" fill="{(LIGHT, GREY)[w % 2]}"/>')
        s.text(kx - 5 + w * 4 * cw + 2 * cw, 618, f"worker {w + 1}", 16, INK, weight=600, anchor="middle", mono=True)
    line(s, [(980, 305), (1040, 305)], VIOLET)
    line(s, [(1040, 236), (1040, 516)], VIOLET)
    for i, (t, d) in enumerate([("supplier.stream", "live"), ("supplier.batch", "pulled"), ("supplier.db", "dumps")]):
        y = 180 + i * 140
        s.text(kx, y + 22, t, 18, INK, weight=650, mono=True)
        s.text(kx + 230, y + 22, d, 16, MUTED)
        for p in range(16):
            s.parts.append(f'<rect x="{kx + p * cw}" y="{y + 34}" width="{cw - 6}" height="44" rx="7" fill="{VIOLET}"/>')
            s.text(kx + p * cw + (cw - 6) / 2, y + 62, str(p), 15, WHITE, weight=600, anchor="middle", mono=True)
        arrow(s, [(1040, y + 56), (kx - 6, y + 56)], color=VIOLET)

    group(s, 1840, 140, 320, 520, "group sync-workers")
    for w in range(4):
        y = 170 + w * 120
        box(s, 1860, y, 280, f"Worker {w + 1}", [f"`p{4 * w}–{4 * w + 3} · 4 threads"], "accent")
        arrow(s, [(1780, y + 42), (1858, y + 42)], color=VIOLET)
    box(s, 1860, 720, 280, "Search", ["`group price-cache"])
    arrow(s, [(1700, 660), (1700, 762), (1858, 762)], "prices", at=(1780, 762), color=VIOLET)
    legend(s, 40, 860, [("ui", "console"), "accent", "compute", "kafka", "supplier"])
    footer(s, "level 2, zoomed in")
    return s.save("2b-kafka-pipeline")


# ---------------------------------------------------------------------------------------------------------- 3  worker components
def worker_components():
    s = page(2100, 960, "C4 · 3 · Rust worker components", "worker/src. One process per container, \"worker match\".")
    box(s, 40, 250, 200, "Kafka", ["`3 topics", "`16 partitions"], "kafka")
    box(s, 40, 550, 250, "Model", ["`/models or MODELS_URL", "v1 built in · 300 trees"], "ui")
    box(s, 1850, 250, 230, "PostgreSQL", ["`TBO", "`partition_state", "`model_activation"], "store")
    group(s, 300, 190, 1520, 650, "Rust worker")
    box(s, 330, 250, 320, "Consumer loop", ["`main.rs", "≤ 4,000 msgs / 50 ms", "model check · 2 s"])
    box(s, 700, 250, 300, "Thread pool", ["`main.rs", "4 threads, 1 partition each"])
    box(s, 1050, 250, 320, "Partition runner", ["`main.rs", "skip saved offsets, retry"])
    box(s, 1430, 250, 310, "Store", ["`store.rs", "1 transaction + offsets"])
    box(s, 690, 520, 300, "Matcher", ["`matching.rs", "block · 12 features · RF"], "accent")
    box(s, 1050, 520, 320, "Partition state", ["`state.rs", "its cities, in memory"], "accent")
    box(s, 1430, 520, 310, "Converter", ["`convert.rs", "rooms · prices · amenities"])
    box(s, 330, 690, 320, "Photo enricher", ["`photos.rs", "own container"], "ui")

    arrow(s, [(240, 285), (328, 285)], "poll", color=VIOLET)
    arrow(s, [(330, 330), (242, 330)], "commit", color=VIOLET, dashed=True)
    arrow(s, [(650, 300), (698, 300)])
    arrow(s, [(1000, 300), (1048, 300)])
    arrow(s, [(1370, 300), (1428, 300)])
    arrow(s, [(1740, 300), (1848, 300)], "SQL", at=(1795, 300))
    arrow(s, [(1210, 360), (1210, 518)], "apply", at=(1210, 440))
    arrow(s, [(1580, 360), (1580, 470), (1330, 470), (1330, 518)], "enrich", at=(1455, 470), dashed=True)
    arrow(s, [(1050, 575), (992, 575)], "score")
    arrow(s, [(1370, 575), (1428, 575)], "parse")
    arrow(s, [(290, 605), (688, 605)], "swap between batches", at=(490, 605))
    arrow(s, [(650, 745), (1965, 745), (1965, 388)], "SQL", at=(1300, 745))
    legend(s, 40, 890, [("ui", "file / other mode"), ("accent", "core"), ("compute", "component"), "kafka", "store"], [(True, "async / callback")])
    footer(s, "level 3 of 4")
    return s.save("3-worker-components")


# ---------------------------------------------------------------------------------------------------------- 4a  one batch
def worker_batch():
    s = page(2150, 860, "C4 · 4a · One batch through a worker", "main.rs, store.rs. Happy path on top, failure paths below.")
    steps = [("1 Poll", ["`run_matcher", "≤ 4,000 / 50 ms"], "compute"), ("2 Group", ["by partition", "stream → batch → db"], "compute"),
             ("3 Share out", ["4 threads", "biggest batch first"], "compute"), ("4 Load", ["`store::load", "epoch + 1"], "compute"),
             ("5 Apply", ["`Part::apply", "skip offset < saved"], "accent"), ("6 Save", ["`store::save", "1 txn: data + offsets"], "store"),
             ("7 Commit", ["to Kafka, async", "lag figures only"], "compute")]
    for i, (t, ln, k) in enumerate(steps):
        x = 40 + i * 300
        box(s, x, 180, 270, t, ln, k)
        if i:
            arrow(s, [(x - 30, 235), (x - 2, 235)])
    box(s, 40, 420, 270, "Rebalance", ["drop memory, re-poll"], "ui")
    box(s, 1240, 420, 270, "Bad message", ["→ dead_event, go on"], "ui")
    box(s, 1540, 420, 270, "Epoch moved", ["reload, retry"], "ui")
    box(s, 1840, 420, 270, "DB error", ["wait 1 s, retry"], "ui")
    arrow(s, [(175, 290), (175, 418)], dashed=True)
    arrow(s, [(1375, 290), (1375, 418)], dashed=True)
    arrow(s, [(1675, 290), (1675, 418)], dashed=True)
    arrow(s, [(1780, 290), (1780, 370), (1975, 370), (1975, 418)], dashed=True)
    arrow(s, [(1675, 504), (1675, 560), (1175, 560), (1175, 292)], "back to 4", at=(1425, 560), dashed=True)

    s.text(40, 640, "Crash at any point", 22, INK, weight=650)
    for i, (t, ln) in enumerate([("Before COMMIT", "nothing written · Kafka resends"), ("After COMMIT", "saved offsets → skipped"),
                                 ("Stale owner", "epoch check refuses the save")]):
        box(s, 40 + i * 700, 660, 660, t, [ln], "ui")
    legend(s, 40, 790, [("ui", "failure path"), ("accent", "matching"), ("compute", "step"), ("store", "database write")])
    footer(s, "level 4 of 4")
    return s.save("4a-worker-batch")


# ---------------------------------------------------------------------------------------------------------- 4b  one hotel
def worker_matching():
    s = page(1930, 820, "C4 · 4b · One hotel listing", "state.rs, matching.rs, convert.rs. In memory, one thread, saved at the end. A word or key shared by over 2% of the city, or 50 hotels, is no hint.")
    box(s, 40, 180, 320, "Part::apply", ["`upsert", "`delete", "`rate", "`dump_end", "`decision", "`move_out"])
    for i, (t, ln, k) in enumerate([("Version check", ["`state.rs", "skip if not newer"], "compute"),
                                    ("Prepare", ["`matching::prep", "normalise · trigrams"], "compute"),
                                    ("Block", ["`CityIndex · 2 km grid", "words, keys ≤ 50 each"], "compute"),
                                    ("Score", ["`predict", "12 features · 300 trees"], "accent"),
                                    ("Decide", ["`Part::decide", "t_low · t_high · 0.05"], "accent")]):
        x = 430 + i * 300
        box(s, x, 180, 260, t, ln, k)
        arrow(s, [(x - 70 if i == 0 else x - 40, 235), (x - 2, 235)], "upsert" if i == 0 else None, at=(395, 208))
    line(s, [(1760, 290), (1760, 370), (1160, 370)])
    for i, (t, ln, k) in enumerate([("Link", ["p ≥ t_high, clear best"], "accent"), ("Review", ["unsure → a person"], "ui"), ("New hotel", ["nothing close"], "compute")]):
        x = 1030 + i * 300
        box(s, x, 420, 260, t, ln, k)
        arrow(s, [(x + 130, 370), (x + 130, 418)])
    for i, (t, ln, k) in enumerate([("Map rooms", ["`map_rooms"], "compute"), ("Enrich", ["`enrich"], "compute"), ("Save", ["`store::save"], "store")]):
        x = 1030 + i * 300
        box(s, x, 600, 260, t, ln, k)
        if i:
            arrow(s, [(x - 40, 642), (x - 2, 642)])
    arrow(s, [(1160, 504), (1160, 598)])
    arrow(s, [(1760, 504), (1760, 552), (1190, 552), (1190, 598)])
    box(s, 40, 460, 320, "Settle", ["`dump_end", "regroup city, best first"], "ui")
    arrow(s, [(200, 394), (200, 458)])
    legend(s, 40, 750, [("ui", "other path"), ("accent", "matching"), ("compute", "step"), ("store", "database write")])
    footer(s, "level 4 of 4")
    return s.save("4b-worker-matching")


# ---------------------------------------------------------------------------------------------------------- 5  dependencies
def dependencies():
    s = page(2440, 1340, "Dependencies between the services",
             "Arrow = depends on. leaf = nothing depends on it. after = waits for it at start (docker-compose.yml).")
    sql = "#8A8F8B"
    s.parts.append(f'<defs><marker id="ag" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">'
                   f'<path d="M0,0 L10,5 L0,10 z" fill="{sql}"/></marker></defs>')

    def to_db(pts):
        s.parts.append('<path d="M' + " L".join(f"{x},{y}" for x, y in pts) + f'" fill="none" stroke="{sql}" stroke-width="2" marker-end="url(#ag)"/>')

    box(s, 230, 160, 280, "Console", ["`after: ingestor"], tag="leaf")
    box(s, 60, 370, 280, "Tours", ["`after: tbo-init"])
    box(s, 400, 370, 280, "Ingestor", ["`after: kafka, tbo-init"])
    box(s, 740, 370, 280, "Sync workers", ["`after: ingestor"], "accent", tag="leaf")
    box(s, 1080, 370, 280, "Search", ["`after: redis, ingestor"], tag="leaf")
    box(s, 1420, 370, 280, "Photo enricher", ["`after: worker image"], tag="leaf")
    box(s, 1760, 370, 230, "Hotel suppliers", ["`used by 4"], "supplier")
    box(s, 60, 620, 240, "Tour suppliers", ["`used by 1"], "supplier")
    box(s, 820, 620, 220, "Kafka", ["`used by 6"], "kafka")
    box(s, 1240, 620, 200, "Redis", ["`used by 2"], "store")
    box(s, 2100, 370, 260, "Trainer", ["`after: tbo-init"])
    box(s, 760, 160, 260, "Models volume", ["`used by 2"], "store")
    box(s, 60, 818, 1640, "PostgreSQL · TBO", ["`used by 13 services and remote workers: the main coupling · the bundled tbo-db or your own URL (diagram 9)"], "store")
    box(s, 1650, 620, 230, "Node agent", ["`other computer"])
    box(s, 1930, 620, 300, "Remote workers", ["`other computer"], "accent", tag="leaf")

    # HTTP
    arrow(s, [(290, 244), (290, 310), (200, 310), (200, 368)], "HTTP", at=(245, 310))
    arrow(s, [(450, 244), (450, 310), (540, 310), (540, 368)], "HTTP", at=(495, 310))
    arrow(s, [(180, 454), (180, 618)], "HTTP", at=(180, 536))
    for x in (660, 1340, 1500):
        line(s, [(x, 370), (x, 330)])
    line(s, [(660, 330), (1875, 330)])
    arrow(s, [(1875, 330), (1875, 368)])
    s.parts.append(f'<rect x="{1100 - 30}" y="{330 - 13}" width="60" height="26" rx="6" fill="{WHITE}"/>')
    s.text(1100, 335, "HTTP", 15, INK, anchor="middle", mono=True)
    arrow(s, [(370, 160), (370, 142), (2300, 142), (2300, 368)], "HTTP", at=(1600, 142))
    arrow(s, [(880, 368), (880, 246)], "read", at=(880, 290))
    arrow(s, [(2160, 368), (2160, 203), (1022, 203)], "write", at=(1600, 203))
    # Kafka and Redis
    arrow(s, [(590, 454), (590, 560), (860, 560), (860, 618)], "produce", at=(725, 560), color=VIOLET)
    arrow(s, [(900, 454), (900, 618)], "consume", at=(900, 520), color=VIOLET)
    arrow(s, [(1110, 454), (1110, 560), (1000, 560), (1000, 618)], "consume", at=(1055, 590), color=VIOLET)
    arrow(s, [(1300, 454), (1300, 618)], "cache", at=(1300, 536))
    # SQL: every service
    to_db([(230, 202), (30, 202), (30, 860), (58, 860)])
    to_db([(320, 454), (320, 816)])
    to_db([(440, 454), (440, 816)])
    to_db([(770, 454), (770, 816)])
    to_db([(1170, 454), (1170, 816)])
    to_db([(1620, 454), (1620, 816)])
    to_db([(2360, 430), (2400, 430), (2400, 950), (1680, 950), (1680, 904)])
    # another computer
    arrow(s, [(1730, 618), (1730, 120), (480, 120), (480, 158)], "HTTP: poll :8880", at=(1760, 560))
    arrow(s, [(1850, 618), (1850, 500), (2130, 500), (2130, 456)], "image", at=(1990, 500))
    arrow(s, [(1880, 662), (1928, 662)])
    arrow(s, [(2160, 620), (2160, 560), (2240, 560), (2240, 456)], "models", at=(2240, 510))
    arrow(s, [(1980, 704), (1980, 770), (980, 770), (980, 706)], "consume :29092", at=(1400, 770), color=VIOLET)
    to_db([(2060, 704), (2060, 880), (1702, 880)])

    # the virtual schema, sightseeing and the database set-up, below the database they all use
    box(s, 60, 1010, 260, "DB setup", ["`tbo-init · after: tbo-db", "`loads an empty database"])
    box(s, 350, 1010, 330, "Mediator", ["`after: kafka, redis, tbo-init", "`asks A · B · C and P · Q · R"], "accent", tag="leaf")
    box(s, 710, 1010, 300, "Sightseeing ingestor", ["`after: kafka, tbo-init"])
    box(s, 1040, 1010, 270, "Tour workers", ["`after: its ingestor"], "accent", tag="leaf")
    box(s, 1340, 1010, 270, "Sightseeing trainer", ["`after: tbo-init"])
    box(s, 1640, 1010, 330, "Sightseeing console", ["`after: tbo-init"], tag="leaf")
    box(s, 2000, 1010, 280, "Sightseeing suppliers", ["`P · Q · R · used by 2"], "supplier")
    for x in (190, 420, 760, 1100, 1400, 1660):
        to_db([(x, 1008), (x, 906)])
    arrow(s, [(860, 1094), (860, 1150), (2110, 1150), (2110, 1096)], "HTTP", at=(1500, 1150))
    line(s, [(600, 1120), (600, 1175), (2190, 1175)])
    arrow(s, [(2190, 1175), (2190, 1096)])
    arrow(s, [(1700, 1094), (1700, 1125), (1480, 1125), (1480, 1096)], "HTTP", at=(1590, 1125))

    cx, y = 40, 1260
    for k, name in [("compute", "service"), ("accent", "core"), ("kafka", "Kafka"), ("store", "data store"), ("supplier", "outside (simulated)")]:
        fill, stroke = STYLES[k][:2]
        s.parts.append(f'<rect x="{cx}" y="{y}" width="22" height="22" rx="6" fill="{fill}" stroke="{stroke}"/>')
        s.text(cx + 32, y + 17, name, 16, MUTED)
        cx += 70 + 8.6 * len(name)
    for color, mk, name in [(INK, "a", "HTTP"), (VIOLET, "av", "Kafka"), (sql, "ag", "SQL")]:
        s.parts.append(f'<path d="M{cx},{y + 11} L{cx + 40},{y + 11}" stroke="{color}" stroke-width="2" marker-end="url(#{mk})"/>')
        s.text(cx + 52, y + 17, name, 16, MUTED)
        cx += 100 + 8.6 * len(name)
    footer(s, "dependencies")
    return s.save("5-dependencies")


# ---------------------------------------------------------------------------------------------------------- 6  model loop
def model_loop():
    s = page(1800, 860, "Learning from the review queue", "A retrain makes a candidate. Only a person makes it active.")
    W = 380
    for i, (t, ln, k) in enumerate([("Unsure match", ["matcher not sure", "`review_queue"], "compute"),
                                    ("Person decides", ["same / different", "`console · POST /reviews"], "ui"),
                                    ("Retrain", ["≥ 25 decisions", "`trainer · worker features"], "accent"),
                                    ("Candidate", ["`models/hotel_model_vN.json", "not active"], "store")]):
        x = 40 + i * 440
        box(s, x, 180, W, t, ln, k)
        if i:
            arrow(s, [(x - 60, 235), (x - 2, 235)])
    for x, t, ln, k in [(1360, "Compare", ["simulated · held-out", "real hotels · links changed"], "compute"),
                        (920, "Activate", ["a person, in Settings", "`model_activation"], "ui"),
                        (480, "Workers switch", ["between two batches", "old links: next full merge"], "accent")]:
        box(s, x, 440, W, t, ln, k)
    arrow(s, [(1550, 290), (1550, 438)])
    arrow(s, [(1360, 495), (1302, 495)])
    arrow(s, [(920, 495), (862, 495)])
    arrow(s, [(480, 495), (230, 495), (230, 292)], "new changes", at=(345, 495))
    box(s, 920, 640, W, "Roll back", ["undo the last activation"], "ui")
    arrow(s, [(920, 682), (670, 682), (670, 552)], dashed=True)
    legend(s, 40, 790, [("ui", "person"), ("accent", "core"), ("compute", "step"), ("store", "file")], [(True, "roll back")])
    footer(s, "model versions")
    return s.save("6-model-loop")


# ---------------------------------------------------------------------------------------------------------- 7  remote workers
def remote_workers():
    s = page(2000, 1030, "Workers on another computer", "Same network. Kafka stays on the main computer; the other computer only runs workers and only connects out.")
    group(s, 40, 160, 860, 680, "Main computer")
    group(s, 1100, 160, 860, 680, "Other computer · Docker")
    box(s, 80, 210, 340, "PostgreSQL", ["`:5434 on the network", "`computer table"], "store")
    box(s, 80, 450, 340, "Kafka", ["`:9092 inside Docker", "`:29092 on the network"], "kafka")
    box(s, 480, 210, 380, "Console", ["`:8880 agent port", "waiting · code · workers"])
    box(s, 480, 450, 380, "Trainer", ["`install scripts · images", "`active model file"])
    box(s, 1140, 210, 360, "Node agent", ["`calls every 3 s · Docker", "code shown to owner"])
    box(s, 1560, 210, 360, "Owner page", ["`localhost:8871", "cores · threads · memory"], "ui")
    box(s, 1140, 500, 360, "Workers", ["`Rust · same image", "group sync-workers"], "accent", tag="×N")
    person(s, 1560, 500, 360, "Its owner")

    arrow(s, [(1138, 250), (862, 250)], "poll :8880", at=(1000, 250))
    arrow(s, [(1160, 322), (1160, 470), (862, 470)], "install, image", at=(1010, 470))
    arrow(s, [(1138, 540), (862, 540)], "model", at=(1000, 540))
    arrow(s, [(1320, 322), (1320, 498)], "docker run", at=(1320, 410))
    arrow(s, [(1558, 265), (1502, 265)])
    arrow(s, [(1740, 500), (1740, 324)], "limits", at=(1740, 410))
    arrow(s, [(1250, 612), (1250, 700), (250, 700), (250, 562)], "consume :29092", at=(700, 700), color=VIOLET)
    arrow(s, [(1380, 612), (1380, 780), (60, 780), (60, 265), (78, 265)], "SQL :5434", at=(700, 780))
    s.text(40, 885, "1 install the agent from the trainer · 2 it calls in and waits · 3 type its 6-digit code: it gets a token · 4 it downloads the image · 5 it runs the workers asked",
           18, MUTED)
    s.text(40, 920, "Every arrow starts on the other computer: no open port there. The owner's limits win (asked 3, allowed 2 → 2 run). Pause gives the cities back.",
           18, MUTED)
    legend(s, 40, 955, [("ui", "owner"), ("accent", "workers"), ("compute", "service"), "kafka", "store"], [(False, "call / data")])
    footer(s, "remote workers")
    return s.save("7-remote-workers")


# ---------------------------------------------------------------------------------------------------------- 8  sightseeing and mediator
def sightseeing_mediator():
    s = page(2010, 1300, "C4 · 8 · Sightseeing and the mediator",
             "Beside the hotel side (diagram 2), on the same Kafka, PostgreSQL (bundled or yours, diagram 9) and Redis, with their own topics, schemas and Redis database.")
    person(s, 380, 110, 300, "TBO operations")
    person(s, 1580, 110, 320, "Seller of tours")
    group(s, 340, 260, 1590, 800, "TBO Supplier Sync · main computer")
    box(s, 380, 290, 300, "Sightseeing console", ["`Python · :8831"])
    box(s, 1180, 290, 300, "Redis", ["`db 1 · med:*"], "store")
    box(s, 1580, 290, 320, "Mediator", ["`Python · :8870", "`wrappers, planner"], "accent")
    box(s, 380, 500, 300, "Sightseeing ingestor", ["`Python · :8822"])
    box(s, 780, 500, 300, "Kafka", ["`tour.db · tour.batch", "`tour.stream · × 16"], "kafka")
    box(s, 1180, 500, 300, "Tour workers", ["`Rust · rdkafka"], "accent", tag="×2")
    box(s, 1580, 500, 320, "PostgreSQL", ["`schema sightseeing", "`schema mediator"], "store")
    box(s, 380, 780, 300, "Sightseeing trainer", ["`Python · :8862"])
    box(s, 1180, 780, 300, "Models volume", ["`tour_model_v<N>.json"], "store")
    box(s, 40, 290, 250, "Hotel suppliers", ["`A · B · C"], "supplier")
    box(s, 40, 500, 250, "Tour suppliers", ["`P · Q · R", "`:8211-8213"], "supplier")

    arrow(s, [(530, 194), (530, 288)], "browser", at=(530, 214))
    arrow(s, [(1740, 194), (1740, 288)], "offers, book", at=(1740, 214))
    arrow(s, [(290, 542), (378, 542)], "feeds", at=(320, 515))
    arrow(s, [(680, 542), (778, 542)], "produce", color=VIOLET)
    arrow(s, [(1080, 542), (1178, 542)], "consume", color=VIOLET)
    arrow(s, [(1480, 542), (1578, 542)], "SQL")
    arrow(s, [(530, 374), (530, 498)], "merge", at=(530, 440))
    arrow(s, [(380, 340), (360, 340), (360, 820), (378, 820)], "retrain", at=(360, 700))
    arrow(s, [(660, 374), (660, 475), (1560, 475), (1560, 525), (1578, 525)], "SQL", at=(1250, 475))
    arrow(s, [(1330, 584), (1330, 778)], "read", at=(1330, 690))
    arrow(s, [(680, 822), (1178, 822)], "write", at=(930, 822))
    arrow(s, [(530, 864), (530, 960), (1700, 960), (1700, 612)], "SQL", at=(1100, 960))
    arrow(s, [(1578, 332), (1482, 332)], "cache")
    arrow(s, [(1740, 400), (1740, 498)], "catalogue, bookings", at=(1740, 452))
    arrow(s, [(930, 500), (930, 430), (1640, 430), (1640, 402)], "rateplan, upsert, delete · group mediator-cache", at=(1250, 430), color=VIOLET)
    arrow(s, [(1902, 370), (1960, 370), (1960, 1090), (165, 1090), (165, 612)], "POST /quote, /book", at=(1300, 1090))
    arrow(s, [(1902, 320), (1985, 320), (1985, 1115), (20, 1115), (20, 332), (38, 332)], "POST /rates, /book", at=(700, 1115))
    s.text(40, 1175, "The mediator asks the suppliers of the products a question names, all at once (8 s, 2 s to connect), and fuses their answers in INR.",
           18, MUTED)
    s.text(40, 1205, "A rate plan change on Kafka drops only that product's cached prices for its dates. The traveller site does not use it yet.", 18, MUTED)
    legend(s, 40, 1245, ["ui", "accent", "compute", "kafka", "store", "supplier"])
    footer(s, "sightseeing and mediator")
    return s.save("8-sightseeing-mediator")


# ---------------------------------------------------------------------------------------------------------- 9  your own database
def own_database():
    s = page(2000, 1130, "C4 · 9 · Your own database",
             "Paste a PostgreSQL URL in the console, or put it in .env: every service moves to that database within seconds.")
    person(s, 40, 150, 300, "TBO operations")
    box(s, 40, 330, 300, "Console · Settings", ["`Save & connect", "`Use for the whole system"])
    box(s, 40, 800, 300, ".env", ["`TBO_DATABASE_URL", "`when the console has", "`not chosen one"], "ui")
    box(s, 460, 330, 360, "Database URL", ["`volume tbo-config", "`/config/database.url", "`/config/ready = set up"], "store")
    box(s, 460, 600, 360, "DB setup · tbo-init", ["`schema or catalogue missing:", "`databases/tbo/db/setup.sh", "`then writes /config/ready"])
    box(s, 950, 340, 460, "with-db.sh · in every service", ["`URL: the file, else .env,", "`else the bundled tbo-db", "`checks the file every 2 s",
                                                              "`changed: stop the service, wait", "`for /config/ready, start again"], "accent")
    box(s, 950, 600, 460, "13 services", ["`ingestor · workers · search · enricher", "`trainer · tours · mediator · console",
                                          "`sightseeing: ingestor, workers, trainer"])
    box(s, 1560, 330, 400, "Bundled PostgreSQL", ["`tbo-db · :5434 on this computer", "`postgresql://tbo:…@tbo-db:5432/tbo"], "store")
    box(s, 1560, 560, 400, "Your PostgreSQL", ["`empty, or with TBO's schema", "`host.docker.internal = this computer", "`or a server on the network"], "store")

    arrow(s, [(190, 234), (190, 328)], "browser", at=(190, 280))
    arrow(s, [(340, 372), (458, 372)], "writes", at=(400, 350))
    arrow(s, [(820, 400), (948, 400)], "read", at=(885, 380))
    arrow(s, [(600, 466), (600, 598)], "read", at=(600, 530))
    arrow(s, [(740, 598), (740, 468)], "ready", at=(740, 530))
    arrow(s, [(1180, 528), (1180, 598)], "starts again", at=(1180, 563))
    arrow(s, [(1410, 640), (1558, 640)])
    arrow(s, [(1490, 640), (1490, 400), (1558, 400)], "SQL", at=(1490, 520))
    arrow(s, [(720, 736), (720, 780), (1660, 780), (1660, 698)], "creates the schema, loads the catalogue", at=(1450, 780))
    arrow(s, [(340, 862), (1240, 862), (1240, 738)], "docker compose: DATABASE_URL", at=(800, 862))
    arrow(s, [(600, 862), (600, 738)])
    s.text(40, 990, "Which database: the console's choice (/config/database.url), else TBO_DATABASE_URL in .env, else the bundled tbo-db.", 18, MUTED)
    s.text(40, 1020, "An empty database gets TBO's schema and catalogue first, then Merge fills it. A database that already has them is not touched.", 18, MUTED)
    s.text(40, 1050, "Local, unencrypted connections; no ?options in the URL. Disconnect in the console stops only the console reading it.", 18, MUTED)
    legend(s, 40, 1080, ["ui", "accent", "compute", "store"])
    footer(s, "your own database")
    return s.save("9-own-database")


if __name__ == "__main__":
    for f in (context(), containers(), kafka_pipeline(), worker_components(), worker_batch(), worker_matching(), dependencies(), model_loop(),
              remote_workers(), sightseeing_mediator(), own_database()):
        print(f.name, "->", to_png(f) or "no Chrome: SVG only")
