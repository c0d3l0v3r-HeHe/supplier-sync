"""Load suppliers in a measurement: their dumps made in the ingestor container, registered for the test, merged and scored."""
import hashlib
import json

from . import data, score, system

SEED = 7


def pair(n, cities, seed=SEED):
    """Two suppliers, n hotels each, about 70% of them the same hotels."""
    return [dict(kind="pair", code=f"L{i + 1}", idx=i, n=n, cities=list(cities), overlap=0.7, seed=seed) for i in range(2)]


def blocks(n, per_city, seed=SEED):
    """n suppliers, each with its own block of 16 cities, each copying 70% of TBO's hotels there and adding 30% new ones."""
    return [dict(kind="block", code=f"W{i + 1}", block=i, per_city=per_city, copy=0.7, seed=seed, style=1 + i % 2) for i in range(n)]


def file_name(spec):
    return f"gen/{spec['code']}-{hashlib.sha1(json.dumps(spec, sort_keys=True).encode()).hexdigest()[:10]}.ndjson"


def suppliers(specs, made):
    """For fast_reset(after_ingestor=...): make (or reuse) each dump, register each supplier."""
    def go():
        for s in specs:
            n = system.generate_inside(s, file_name(s))
            if n:
                made.append(dict(code=s["code"], **n))
            system.register(s["code"], f"{system.TEST}/f/{file_name(s)}")
    return go


def catalogue(blocks_n, per_city, seed=SEED):
    """For fast_reset(before_ingestor=...): TBO's own hotels and cities for the weak-scaling blocks, before the ingestor reads the cities."""
    def go():
        base = int(system.psql("SELECT coalesce(max(city_id), -1) + 1 FROM city;").strip())
        rows, cities = [], []
        for b in range(blocks_n):
            for k in data.block_cities(b):
                lat, lon = data.city_centre(k)
                cities.append(f"({base + k - 1}, '{data.city_name(k)}', {lat}, {lon})")
            rows += data.catalogue_rows(b, per_city, seed)
        csv = "\n".join(",".join(_csv(v) for v in r) for r in rows)
        system.psql(f"INSERT INTO city (city_id, name, lat, lon) VALUES {', '.join(cities)};\n"
                    "COPY hotel (tbo_hotel_id, name, chain, address, locality, city, lat, lon, phone, stars) FROM STDIN WITH (FORMAT csv);\n"
                    f"{csv}\n\\.\n"
                    "UPDATE hotel SET own = jsonb_build_object('name', name, 'chain', chain, 'address', address, 'locality', locality, 'lat', lat, "
                    "'lon', lon, 'phone', phone, 'stars', stars) WHERE tbo_hotel_id LIKE 'TBO-L%';\n"
                    "INSERT INTO room_type (tbo_room_id, tbo_hotel_id, room_name, max_occupancy) SELECT tbo_hotel_id || '-R01', tbo_hotel_id, "
                    "'Deluxe Room, 1 King Bed', 2 FROM hotel WHERE tbo_hotel_id LIKE 'TBO-L%';\n", timeout=600)
    return go


def _csv(v):
    if v is None or v == "":
        return ""
    s = str(v)
    return '"' + s.replace('"', '""') + '"' if any(c in s for c in ',"\n') else s


def measure(specs, workers, catalogue_blocks=None):
    made = []
    before = catalogue(*catalogue_blocks) if catalogue_blocks else None
    reset = system.fast_reset(workers, before_ingestor=before, after_ingestor=suppliers(specs, made))
    use = system.Usage()
    m = system.merge([s["code"] for s in specs], tick=use.tick)
    m.update(use.done())
    key = {}
    for s in specs:
        key.update(data.key(s))
    cat = {hid: pid for b in range(catalogue_blocks[0]) for hid, pid, _ in data.catalogue_items(b, catalogue_blocks[1])} if catalogue_blocks else {}
    rows = score.links()
    return dict(m, reset=reset, generated=made, score=score.scores(rows, key, cat), fingerprint=score.fingerprint(rows))
