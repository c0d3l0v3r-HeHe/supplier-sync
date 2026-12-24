"""
Downloads the real attractions used to test the tour matcher (standard library only; run once, the files are kept here).

    python3 databases/real/osm_wikidata_attractions/download.py

1. OpenStreetMap, through QLever's SPARQL endpoint for the whole OpenStreetMap planet (osm2rdf, University of Freiburg; the
   public Overpass servers were overloaded when this was made). In TBO's 38 sightseeing cities (databases/tbo/catalogue/
   attractions.csv; India, the UAE, Singapore, Thailand and the UK), within about 1.5 km of each of TBO's 318 places, everything
   named and tagged tourism=attraction|museum|viewpoint|gallery|zoo|theme_park|aquarium or historic=monument|castle|memorial|
   fort|palace|ruins|archaeological_site. Memorial plaques, Stolpersteine and benches are left out. One request and one file
   per country: osm_<CC>.json, in the shape Overpass gives ({"elements": [{type, id, lat, lon, tags}]}; lat and lon are the
   centre of a way or relation). Each element gets one added field, tbo_city: the city of TBO's nearest place.
2. Wikidata (SPARQL): the English name and the location of every item the OpenStreetMap attractions link to with wikidata=.
   wikidata.json.

The wikidata= tags are the answer key of the test; the matcher never sees them. Requests are few and slow on purpose (a pause
between them, a generic User-Agent, nothing personal sent).
"""
import csv
import json
import math
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
AGENT = "supplier-sync-research/1.0"
OSM_SPARQL = "https://qlever.dev/api/osm-planet"
WIKIDATA = "https://query.wikidata.org/sparql"
RADIUS_KM, PAUSE_S = 1.5, 5.0
TOURISM = ["attraction", "museum", "viewpoint", "gallery", "zoo", "theme_park", "aquarium"]
HISTORIC = ["monument", "castle", "memorial", "fort", "palace", "ruins", "archaeological_site"]
SKIP_MEMORIAL = {"plaque", "blue_plaque", "stolperstein", "bench", "stone", "grave"}
KEY = "https://www.openstreetmap.org/wiki/Key:"
TAGS = ["name", "name:en", "wikidata", "tourism", "historic", "memorial"]


def sparql(url, query, timeout=300):
    for attempt in range(5):
        try:
            req = urllib.request.Request(url, data=urllib.parse.urlencode({"query": query}).encode(),
                                         headers={"User-Agent": AGENT, "Accept": "application/sparql-results+json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.load(r)["results"]["bindings"]
        except Exception as e:                                    # busy: wait longer each time
            if isinstance(e, urllib.error.HTTPError) and e.code == 400:
                raise SystemExit(f"{url} refused the query: {e.read()[:500].decode(errors='replace')}")
            print(f"    {url}: {type(e).__name__} {e}; trying again", flush=True)
            time.sleep(15 * (attempt + 1))
    raise SystemExit(f"{url} did not answer")


def places():
    """country -> TBO's places there: (lat, lon, city)."""
    by = defaultdict(list)
    for a in csv.DictReader(open(ROOT / "databases/tbo/catalogue/attractions.csv")):
        by[a["country"]].append((float(a["lat"]), float(a["lon"]), a["city"]))
    return dict(sorted(by.items()))


def km(lat1, lon1, lat2, lon2):
    x = math.radians(lon2 - lon1) * math.cos(math.radians((lat1 + lat2) / 2))
    return 6371.0 * math.hypot(x, math.radians(lat2 - lat1))


def osm_query(ps):
    boxes = []
    for lat, lon, _ in ps:                                        # a box of about 1.5 km around each of TBO's places
        dlat, dlon = RADIUS_KM / 111.0, RADIUS_KM / (111.0 * math.cos(math.radians(lat)))
        boxes.append(f"(?lat > {lat - dlat:.5f} && ?lat < {lat + dlat:.5f} && ?lon > {lon - dlon:.5f} && ?lon < {lon + dlon:.5f})")
    opt = "".join(f"OPTIONAL {{ ?osm <{KEY}{t}> ?{t.replace(':', '_')} }} " for t in TAGS if t != "name")
    values = ", ".join(f'"{v}"' for v in sorted(set(TOURISM + HISTORIC)))
    return (f"PREFIX geo: <http://www.opengis.net/ont/geosparql#> PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
            f"SELECT ?osm ?name ?name_en ?wikidata ?tourism ?historic ?memorial ?lat ?lon WHERE {{ "
            f"VALUES ?k {{ <{KEY}tourism> <{KEY}historic> }} ?osm ?k ?v ; <{KEY}name> ?name ; geo:hasGeometry/geo:asWKT ?wkt . "
            f"FILTER(?v IN ({values})) {opt}"
            f"BIND(geof:centroid(?wkt) AS ?c) BIND(geof:latitude(?c) AS ?lat) BIND(geof:longitude(?c) AS ?lon) "
            f"FILTER({' || '.join(boxes)}) }}")


def element(b):
    """One SPARQL row -> an element in Overpass's shape, or None if its tags are not the ones asked for."""
    m = re.match(r"https://www\.openstreetmap\.org/(node|way|relation)/(\d+)$", b["osm"]["value"])
    tags = {t: b[t.replace(":", "_")]["value"] for t in TAGS if t.replace(":", "_") in b}
    if not m or not (tags.get("tourism") in TOURISM or tags.get("historic") in HISTORIC) or tags.get("memorial") in SKIP_MEMORIAL:
        return None
    return dict(type=m.group(1), id=int(m.group(2)), lat=round(float(b["lat"]["value"]), 7), lon=round(float(b["lon"]["value"]), 7), tags=tags)


def main():
    per_country = {}
    for cc, ps in places().items():
        f = HERE / f"osm_{cc}.json"
        if f.exists():                                            # already downloaded: run again to resume after a failure
            per_country[cc] = json.loads(f.read_text())["elements"]
            print(f"  {cc}: {len(per_country[cc])} attractions (kept)", flush=True)
            continue
        found = {}
        for b in sparql(OSM_SPARQL, osm_query(ps)):
            e = element(b)
            if e:
                e["tbo_city"] = min(ps, key=lambda p: km(e["lat"], e["lon"], p[0], p[1]))[2]   # added here: TBO's nearest place
                found[(e["type"], e["id"])] = e                   # an element tagged both tourism= and historic= comes twice
        keep = sorted(found.values(), key=lambda e: (e["type"], e["id"]))
        note = f"OpenStreetMap through {OSM_SPARQL}, {time.strftime('%Y-%m-%d')}. © OpenStreetMap contributors, ODbL 1.0"
        f.write_text(json.dumps(dict(source=note, elements=keep), ensure_ascii=False, indent=0))
        per_country[cc] = keep
        print(f"  {cc}: {len(keep)} attractions in {len({e['tbo_city'] for e in keep})} cities", flush=True)
        time.sleep(PAUSE_S)
    qids = sorted({e["tags"]["wikidata"].strip() for es in per_country.values() for e in es
                   if re.fullmatch(r"Q\d+", e["tags"].get("wikidata", "").strip())}, key=lambda x: int(x[1:]))
    print(f"{sum(len(v) for v in per_country.values())} OpenStreetMap attractions, {len(qids)} linked Wikidata items", flush=True)
    rows = []
    for i in range(0, len(qids), 150):
        part = " ".join(f"wd:{x}" for x in qids[i:i + 150])
        rows += sparql(WIKIDATA, f'SELECT ?item ?label ?coord WHERE {{ VALUES ?item {{ {part} }} '
                                 f'OPTIONAL {{ ?item rdfs:label ?label FILTER(lang(?label) = "en") }} OPTIONAL {{ ?item wdt:P625 ?coord }} }}', 120)
        time.sleep(2)
    (HERE / "wikidata.json").write_text(json.dumps(rows, ensure_ascii=False))
    print(f"wikidata: {len(rows)} rows for {len(qids)} items")


if __name__ == "__main__":
    sys.exit(main())
