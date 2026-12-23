"""
Takes details out of TBO's mock catalogue, so that a merge has something to complete.     python3 databases/tbo/make_gaps.py

The dataset's TBO catalogue is complete, which no real catalogue is. This removes, at random but always the same (seed 41):
  phone      35% of hotels
  stars      20% of hotels
  photos     35% of hotels lose all, 30% keep only the first
  amenities  40% of hotels lose all, 30% keep half
Names, addresses, locations and room types stay. The complete files are in tests/truth/tbo_catalogue_full; the system never reads
them, tests/evaluate.py uses them to check whether the merge brought the right values back.
"""
import csv
import random
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
FULL, OUT = HERE.parents[1] / "tests" / "truth" / "tbo_catalogue_full", HERE / "catalogue"


def read(name):
    with open(FULL / name, newline="") as f:
        return list(csv.DictReader(f))


def write(name, rows):
    with open(OUT / name, "w", newline="") as f:
        w = csv.DictWriter(f, rows[0].keys(), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def main():
    rnd = random.Random(41)
    hotels = read("hotels.csv")
    group = {}
    for name in ("photos.csv", "amenities.csv"):
        group[name] = defaultdict(list)
        for r in read(name):
            group[name][r["tbo_hotel_id"]].append(r)
    photos, amenities = [], []
    for h in hotels:
        a, b, c, d = (rnd.random() for _ in range(4))
        if a < .35:
            h["phone"] = ""
        if b < .20:
            h["stars"] = ""
        p, m = group["photos.csv"][h["tbo_hotel_id"]], group["amenities.csv"][h["tbo_hotel_id"]]
        photos += [] if c < .35 else p[:1] if c < .65 else p
        amenities += [] if d < .40 else m[::2] if d < .70 else m
    for name, rows in (("hotels.csv", hotels), ("photos.csv", photos), ("amenities.csv", amenities)):
        write(name, rows)
        print(f"{name}: {len(rows)} rows of {len(read(name))}")
    print(f"without phone {sum(not h['phone'] for h in hotels)}, without stars {sum(not h['stars'] for h in hotels)}, of {len(hotels)}")


if __name__ == "__main__":
    main()
