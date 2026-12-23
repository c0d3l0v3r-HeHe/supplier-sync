"""Splits the dataset's tour listings into one file per tour supplier, exactly as each supplier words them.
   python3 databases/tour_suppliers/build_data.py <dataset/synthetic>      (the answer key goes to tests/truth, not here)"""
import csv
import json
import shutil
import sys
from pathlib import Path

SRC, HERE = Path(sys.argv[1]), Path(__file__).resolve().parent
rows = list(csv.DictReader(open(SRC / "tour_listings.csv", newline="")))
for s in "XYZ":
    with open(HERE / "data" / f"{s}.jsonl", "w") as f:
        for r in rows:
            if r["supplier"] == s:
                f.write(json.dumps({k: (float(v) if v else None) if k in ("lat", "lon", "price") else v for k, v in r.items()}, ensure_ascii=False) + "\n")
shutil.copy(SRC / "tour_listings_truth.csv", HERE.parents[1] / "tests" / "truth" / "tour_listings_truth.csv")
