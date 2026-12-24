"""
The tour model on real attractions, through the console's Test on real data.      python3 tests/sightseeing/real.py

OpenStreetMap's attractions in TBO's 38 cities play TBO's catalogue and the Wikidata items they link to play a new supplier
(databases/real/osm_wikidata_attractions/). The answer key is OpenStreetMap's wikidata= tags, which the matcher never sees; the
models were trained on simulated tours only. Every model version is tested through the sightseeing console (which passes it to
the trainer); the result must be kept with the version and must not change when the test runs again.
"""
import json
import sys
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evaluate import setting  # noqa: E402

CONSOLE = f"http://127.0.0.1:{setting('SIGHTSEEING_CONSOLE_PORT', '8831')}"


def call(path, body=None):
    r = urllib.request.Request(CONSOLE + path, data=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json"},
                               method="GET" if body is None else "POST")
    with urllib.request.urlopen(r, timeout=900) as f:
        return json.load(f)


def main():
    d = call("/api/models")
    if not d["real_data"]:
        print("the trainer image has no real attractions")
        return 1
    failed, rows = [], []
    for v in d["versions"]:
        t = time.time()
        r = call(f"/api/models/{v['version']}/test-real", {})
        kept = next(x for x in call("/api/models")["versions"] if x["version"] == v["version"])["meta"].get("real")
        again = call(f"/api/models/{v['version']}/test-real", {})
        same = all(r[k] == again[k] for k in ("right", "wrong", "to_person", "missed", "pairs", "pair_f1"))
        if not kept or kept["right"] != r["right"] or not same:
            failed.append(f"v{v['version']}: kept {bool(kept)}, same again {same}")
        rows.append((v["version"], r, round(time.time() - t, 1)))
    r0 = rows[0][1]
    print(f"{r0['items']:,} Wikidata items against {r0['catalogue']:,} OpenStreetMap attractions in {r0['cities']} cities; "
          f"{r0['true_pairs']:,} true pairs\n")
    print(f"{'':4} {'linked right':>13} {'wrong':>6} {'precision':>10} {'to a person':>12} {'top 3':>6} {'missed':>7}   "
          f"{'pairs P / R / F1':>22} {'TBO places right':>17}  seconds")
    for v, r, s in rows:
        print(f"v{v:<3} {r['auto_right_pct']:>12}% {r['wrong']:>6} {r['auto_precision']:>10.4f} {r['to_person_pct']:>11}% "
              f"{r['to_person_true_in_top3']:>6} {r['missed_pct']:>6}%   {r['pair_precision']:.4f} / {r['pair_recall']:.4f} / {r['pair_f1']:.4f}"
              f" {r['tbo_places_right']:>9} of {r['tbo_places']}  {r['seconds']}")
    print("\n" + ("all passed: each result kept with its version, the same when run again" if not failed else "FAILED: " + "; ".join(failed)))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
