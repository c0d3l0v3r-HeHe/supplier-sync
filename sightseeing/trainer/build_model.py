"""
Makes version 1 of the tour matcher, the model baked into the sightseeing worker image, and its description.

    python3 sightseeing/trainer/build_model.py      (needs numpy, scikit-learn and a built sightseeing/worker; or run it in the
                                                     trainer image: see sightseeing/trainer/README.md)

It trains on the simulated tours of 70% of the cities (fixed seed), scores the other 30% (never trained on), and writes
sightseeing/worker/model/tour_model.json and tour_model.meta.json. The real-data score is added by "Test on real data".
"""
import json
import os
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def main():
    if "TRAIN_DATA" not in os.environ:                      # run from the repository: point the trainer at its files
        tmp = Path(tempfile.mkdtemp())
        (tmp / "suppliers").symlink_to(ROOT / "databases/sightseeing_suppliers/data")
        (tmp / "listings_truth.csv").symlink_to(ROOT / "tests/sightseeing/truth/listings_truth.csv")
        (tmp / "attractions.csv").symlink_to(ROOT / "databases/tbo/catalogue/attractions.csv")
        os.environ["TRAIN_DATA"] = str(tmp)
        os.environ.setdefault("WORKER_BIN", str(ROOT / "sightseeing/worker/target/release/tour-worker"))
    sys.path.insert(0, str(HERE))
    import matchlib as ml
    out = Path(os.environ.get("MODEL_OUT", ROOT / "sightseeing/worker/model"))
    t = time.time()
    with tempfile.TemporaryDirectory() as tmp:
        model, info = ml.train(tmp=tmp, progress=lambda s: print(f"  {s} ({time.time() - t:.1f} s)", flush=True))
    out.mkdir(parents=True, exist_ok=True)
    (out / "tour_model.json").write_text(json.dumps(model))
    sim = ml.sim_scores(out / "tour_model.json")
    meta = dict(version=1, origin="shipped", source="shipped with the sightseeing worker image",
                trained_on=f"simulated tours of P, Q and R in {info['train_cities']} cities (70%, seed {ml.SEED}); "
                           "some operators, times, prices, durations, locations and places taken out at random",
                features="tour-worker features (Rust): the live matcher's own reading, hard rules, blocking and features",
                forest="scikit-learn random forest, 200 trees, min_samples_leaf 2, random_state 42",
                thresholds=f"t_high: links right {int(ml.PRECISION * 100)}% of the time on held-out training cities; t_low: finds 99.5% of true pairs",
                review_decisions=0, parent=None, **info, sim=dict(sim, tested_at=time.strftime("%Y-%m-%d")))
    (out / "tour_model.meta.json").write_text(json.dumps(meta, indent=2))
    print(json.dumps(sim, indent=2))
    print(f"written to {out} in {time.time() - t:.1f} s")


if __name__ == "__main__":
    main()
