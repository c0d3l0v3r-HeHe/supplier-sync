# Sightseeing trainer

Trains and tests the tour matcher. The numbers it learns from come from the Rust worker (`tour-worker features`, `tour-worker
merge`), so the trainer and the live matcher can never disagree; Python only fits the trees and counts results.

| File | What |
|---|---|
| `matchlib.py` | the training set (simulated tours of P, Q and R, 70% of the cities), the test set (the other 30%), training, thresholds, scores |
| `build_model.py` | makes version 1, the model baked into the worker image: `python3 sightseeing/trainer/build_model.py` (needs numpy, scikit-learn and `cargo build --release` in `sightseeing/worker`) |

Thresholds: `t_high` is the lowest score whose links were right 99% of the time on held-out training cities (a wrong link sells
the traveller another tour); `t_low` still finds 99.5% of true pairs. Between the two a person decides.
