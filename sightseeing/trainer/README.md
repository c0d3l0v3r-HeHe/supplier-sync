# Sightseeing trainer

Tour matcher model versions: retrain from the unsure matches people decided, test, activate, roll back. A copy of `trainer/`,
changed for tours. `trainer.py` explains itself at the top. The numbers a model learns from come from the Rust worker
(`tour-worker features`, `tour-worker merge`), so the trainer and the live matcher can never disagree; Python only fits the
trees and counts results.

| File | What |
|---|---|
| `trainer.py` | the service (port 8862 on this computer): `GET /status`, `POST /train`, `POST /models/{v}/activate`, `POST /rollback`, `POST /models/{v}/test-real`, `GET /models/{v}/file` |
| `matchlib.py` | the training set (simulated tours of P, Q and R, 70% of the cities), the test set (the other 30%), training, thresholds, scores |
| `build_model.py` | makes version 1, the model baked into the worker image: `python3 sightseeing/trainer/build_model.py` (needs numpy, scikit-learn and `cargo build --release` in `sightseeing/worker`) |

**Thresholds.** `t_high` is the lowest score whose links were right 99% of the time on held-out training cities (a wrong link
sells the traveller another tour); `t_low` still finds 99.5% of true pairs. Between the two a person decides.

**Retrain** needs at least 25 decisions. It trains on the simulated training cities plus the decisions about tours of those
cities, except 20% kept aside. Decisions about tours of the test cities are never trained on, so the candidate's score on the
test cities stays clean; they are kept aside too. The candidate is compared with the model that was active: on the test
cities, on the decisions kept aside (as the person decided, still asks a person, or the other way round), and on what it would
change in TBO's tours now.

**Test on real data** scores a version on real attractions (`databases/real/osm_wikidata_attractions/`, copied into the
image): 1,511 Wikidata items, each a tour of its name and location only, against 4,435 OpenStreetMap attractions, decided as
the workers decide (link, a person, or nothing). The answer key is OpenStreetMap's `wikidata=` tags; the matcher never sees them.
The result is kept with the version.

**Versions** live in the volume `sightseeing-models` (`tour_model_v<N>.json` and `.meta.json`) and in `sightseeing.model_version`;
the active one is the last row of `sightseeing.model_activation`. Emptying the database does not lose them.
