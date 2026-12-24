# Sightseeing tests

Tests of the sightseeing pipeline (`sightseeing/`) and its suppliers (`databases/sightseeing_suppliers/`). They read the same
`.env` as docker compose and never touch the hotel side. Measured results: [Results.md](Results.md).

| Test | What it checks |
|---|---|
| `check_suppliers.py` | For P, Q and R: the three feeds agree while the simulator changes things; quotes follow the contract (price, seasons, weekdays, closed dates, seats); booking takes seats, is idempotent by ref (also 20 at once) and declines too many travellers |
| `parity.py` | The Rust worker reads all 2,017 tours (places, inclusions, private, access, duration) exactly as `tours/matching.py` does |
| `evaluate.py [--compare]` | Accuracy against the answer key (pairwise, as `tests/evaluate.py`), 10 integrity checks; with `--compare`, P, Q and R are paused and TBO must equal each supplier, tour by tour and rate plan by rate plan |
| `crash.py` | Kills the ingestor and both workers in the middle of a merge of P, Q and R: the same products, waiting tours, versions and rate plans as without the crash |
| `retrain.py [--fresh]` | The model loop: the answer key plays a person and decides every unsure match through the ingestor; then Retrain (at least 25 decisions), the candidate's scores, Activate (both workers must switch between batches), Roll back, and the integrity checks |
| `console.py [--decide]` | Every page of the sightseeing console through its API, the numbers compared with the database: overview, tours and their filters, one tour with its rate plans, suppliers and feeds, unsure matches with place names, tables, read-only SQL (a write is refused), settings and model versions. `--decide`: one unsure match is decided through the console with the answer key |
| `real.py` | Test on real data for every model version, through the console: OpenStreetMap attractions as the catalogue, Wikidata as a new supplier, the `wikidata=` tags as the answer key. The result must be kept with the version and the same when run again |
| `fresh.sh [--merge] [--models]` | Not a test: empties the sightseeing side only (schema, topics, consumer group, the suppliers' databases) and starts it again |

`truth/listings_truth.csv` is the answer key: which real tour every listing is. The system never reads it; the trainer uses it as
the labels of the training cities.

```bash
sh tests/sightseeing/fresh.sh --merge && python3 tests/sightseeing/evaluate.py --compare
python3 tests/sightseeing/crash.py       # about 2 minutes; empties the sightseeing side first
python3 tests/sightseeing/retrain.py --fresh   # about 1 minute
python3 tests/sightseeing/console.py && python3 tests/sightseeing/real.py   # seconds
```
