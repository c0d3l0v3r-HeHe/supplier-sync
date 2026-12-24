# Sightseeing: tours from several suppliers, one list

The hotel pipeline's design, for tours. Three tour suppliers (P, Q and R, `databases/sightseeing_suppliers/`) send their tours
and rate plans as whole databases, batches and streams; Kafka carries them, keyed by city; Rust workers read, match and merge
them into products in TBO's database (schema `sightseeing`). It runs beside the hotel side, on the same Kafka and PostgreSQL,
with its own topics, consumer group, schema and ports. One `docker compose up -d --build` starts both.

What a seller of tours needs (quotes, booking, TBO's tables) is in [CONTRACT.md](CONTRACT.md).

| Folder | What |
|---|---|
| `ingestor/` | Supplier feeds -> Kafka topics `tour.db`, `tour.batch`, `tour.stream` (16 partitions, key = city). Runs the merges. Creates the schema at start. Port 8822 |
| `worker/` | Rust. Reads each tour (places, inclusions, private, access, duration, times, price, operator), applies the hard rules, scores pairs with a random forest, links, sends unsure ones to a person, saves tours, products and rate plans with the Kafka offsets in one transaction |
| `db/` | `schema.sql`: the schema `sightseeing` |
| `console/` | The pages a person needs: Overview, Tours, Suppliers, Unsure matches (Same tour / Different tours, Retrain), Tables, SQL console, Settings (model versions, Activate, Roll back). Port 8831 |
| `trainer/` | Tour model versions: Retrain from the unsure matches people decided (at least 25), a candidate with its scores, Activate, Roll back; `build_model.py` makes version 1. Port 8862 |

## How it works

**Reading a tour.** The worker reads each tour as `tours/matching.py` does, with the same regular expressions: which of TBO's
places the title names (loosely: typos, abbreviations, OpenStreetMap or Wikidata names), what is included, private or shared,
standard or premium access, and the duration. `tests/sightseeing/parity.py` checks that it reads all 2,017 tours exactly like
`tours/matching.py`.

**Hard rules.** Two tours can only be the same product if their inclusions (ticket, guide, audio guide, lunch, dinner, transfer,
skip-the-line), private or shared, and standard or premium access agree. A pair that breaks one is never scored: no model can
link a tour with lunch to one without.

**The model** scores the other pairs with 10 features: the places in common, two title similarities, the place names in the
titles, the difference in duration, in start time and in price, the operator's name, and the distance. A score of `t_high` or
more links the tour to the other tour's product; between `t_low` and `t_high` a person decides; below, the tour starts a product
of its own. A product holds at most one tour of each supplier. After a whole database, every city is decided again as one piece,
so the result does not depend on which supplier came first.

**Exactly once**, as for hotels: tours, products, rate plans and the Kafka offsets are saved in one PostgreSQL transaction,
guarded by the partition's epoch. `tests/sightseeing/crash.py` kills the ingestor and the workers in the middle of a merge and
gets exactly the same result.

**Model versions**, as for hotels: version 1 is baked into the worker image. Retrain makes a candidate from the simulated
training cities and the decisions people made under Unsure matches; nothing changes until a person activates it. The workers
check the active version between batches and switch there (about 2 s); Roll back returns to the previous one.

**Real data.** Test on real data (Settings in the console) scores a model version on real attractions: OpenStreetMap's
attractions in TBO's 38 cities as the catalogue, the Wikidata items they link to as a new supplier, OpenStreetMap's `wikidata=`
tags as the answer key (`databases/real/osm_wikidata_attractions/`). The models are trained on simulated tours only.

**Rate plans** are kept as the suppliers send them, one row per plan and date range (`sightseeing.rate_plan`), never per date.

## Run and test

```bash
docker compose up -d --build
curl -X POST localhost:8822/merge/P; curl -X POST localhost:8822/merge/Q; curl -X POST localhost:8822/merge/R   # or Merge in the console
python3 tests/sightseeing/evaluate.py --compare     # accuracy, 10 integrity checks, TBO equal to each supplier
```

The console is at http://localhost:8831.

The tests are described in [tests/sightseeing/README.md](../tests/sightseeing/README.md), the results in
[tests/sightseeing/Results.md](../tests/sightseeing/Results.md).
