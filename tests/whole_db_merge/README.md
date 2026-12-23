# Whole-database merge tests: scaling and accuracy

These tests check how the system merges a supplier's **whole database** (the "Merge" button): how fast it is, how that changes with more workers and more data, what one very large city does, and whether the result is right. The results are in [Results.md](Results.md); the accuracy details are in [Accuracy/Results.md](Accuracy/Results.md).

All suppliers are simulated, and every time belongs to the machine it ran on. Each result file records that machine.

## Running them

The system must be running (`docker compose up -d`). The tests empty TBO's database many times, so anything decided in the review queue is lost. If some reviews have been decided, the run stops unless you pass `--force`.

```bash
python3 tests/whole_db_merge/run_all.py --quick      # small sizes, 1 run: checks everything, prints the estimate for the full run
python3 tests/whole_db_merge/run_all.py              # the full run, within --budget minutes (default 45)
python3 tests/whole_db_merge/run_all.py --plan-only  # what the full run would do, and how long it should take
python3 tests/whole_db_merge/summarize.py            # Results.md again, from the saved results
python3 tests/whole_db_merge/Strong/strong.py [--quick] [--plot-only]   # one suite on its own (also Weak, Dump, Skew, Accuracy/accuracy.py)
python3 tests/whole_db_merge/Accuracy/merge_twice.py                    # one accuracy test on its own
```

Python 3 with matplotlib and numpy is needed to draw the figures; everything else uses the standard library and `docker compose`.

**Where things go**
- Results: `tests/results/whole_db_merge/<suite>.json`, saved after every measurement, so a run that stops early keeps what it measured. Quick runs write `<suite>_quick.json`.
- Log: `tests/results/whole_db_merge.log`.
- Figures: each suite's own folder (quick runs: `tests/results/whole_db_merge/quick/`).

**Time budget.** `run_all.py` estimates every measurement from the quick run's timings. If the full plan needs more than `--budget` minutes, it is made smaller until it fits, least important first:
1. 2 strong-scaling runs instead of 3.
2. No 100k dump.
3. No 16 workers.
4. No 10k city.
5. 1 strong-scaling run.
6. No 8-worker weak point.

The suites then run cheapest first, and within a suite smallest first. A measurement that cannot finish before the deadline is skipped and recorded as skipped.

**At the end** the system is left as `tests/fresh.sh` leaves it: A, B, C and the tours merged, the default number of workers, the suppliers' simulators running again.

## How a measurement works

**Fast reset** ([common/system.py](common/system.py)). At the start of a session, TBO's database, Kafka and the stage storage are made new once, as `tests/failures.py` does. A copy of the fresh database is kept as the template `tbo_template`. Before every measurement:
1. The workers, the photo enricher and the ingestor are stopped.
2. Kafka's three topics are deleted.
3. TBO's database is made again from the template.
4. The ingestor is started, which makes the topics again.
5. The chosen number of workers is started. The test waits until together they hold all 48 topic partitions.

A reset takes about 15–25 s, instead of 1–2 min for `fresh.sh`. Some things are never touched:
- The `models` volume.
- The suppliers' own databases.
- The model in use. With an empty `model_activation` table the shipped model (version 1) is active, so every measurement uses it.

The suppliers' change simulators are paused for the whole session, and the photo enricher stays off, so neither competes for CPU.

**Timing.** The test presses Merge for every supplier at once, then reads `sync_job` and `sync_job_part` five times a second through one open `psql`. It records three times:
- reading ended: the job left `reading`
- publishing ended: the job's `published_at`
- done: all 16 partitions have applied every dump

All three are seconds from the first press.

**What the containers used.** CPU seconds and peak memory per container are read from the host's cgroup files (`cpu.stat`, `memory.peak`, `memory.current`). Each worker is matched to its partitions through `partition_state.worker`.

**How right it is.** Every measurement scores the merge against its answer key:
- pairwise precision, recall and F1, the same as `tests/evaluate.py`
- a fingerprint of which supplier hotels ended up together

So a faster run that gives a different answer would show.

## The test data

| Data | What it is | Answer key |
|---|---|---|
| **A, B, C** | The three simulated suppliers as they are (paused) | `tests/truth/` |
| **D, E, F** | Copies of A, B, C's starting data ([common/data.py](common/data.py) `make_copies`): 20–30% of hotels dropped, 30–50% of names re-noised (typos, abbreviations, "The", capitals), locations moved up to 300–500 m, 25–35% of phones and 15–25% of stars blanked, new ids, prices in USD / AED / SGD, rooms written another way (`DLX QN PV` ↔ `Deluxe Queen Pool View`), no photos | carried over from A, B, C (`tests/results/whole_db_merge/data/keys.json`) |
| **Load suppliers** | Hotels made up from a fixed seed ([common/data.py](common/data.py)) in test cities "Loadcity 01", "Loadcity 02", ... on a grid 1.5° apart in the southern Indian Ocean. The ingestor places a hotel by city name, or by location within 40 km of a known city, so they must be far from real ones and from each other. A hotel has a name (made-up words, a type such as "Residency"; 15% belong to a chain such as "Lemon Tree <area>"), an address, a location, a phone, stars, 2 rooms and 3 offers. Each supplier writes its copy in its own style: an OTA adds the city to the name, drops "The", leaves out phones; a bed bank abbreviates, makes typos, rounds locations. A bigger city is also bigger in area (about 5 hotels per km²) | generated with the data |

The test supplier server ([common/server.py](common/server.py)) runs inside the ingestor container on port 9100, only during the tests. It serves the D, E, F and load dumps, and the "100 changed hotels" dump. Each test supplier is registered in the `supplier` table with only a whole-database feed, and disappears with the next reset.

## The tests

### Strong scaling: the same work, more workers ([Strong/](Strong/))
- **Work:** all suppliers merged at once from an empty TBO database. "3 suppliers" is A, B, C (about 3,000 hotels and 19,000 offers). "6 suppliers" adds D, E, F (about 2,200 hotels and 14,000 offers more).
- **Workers:** 1, 2, 4, 8, 16, with 3 runs each. The runs go round, so a run that is cut short still has every point.
- **Measures:** time until every partition is done. The fingerprint must be the same at every worker count.
- **Figures:**
  - **S1** time vs workers (log-log), with the ideal line (twice the workers, half the time) and the spread of the runs
  - **S2** speed-up (time on 1 worker ÷ time on N) against the ideal diagonal
  - **S3** efficiency (speed-up ÷ workers)
  - **S4** speed-up with the machine's cores marked: the test laptop has 6 P-cores × 2 threads = 12 fast threads, and 4 slower E-cores. Past 12 busy workers a flatter curve is the laptop, not the design. The 12-thread line is drawn on S1–S3 too.

### Weak scaling: more work and more workers together ([Weak/](Weak/))
- **Work:** N workers and N load suppliers, with N = 1, 2, 4, 8. Each supplier has its own block of 16 test cities. Before the ingestor starts, the test puts TBO's own hotels for those cities into the database (125 per city). The supplier lists 70% of them, written in its own style, plus 30% hotels TBO does not have.
- **Why it is even:** every worker gets the same amount whatever N is: 16 cities, about 2,000 supplier hotels against 2,000 of TBO's. The 16 cities of each block take partitions 0–15, and the 16 partitions are shared out evenly.
- **Why TBO's hotels are added:** with one supplier and no catalogue there would be nothing to match against.
- **Measures:** time until done, and when the ingestor finished publishing. The ingestor is one process, so it does more work as N grows.
- **Figures:**
  - **W1** time vs N, with the flat ideal
  - **W2** weak-scaling efficiency (time with 1 ÷ time with N)
  - **W3** hotels merged per second, with the ideal (N × one worker)

### Dump size: bigger dumps ([Dump/](Dump/))
- **Work:** two load suppliers with 1,000, 10,000 and 100,000 hotels each, 3 offers per hotel, about 70% of hotels in both. They are spread over 10 test cities (100 to 10,000 hotels per city), with 4 workers. This is a throughput test: the cities are shared out among workers.
- **Uneven share:** the ingestor numbers new cities in turn, so the 10 cities land on partitions 0–9. With 4 workers, the split is uneven, as it is for any real set of cities.
- **Figures:**
  - **D1** time vs size (log-log), with a slope-1 line and the fitted slope (1.0 = linear)
  - **D2** hotels per second vs size (flat = linear)
  - **D3** share of the time spent reading the dumps, publishing to Kafka, and on the workers finishing after that

### One very large city: the skew ([Skew/](Skew/))
- **Work:** a city lives in one partition, so one worker does all of it. Two load suppliers put 1,000, 2,500, 5,000 and 10,000 hotels each (about 70% the same) into one test city, with 4 workers. Each size also runs spread over 16 cities.
- **Why 10,000:** a very large Indian city.
- **Before and after the large-city fix:** the first run found merge time growing with the square of the city (2,500 hotels: 6.5 minutes). The cause was in the worker's blocking ([worker/src/matching.rs](../../worker/src/matching.rs)): the test addresses end in the city's own name and number ("Loadcity 01"), the house-number rule read "01" as a house number, and keys had no cap, so every hotel became a candidate for every other. The fix: the city's own name is no house number or street, and a key or word shared by more than min(2% of the city, 50) records is no hint (identical to before for cities up to 2,500 records). The same could happen with real addresses (sector or block numbers shared across a city, a chain's central phone number). The skew test now measures the fixed worker and saves `skew_after_fix.json`; the measurements from before the fix stay in `skew.json` and are drawn next to the new ones.
- **Estimates:** the curve through the measured sizes is continued to 100,000 and 1,000,000 hotels as a dashed line, labelled "estimate". It is not a measurement; 1M is a deliberate worst case far beyond any real city.
- **Figures:**
  - **C1** CPU seconds per worker, one city vs 16 cities (largest size, after the fix)
  - **C2** time for the same hotels: one city before the fix, one city after it, and 16 cities, at every size
  - **C3** time vs city size before and after the fix, with the estimate to 1M and 5-minute and 1-hour lines
  - **C4** peak memory of the worker holding the city, before and after, with the estimate to 1M and this machine's RAM

### Baseline: one program instead of the pipeline ([Baseline/](Baseline/))
- **Question:** how much does the pipeline (ingestor → Kafka → workers) cost on a whole-database merge, against one program doing the same merge on its own?
- **The script:** `worker bulk-merge` ([worker/src/bulk.rs](../../worker/src/bulk.rs)), a mode of the worker binary built on the host (`cargo build --release` in `worker/`). It reads every supplier's dump (A, B, C from their `/db` endpoints; the test suppliers from the same files the test server serves), finds each hotel's city the way the ingestor does, and applies the rows partition by partition with the workers' own code: the same model, blocking, matching, settling, room mapping, enriching and saving. The 16 partitions are shared out over 1 thread or over all 16; each partition is saved in one transaction. No Kafka, no ingestor, no feed bookkeeping. Suppliers with a schema mapping are refused.
- **Fair start:** every measurement starts from the same fresh database. While the script runs, the ingestor, workers and enricher are stopped, so nothing else writes TBO.
- **The pipeline:** the same data merged normally with 1 and with 4 workers (each worker runs 4 threads), measured in the same session. For the one-city sets the pipeline's times are the Skew test's (4 workers), not measured again.
- **Data:** A, B, C; all 6 suppliers (A–F); two load suppliers with 1,000 and with 2,500 hotels each in one city.
- **Checks:** the script's matching must be identical to the pipeline's (same fingerprint of which listings ended up together, and which were left for a person), and it is scored against the same answer key.
- **Run:** `python3 tests/whole_db_merge/Baseline/baseline.py [--quick] [--budget 30]` (on its own; not part of `run_all.py`). The 2,500-hotel city on 1 thread runs last and is skipped if the time left is not enough.
- **Figures:**
  - **B1** time per data set: script on 1 and 16 threads, pipeline with 1 and 4 workers (log scale)
  - **B2** hotel F1 of each, and whether the matching is identical

### Accuracy ([Accuracy/](Accuracy/))

All with A, B, C and 4 workers. They run in an order that needs only four resets ([Accuracy/accuracy.py](Accuracy/accuracy.py)).

| Test | What it checks |
|---|---|
| [order.py](Accuracy/order.py) | A→B→C, C→B→A, B→A→C and all three at once, each from an empty database. Compares which hotels ended up together, which were left for a person, and the F1. Every order should give the same catalogue. |
| [merge_twice.py](Accuracy/merge_twice.py) | Merging the same dumps again changes nothing. Every row of hotel, supplier_listing, supplier_room, room_type, offer, amenity, photo and review_queue is compared before and after. Bookkeeping columns (received_at, matched_at, position, last_job, updated_at, created_at) are counted apart. |
| [hundred_changed.py](Accuracy/hundred_changed.py) | A's dump again with 100 hotels changed (version + 1, another phone, another star rating). Exactly those 100 listings must change, and any other changed row must belong to them. |
| [simple_matchers.py](Accuracy/simple_matchers.py) | Two simple rules on the same hotels: exact name in the same city, and the most similar name in the city above a threshold (difflib). The threshold is chosen with the answer key, the best that rule can do. Both are scored the same way as the system. Figure **A1**. |
| [error_causes.py](Accuracy/error_causes.py) | Every wrong link and missed match, sorted by the first cause that fits: no coordinates, same chain in one city, city in the name, spelling, other. Figure **A2**. |

Left out for now: accuracy on the real OpenStreetMap ↔ Wikidata hotels (reported separately), the 100k city, and a real 1M run.

## Files

| Path | What |
|---|---|
| `run_all.py` | Every suite within a time budget |
| `summarize.py` | Results.md and Accuracy/Results.md from the saved results |
| `common/system.py` | docker compose, resets, workers, timed merges, container usage |
| `common/data.py` | D, E, F and the load suppliers (also runs inside the ingestor container) |
| `common/server.py` | The test suppliers' server (inside the ingestor container) |
| `common/load.py` | A load-supplier measurement |
| `common/score.py` | Answer-key scores, fingerprints, row-by-row comparison |
| `common/results.py` | Result files and machine information |
| `common/runner.py` | Runs a suite's measurements; the shared command line |
| `common/plot.py`, `common/fit.py` | Figure style; the power-law fit for the estimates |
| `Strong/`, `Weak/`, `Dump/`, `Skew/`, `Accuracy/`, `Baseline/` | Each suite's script and figures |
| `../../worker/src/bulk.rs` | The baseline's script: `worker bulk-merge` |
