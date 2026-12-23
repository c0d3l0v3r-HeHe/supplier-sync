# Batch API tests: scaling and correctness

How fast and how correctly TBO keeps up with changes pulled from a supplier's batch API: price and availability changes, hotel
changes and removed offers. Results: [Results.md](Results.md).

```
python3 tests/batch_api/run_all.py                quick run, then the full run fitted into 45 minutes, then Results.md
python3 tests/batch_api/run_all.py --budget 35    another budget (minutes, full run + restore)
python3 tests/batch_api/run_all.py --quick-only   only the quick run and its estimate
python3 tests/batch_api/Strong/strong.py --quick  one test on its own (each test folder has one script)
python3 tests/batch_api/summarize.py              figures and Results.md again from the result files
python3 tests/batch_api/common/check_offline.py DIR   the parts that need no system, and every figure from made-up numbers
```

Use the project's Python with psycopg (`.venv/bin/python3`): the tests read TBO's database through one open connection. Without
psycopg they fall back to one `psql` kept open in the container. **The tests reset TBO's database and Kafka** (like
`tests/failures.py`; the suppliers' databases and the models volume are kept) and refuse to start if a person has decided reviews
(`--force` to go on anyway). At the end the system is left as `tests/fresh.sh` leaves it, without rebuilding (`--keep` to look at
the test data instead).

## The test supplier

The mock suppliers make at most about 480 changes per second each, so these tests use their own **load suppliers**, served from
the ingestor container by [common/server.py](common/server.py) and registered only for the test:

- **LA**: 4,000 hotels in 16 test cities ("Batchcity 01" … "Batchcity 16"), 3 rooms and 6 offers each. It has a whole-database feed
  and a batch feed; every change comes from it.
- **LB**: a noisy copy of about 70% of LA's hotels (other ids, abbreviated or shortened names, other address and phone formats, a
  few metres off). Whole database only. LA's hotel changes are matched against it, so a hotel change costs what it costs in real
  life.

The test cities lie far from every real city and more than 40 km apart, so the ingestor makes one new city for each, with
consecutive ids: **one city per partition, all 16 partitions used evenly**. Both suppliers are merged before anything is measured,
so every change refers to a hotel TBO already has.

Changes are made in memory, from a seeded generator ([common/gen.py](common/gen.py)), before they are released. The host makes the
same changes from the same seed and checks a digest, so it knows every change's partition and the supplier's final state. Kinds:

| Change | What | Share in the normal mix |
|---|---|---|
| price | a new price (±15%) and availability (`ALLOT 0`–`9`; 0 = sold out) for one live offer | 80% |
| hotel | a new version of one hotel: phone, stars, name (" (new wing)" added or removed) or address changed, or one room taken away with its offers | 20% |

A segment of changes is either a **backlog** (all made at one moment) or made **at a set rate** (change *k* at t0 + *k*/rate). A new
feed normally starts from "now" (the dump brings the past); the tests point LA's feed at its first change, so a backlog really has
to be read.

## Measuring without changing the system

- **How far behind.** The ingestor publishes a feed's changes in order, and a worker saves a batch of messages together with the
  partition's next Kafka offset (`partition_state.offsets[2]`) in one transaction. Every 0.5 s one small query reads those offsets
  and the feed position. Offset minus the offset before the segment = changes saved in that partition; the next one in the
  partition's list is the oldest not saved. **Seconds behind** = now − when that change was made. **Changes behind** = made −
  saved. Checked offline in [common/delay.py](common/delay.py).
- **The 5 s floor.** When a batch feed has caught up it waits 5 s (`BATCH_EVERY`) before asking again, so up to about 5 s behind is
  normal. The figures show it as a dashed line.
- **Times.** The load supplier records when the ingestor first and last read each segment; `feed_position.updated_at` tells when the
  ingestor had the last one in Kafka; the latest `partition_state.updated_at` tells when the workers saved the last one.
- **CPU and memory.** Read from the containers' cgroup files and from `/proc` for the ingestor's own process (so the load supplier,
  which runs in the same container, is counted apart). Nothing is started per sample. **Cores busy** = the CPU used by workers,
  ingestor, PostgreSQL and Kafka together (100% = one hardware thread; the machine has 16). Each worker runs 4 threads.
- **What measuring costs.** The sampler's own CPU time is recorded and reported in Results.md.

## The tests

| # | Folder | What it does | What it tells |
|---|---|---|---|
| 0 | [Ceiling/](Ceiling/ceiling.py) | **Supplier check.** A client in the ingestor container reads 100,000 changes from a separate log, page by page, decoding each like the ingestor does. | It must serve at least 3× the highest tested rate and 3× the ingestor's ceiling, else the tests would measure the supplier. |
| 1 | [Ceiling/](Ceiling/ceiling.py) | **Ceilings.** Workers stopped; 100,000 changes waiting: how fast the ingestor moves them into Kafka (10%–90% done) and how much of one core its process used. Then 16 workers start on the full Kafka: how fast they save it. | Verdict: the ingestor is the bottleneck if its ceiling is below 90% of the workers'; then **CPU-bound** if its process used ≥ 85% of one core, else **waiting-bound** (HTTP, Kafka confirmations, PostgreSQL). Nothing is built from it here. |
| 2 | [Strong/](Strong/strong.py) | The same 100,000 waiting changes, cleared by 1, 2, 4, 8 and 16 workers. | Time to clear (from the ingestor's first read to the last save), speed-up, efficiency, and how much of it was the ingestor. |
| 3 | [Weak/](Weak/weak.py) | 300 changes per second for each worker (1 worker 300/s … 16 workers 4,800/s), 120 s each. | Whether the delay stays flat as workers and work grow together (first 15 s not counted). |
| 4 | [MaxRate/](MaxRate/maxrate.py) | 16 workers; 500, 1,000, 2,000, 4,000 … changes per second, 45 s each, until the delay keeps rising. | The highest rate kept up with. A rate is not kept up with when the lowest delay of each 5 s window (the delay saws with the 5 s poll) keeps rising, by more than 0.05 s per second, and ends above 2 s. Rates above 1.5× the ceilings or a third of what the load supplier serves are not tried. |
| 5 | [Mix/](Mix/mix.py) | 50,000 waiting changes, three times: all prices; 80% prices / 20% hotels; 50/50. | Changes per second for each, and what a hotel change costs against a price change (a straight-line fit through the three). |
| 6 | [Correct/](Correct/correct.py) | After every measurement, once caught up. | TBO equals the load suppliers' current data value by value: every offer's version, price (INR), board, availability and rooms left; offers of removed rooms gone; every hotel's version, name, address, phone, stars and rooms; nothing missing, extra or deleted; evaluate.py's damage checks pass; no LA change held back. |

## Figures

| Folder | Figure | Shows |
|---|---|---|
| Ceiling | K1_ceilings | load supplier, ingestor and 16 workers: changes per second, with the verdict |
| Ceiling | K2_ingestor_cpu | the ingestor's (and the load supplier's) CPU over time while the ingestor read the backlog alone |
| Strong | S1_time_vs_workers | time to clear vs workers (log), ideal dashed, cores busy at each point |
| Strong | S2_speedup_efficiency | speed-up with the ideal diagonal; efficiency with 1 = ideal |
| Strong | S3_time_split | stacked: the ingestor's part and the workers' tail after it |
| Weak | W1_delay_over_time | seconds behind over time, one line per worker count, the 5 s poll floor dashed |
| Weak | W2_delay_vs_workers | median and 95% delay vs workers, flat reference, cores busy along the bottom |
| MaxRate | M1_delay_vs_rate | delay per rate, kept up / fell behind marked, the limit as a line |
| MaxRate | M2_delay_over_time | the delay through the whole test, rate by rate |
| Mix | X1_changes_per_s | changes per second for each mix, with the worked-out cost of a hotel change |

Correctness is a table in Results.md.

## The time budget

`run_all.py` first runs every test small (`--quick`: 10,000-change backlog for the ceiling, 5,000 for strong and mix, 20 s weak
steps, 15 s max-rate steps up to 2,000/s). From what that took on this machine it estimates the full run; if the estimate is over
the budget the plan is cut, in this order, until it fits: weak 90 s and max-rate steps 35 s → weak 60 s and steps 25 s → 2 and 8
workers left out of strong and weak → strong backlog 50,000 and mix 25,000 → strong 25,000, mix 15,000, weak 45 s, ceiling 50,000 →
16 workers left out. The full run then does the ceiling first and the other tests shortest first; results are written after every
measurement and nothing waits past the deadline, so running out of time costs the longest test, not the others.

Results: `tests/results/batch_api/` (quick run in `quick/`, log in `tests/results/batch_api.log`), figures in each test's folder,
the summary in [Results.md](Results.md). Everything stays local; nothing here changes the system's code.

## Assumptions

- The load supplier stands in for real suppliers; its changes are prepared in advance and served from memory.
- Its 16 cities spread the work evenly over the 16 partitions; real traffic is less even (see the whole-database skew test).
- Every change is for a hotel TBO already has; hotel changes are matched again, new hotels are not part of these tests.
- The mock suppliers' change simulators are paused, so only test changes are counted.
- All numbers belong to one laptop (Docker without limits, nothing else heavy running).
