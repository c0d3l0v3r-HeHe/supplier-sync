# Stream tests: scaling and accuracy

How TBO keeps up with suppliers that push their changes over a live stream (Server-Sent Events): how fast, how late each change
arrives, what makes it slower, and whether TBO ends up exactly equal to the supplier. The results are in [Results.md](Results.md).

```sh
python3 tests/stream/run_all.py --quick      # short steps of every test: checks they work, times them, prints the full run's estimate
python3 tests/stream/run_all.py              # the full run, made to fit 45 minutes (--budget), smallest tests first
python3 tests/stream/Rate/rate.py --quick    # one test alone (every test folder has its own script)
python3 tests/stream/summarize.py            # Results.md again from the saved results
```

The run empties TBO's database and Kafka once at the start (like `tests/failures.py`; the models volume and the suppliers' own
databases are kept, and the change simulators of A, B and C are paused), and at the end leaves the system with A, B, C and the tours
merged again and the default number of workers. Every number belongs to the machine it ran on; each figure says which.

## How it works

**The test supplier.** The mock suppliers make at most about 480 changes per second each (their own SQLite database), so the tests use
their own: a small server ([common/server.py](common/server.py)) that runs inside the ingestor's container only during the tests and is
registered in TBO like any supplier. Every change is made beforehand on the host (seeded, [common/gen.py](common/gen.py)) and the
server hands each one out at its planned time, through `/stream` (Server-Sent Events, id = the change's number, `Last-Event-ID` to
resume, `: ping` keep-alives) and `/batch`, from one numbered log, in the same format as the mock suppliers. Test 0 checks it is fast
enough.

**The test world.** 16 test cities ("Streamcity 01" ... "16"), far from every real city and from each other, so each lands on its own
partition (16 partitions, so the work spreads evenly), with 200 hotels each. Two suppliers list every hotel: Q (only a dump, no live
feed) and S0 (the live supplier). Both are merged before measuring, so every change is for a hotel TBO already has, and a hotel change
is matched again against the other supplier's hotel in its city. Test 8's big world and the suppliers of test 2 (one set of 16
cities for each number of suppliers) get cities of their own, further south. Every set keeps its cities at least 70 km apart: when a
hotel's city is not yet known, the ingestor first puts it in any known city within 40 km, so cities closer than that can take each
other's hotels while they are being created.

**A change.** 80% of changes are prices or availability (10% of those: sold out), 20% change a hotel (new phone and star rating, so it
is matched again; 0.5% of those remove the hotel and its offers). Tests 5 and 8 change this mix.

**Delay of every change, without changing the system.** Every 100 ms the test asks TBO's database one small question over one open
connection: how far each partition is saved (`partition_state`, written by the workers in the same transaction as the data) and how far
the ingestor has sent each feed to Kafka (`feed_position`). Only one test supplier is live per partition at a time, so the saved offset
of a partition says exactly which of its changes are in TBO; the first check that shows a change saved gives its saved time (to within
0.1 s). Delay = saved − made (the time the server released it). The same gives the time each change reached Kafka, so a delay splits
into "supplier to Kafka" (the ingestor) and "Kafka to TBO" (the workers). CPU and memory of the containers are read every 2 s from their
cgroup files, and the ingestor's `/status` every 2 s. Test 0 shows what all this checking costs.

**Keeps up.** A run keeps up if the changes made in its last third are not slower (95%) than those of its first third by more than half
again plus 0.5 s, and the oldest unsaved change at the end of the sending is at most 3 s old. A run that falls behind is measured for up
to half its length (at least 20 s) after the sending ends; the rest of the backlog is then drained with 16 workers so the next
measurement starts clean.

## The tests

The 18 parameters: load — (1) changes per second per supplier, (2) suppliers streaming at once, (3) mix of changes, (4) spread over
cities, (5) bursts, (6) catalogue size, (7) connection drops, (8) batch and stream together; system — (9) workers, (10) the 16
partitions, (11) the ingestor's group size (at most 1,000) and queue (5,000), (12) the one ingestor process; measured — (13) delay per
change (median, 95%, worst), (14) changes behind, (15) changes saved per second, (16) the ingestor's actual group size, (17) CPU and
memory, (18) correct.

| # | Folder | What it does | Parameters | Figures |
|---|---|---|---|---|
| 0 | [Overhead](Overhead/) | The test supplier alone hands out 100,000 changes to one reader (must be ≥ 3× the highest tested rate). Then the same run (S0, 500 price changes/s, 20 s) checked every 1 s and every 100 ms: the numbers must agree; the checking's own CPU; and TBO's own saved time of every offer changed once (`offer.updated_at`) against the sampled one | 13–15, 17 | O1 share of changes saved within a delay, O2 checking cost |
| 1 | [Rate](Rate/) | S0 at 50, 100, 200, 500, 1,000, 2,000, 4,000, 8,000, 16,000 changes/s, 30 s each, 16 workers, until TBO stops keeping up | 1, 11, 13–17 | R1 delay vs rate with the limit marked, R2 group size vs rate, R3 saved vs sent and ingestor CPU |
| 2 | [Suppliers](Suppliers/) | 1, 2, 4, 8 suppliers at 300 changes/s each at once (each level its own 16 cities, shared out 16/n each) | 2, 12 | SU1 delay vs suppliers, SU2 ingestor CPU |
| 3 | [Strong](Strong/) | One rate (80% of test 1's limit, else 2,000/s) with 1, 2, 4, 8, 16 and 20 workers | 9, 10 | ST1 saved per second vs workers, ST2 delay vs workers |
| 4 | [Weak](Weak/) | 300 changes/s per worker, 1 to 16 workers | 9 | W1 oldest unsaved change over time, W2 delay vs workers |
| 5 | [Mix](Mix/) | The same rate (half of test 1's limit, else 1,000/s): all prices, 80/20, 50/50 | 3 | M1 delay by mix, M2 worker CPU per 1,000 changes |
| 6 | [Skew](Skew/) | The same rate in 16 cities, then all in one city (one partition, one worker) | 4 | SK1 delay, SK2 each worker's CPU |
| 7 | [Burst](Burst/) | 500/s for 20 s, 20,000 at one instant, 500/s for 40 s | 5, 11 | B1 backlog and changes between supplier and Kafka over time, B2 age of the oldest unsaved change |
| 8 | [Catalogue](Catalogue/) | Only hotel changes, 200/s: 200 hotels per city (Q, S0) and 1,000 per city (QB, SB, 16 more test cities) | 6 | C1 delay, C2 worker CPU per hotel change |
| 9 | [Reconnect](Reconnect/) | S0 at 1,000/s for 60 s; the server cuts the stream three times, each in the middle of an event, and the ingestor's container is restarted once | 7 | RC1 age of the oldest unsaved change with the breaks marked; table of reconnects |
| 10 | [BatchAndStream](BatchAndStream/) | Supplier SC sends the same changes through batch and stream (like C), 500 price changes/s | 8 | BS1 delay per feed |
| 11 | [Correct](Correct/) | After every measurement above, once caught up: TBO equals the supplier value by value | 18 | correct_table.md and C_correct_table.png |

Every test also records the delay split (ingestor, workers), the most changes behind, changes saved per second, the ingestor's group
size and CPU and memory of the ingestor, the workers, PostgreSQL, Kafka and search.

**Correct** ([common/check.py](common/check.py)): every listing of the live test suppliers with the supplier's version, removal, phone and
star rating; every offer of a hotel that is still there with its version, price (INR, total stay), availability and rooms left; none for
removed hotels; nothing missing, nothing extra; and evaluate.py's consistency checks (one supplier twice in one hotel, deleted hotels
still linked, offers whose room is unknown, ...) find nothing. Changes the ingestor sent to Kafka twice after a break are counted; the
workers ignore them because the version is not newer.

## Assumptions

- The test supplier stands in for real suppliers, with prepared changes; the test cities are spread one per partition (except in test 6),
  which real traffic is not.
- Every change is for a hotel TBO already has (merged first); new hotels arriving over the stream are not tested here.
- The other suppliers are paused, so only test changes are counted; the search service keeps running (it reads the same topics) and its
  CPU is recorded.
- Delays are accurate to about 0.1 s (the checking interval); test 0 compares them with TBO's own saved times.
- Limits observed, not changed: the ingestor's group of at most 1,000 changes, its queue of 5,000, the 16 partitions, the one ingestor
  process. Nothing in the system is changed for the tests; if the ingestor turns out to be the bottleneck, the results say so.
- Timing: a quick run first; the full run is made to fit 30–45 minutes (shorter steps, the big catalogue smaller, then fewer points; the
  plan used is in `tests/results/stream/run.json` and at the top of Results.md). Smallest tests first; the rate test before strong
  scaling (it sets its rate); the reconnect test last, because it restarts the ingestor. Results are saved after every measurement.

## Files

| File | What it is |
|---|---|
| [run_all.py](run_all.py) | every test, the quick run, the time estimate and the budget |
| [summarize.py](summarize.py) | Results.md from the result files |
| [common/gen.py](common/gen.py) | the test worlds, suppliers and changes; what TBO must hold afterwards |
| [common/server.py](common/server.py) | the test supplier (inside the ingestor's container) |
| [common/session.py](common/session.py) | which test suppliers exist and which are live |
| [common/point.py](common/point.py) | one measurement: release, watch, catch up, compute, check |
| [common/sampler.py](common/sampler.py) | the 100 ms checks and the 2 s CPU and memory readings |
| [common/delay.py](common/delay.py) | from the checks to every change's delay, the backlog, keeps-up |
| [common/check.py](common/check.py) | Correct |
| [common/system.py](common/system.py) | docker compose, the database connection, reset and restore, the server's controls |
| [common/runner.py](common/runner.py), [common/results.py](common/results.py), [common/plot.py](common/plot.py), [common/suite.py](common/suite.py) | running a test within a deadline, result files, the figures' look, shared pieces |

Results: `tests/results/stream/<test>.json` (saved after every measurement), the log `tests/results/stream.log`, the quick run's timings
`tests/results/stream/calibration.json`, the figures in each test's folder (the quick run's in `tests/results/stream/quick/`).
