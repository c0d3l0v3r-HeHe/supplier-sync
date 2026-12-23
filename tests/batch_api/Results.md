# Batch API tests: results

Measured on 12th Gen Intel(R) Core(TM) i7-12650H, 16 threads, 30.5 GB RAM, Docker 29.1.3, 2026-12-23. One laptop: the numbers belong to it. Each worker runs 4 threads, so a few workers can already fill the 16 hardware threads: "cores busy" is the CPU used by workers, ingestor, PostgreSQL and Kafka together.

Plan: **full plan** (estimated 23.9 min). Full run 20.6 min, quick run 6.0 min, restore 0.6 min, total 27.9 min.

## 0–1  Supplier check and ceilings

| Part | Changes per second | Note |
|---|---|---|
| Load supplier (alone) | 228,547 | 4.8x the ingestor's ceiling (enough) |
| Ingestor (workers stopped) | 47,506 | its process 82% of one core (peak 90%) |
| 16 workers (Kafka full) | 11,763 | started saving 1.6 s after the scale command |

**Verdict:** The ingestor is not the bottleneck: the ingestor moves 47,506/s, 16 workers save 11,763/s.

![](Ceiling/K1_ceilings.png)

![](Ceiling/K2_ingestor_cpu.png)

## 2  Strong scaling: the same backlog, more workers

100,000 changes, 80% prices / 20% hotel changes.

| Workers | Time to clear | Changes/s | Speed-up | Efficiency | Ingestor part | Cores busy | Waited for the poll |
|---|---|---|---|---|---|---|---|
| 1 | 20.7 s | 4,828 | 1.00x | 1.00 | 2.5 s | 3.6 | 1.4 s |
| 2 | 12.4 s | 8,071 | 1.67x | 0.84 | 3.2 s | 6.8 | 1.8 s |
| 4 | 9.2 s | 10,874 | 2.25x | 0.56 | 5.8 s | 12.0 | 3.6 s |
| 8 | 9.0 s | 11,141 | 2.31x | 0.29 | 7.1 s | 13.8 | 3.4 s |
| 16 | 9.5 s | 10,508 | 2.18x | 0.14 | 8.8 s | 14.0 | 4.1 s |

![](Strong/S1_time_vs_workers.png)

![](Strong/S2_speedup_efficiency.png)

![](Strong/S3_time_split.png)

## 3  Weak scaling: the same work per worker

300 changes per second per worker for 120 s (first 15 s not counted).

| Workers | Changes/s | Cores busy | Behind: median | 95% | Worst | Changes behind (median) | Still growing? | Caught up after the end |
|---|---|---|---|---|---|---|---|---|
| 1 | 300 | 0.6 | 2.8 s | 5.0 s | 5.3 s | 824 | no | 3.5 s |
| 2 | 600 | 0.8 | 3.0 s | 5.1 s | 5.5 s | 1,660 | no | 4.3 s |
| 4 | 1,200 | 1.6 | 2.9 s | 5.0 s | 5.2 s | 3,482 | no | 2.7 s |
| 8 | 2,400 | 3.1 | 3.4 s | 5.0 s | 5.3 s | 7,482 | no | 4.6 s |
| 16 | 4,800 | 6.4 | 3.5 s | 5.2 s | 5.3 s | 14,337 | no | 2.5 s |

Up to about 5 s behind is the batch feed's poll interval, not a delay of the system.

![](Weak/W1_delay_over_time.png)

![](Weak/W2_delay_vs_workers.png)

## 4  The most it keeps up with

**16 workers keep up with 8,000 changes per second**; at 16,000/s the delay kept growing.

| Rate | Behind at the end of the step | 95% in the second half | Rising (s per s) | Result |
|---|---|---|---|---|
| 500 | 3.5 s | 4.8 s | -0.00 | kept up |
| 1,000 | 0.6 s | 4.9 s | 0.00 | kept up |
| 2,000 | 2.8 s | 5.0 s | 0.00 | kept up |
| 4,000 | 1.8 s | 5.1 s | -0.02 | kept up |
| 8,000 | 3.1 s | 5.4 s | 0.03 | kept up |
| 16,000 | 19.0 s | 18.5 s | 0.36 | fell behind |

![](MaxRate/M1_delay_vs_rate.png)

![](MaxRate/M2_delay_over_time.png)

## 5  The mix of changes

| Mix | Time to clear | Changes/s |
|---|---|---|
| all prices | 0.9 s | 52,687 |
| 80% prices / 20% hotels | 4.7 s | 10,693 |
| 50% / 50% | 10.8 s | 4,611 |

Worked out from the three: a price change costs about 0.016 ms of the whole system's time, a hotel change about 0.444 ms, **28.2x** as much. (If the ingestor is the bottleneck, this is the ingestor's cost, not the workers'.)

![](Mix/X1_changes_per_s.png)

## 6  Correct

**15 of 15 checks passed.** After every measurement, once caught up: TBO's offers and hotels against the load suppliers' current data, value by value, and evaluate.py's damage checks.

| After | Result | Offers in TBO | Missing | Extra | Wrong values | Damage |
|---|---|---|---|---|---|---|
| ceiling | PASS | 33,206 | 0 | 0 | 0 | none |
| strong 1 workers | PASS | 32,484 | 0 | 0 | 0 | none |
| strong 2 workers | PASS | 32,476 | 0 | 0 | 0 | none |
| strong 4 workers | PASS | 32,602 | 0 | 0 | 0 | none |
| strong 8 workers | PASS | 32,548 | 0 | 0 | 0 | none |
| strong 16 workers | PASS | 32,770 | 0 | 0 | 0 | none |
| weak 1 workers | PASS | 32,868 | 0 | 0 | 0 | none |
| weak 2 workers | PASS | 32,804 | 0 | 0 | 0 | none |
| weak 4 workers | PASS | 32,596 | 0 | 0 | 0 | none |
| weak 8 workers | PASS | 32,698 | 0 | 0 | 0 | none |
| weak 16 workers | PASS | 32,732 | 0 | 0 | 0 | none |
| max rate | PASS | 32,826 | 0 | 0 | 0 | none |
| mix prices | PASS | 33,206 | 0 | 0 | 0 | none |
| mix normal | PASS | 33,088 | 0 | 0 | 0 | none |
| mix half | PASS | 32,752 | 0 | 0 | 0 | none |

## What measuring cost

The sampler (one small query every 0.5 s through one open connection, CPU files every 0.5 s) used 2.5 s of CPU over the whole run.

