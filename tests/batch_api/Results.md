# Batch API tests: results

Measured on 12th Gen Intel(R) Core(TM) i7-12650H, 16 threads, 30.5 GB RAM, Docker 29.1.3, 2026-12-24. One laptop: the numbers belong to it. Each worker runs 4 threads, so a few workers can already fill the 16 hardware threads: "cores busy" is the CPU used by workers, ingestor, PostgreSQL and Kafka together.

Plan: **full plan** (estimated 22.6 min). Full run 20.1 min, quick run 5.9 min, restore 0.7 min, total 27.5 min.

## 0–1  Supplier check and ceilings

| Part | Changes per second | Note |
|---|---|---|
| Load supplier (alone) | 221,886 | 4.7x the ingestor's ceiling (enough) |
| Ingestor (workers stopped) | 47,506 | its process 104% of one core (peak 110%) |
| 16 workers (Kafka full) | 57,981 | started saving 1.5 s after the scale command |

**Verdict:** The ingestor is the bottleneck (CPU-bound): the ingestor moves 47,506/s, below the workers' 57,981/s; it used 104% of one core (CPU-bound from 85%).

![](Ceiling/K1_ceilings.png)

![](Ceiling/K2_ingestor_cpu.png)

## 2  Strong scaling: the same backlog, more workers

100,000 changes, 80% prices / 20% hotel changes.

| Workers | Time to clear | Changes/s | Speed-up | Efficiency | Ingestor part | Cores busy | Waited for the poll |
|---|---|---|---|---|---|---|---|
| 1 | 5.8 s | 17,343 | 1.00x | 1.00 | 2.6 s | 3.5 | 0.2 s |
| 2 | 3.3 s | 30,572 | 1.76x | 0.88 | 3.1 s | 7.0 | 4.5 s |
| 4 | 3.4 s | 29,386 | 1.69x | 0.42 | 3.4 s | 8.0 | 2.2 s |
| 8 | 3.5 s | 28,810 | 1.66x | 0.21 | 3.4 s | 8.8 | 2.0 s |
| 16 | 3.6 s | 27,670 | 1.59x | 0.10 | 3.6 s | 8.4 | 3.2 s |

![](Strong/S1_time_vs_workers.png)

![](Strong/S2_speedup_efficiency.png)

![](Strong/S3_time_split.png)

## 3  Weak scaling: the same work per worker

300 changes per second per worker for 120 s (first 15 s not counted).

| Workers | Changes/s | Cores busy | Behind: median | 95% | Worst | Changes behind (median) | Still growing? | Caught up after the end |
|---|---|---|---|---|---|---|---|---|
| 1 | 300 | 0.4 | 2.6 s | 4.9 s | 5.1 s | 774 | no | 1.2 s |
| 2 | 600 | 0.5 | 2.7 s | 4.9 s | 5.1 s | 1,604 | no | 0.1 s |
| 4 | 1,200 | 0.7 | 2.7 s | 4.9 s | 5.1 s | 3,216 | no | 0.7 s |
| 8 | 2,400 | 1.1 | 2.7 s | 4.9 s | 5.2 s | 6,230 | no | 3.0 s |
| 16 | 4,800 | 1.8 | 2.7 s | 4.8 s | 5.1 s | 12,608 | no | 1.0 s |

Up to about 5 s behind is the batch feed's poll interval, not a delay of the system.

![](Weak/W1_delay_over_time.png)

![](Weak/W2_delay_vs_workers.png)

## 4  The most it keeps up with

**16 workers keep up with 16,000 changes per second**; at 32,000/s the delay kept growing.

| Rate | Behind at the end of the step | 95% in the second half | Rising (s per s) | Result |
|---|---|---|---|---|
| 500 | 3.5 s | 5.0 s | 0.01 | kept up |
| 1,000 | 1.6 s | 4.8 s | 0.01 | kept up |
| 2,000 | 0.7 s | 4.8 s | -0.00 | kept up |
| 4,000 | 3.8 s | 4.9 s | 0.01 | kept up |
| 8,000 | 4.5 s | 4.9 s | 0.00 | kept up |
| 16,000 | 1.8 s | 5.0 s | 0.02 | kept up |
| 32,000 | 8.5 s | 8.4 s | 0.17 | fell behind |

![](MaxRate/M1_delay_vs_rate.png)

![](MaxRate/M2_delay_over_time.png)

## 5  The mix of changes

| Mix | Time to clear | Changes/s |
|---|---|---|
| all prices | 0.8 s | 60,168 |
| 80% prices / 20% hotels | 1.8 s | 28,043 |
| 50% / 50% | 2.8 s | 17,883 |

Worked out from the three: a price change costs about 0.018 ms of the whole system's time, a hotel change about 0.102 ms, **5.8x** as much. (If the ingestor is the bottleneck, this is the ingestor's cost, not the workers'.)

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
| weak 1 workers | PASS | 32,634 | 0 | 0 | 0 | none |
| weak 2 workers | PASS | 32,558 | 0 | 0 | 0 | none |
| weak 4 workers | PASS | 32,514 | 0 | 0 | 0 | none |
| weak 8 workers | PASS | 32,678 | 0 | 0 | 0 | none |
| weak 16 workers | PASS | 32,788 | 0 | 0 | 0 | none |
| max rate | PASS | 32,608 | 0 | 0 | 0 | none |
| mix prices | PASS | 33,206 | 0 | 0 | 0 | none |
| mix normal | PASS | 33,088 | 0 | 0 | 0 | none |
| mix half | PASS | 32,752 | 0 | 0 | 0 | none |

## What measuring cost

The sampler (one small query every 0.5 s through one open connection, CPU files every 0.5 s) used 2.4 s of CPU over the whole run.

