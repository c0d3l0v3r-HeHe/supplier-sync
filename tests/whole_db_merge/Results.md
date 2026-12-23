# Whole-database merge: results

What the tests in this folder measured. How each test works is in [README.md](README.md). Every number below is read from `tests/results/whole_db_merge/*.json`, written by `summarize.py`.

All suppliers are simulated, and every time belongs to the machine it ran on:

- **Machine:** 12th Gen Intel(R) Core(TM) i7-12650H (16 threads), 30.5 GB RAM, Ubuntu 26.04.1 LTS, Linux 7.0.0-48-generic, Docker 29.1.3, power: mains, profile performance; code at 872271c with uncommitted changes.
- **Run:** 2026-12-23 16:41:13 to 2026-12-23 17:03:05 (21.9 min in all); matcher model version 1 active.
- **Plan made smaller to fit 45 minutes** (full plan estimated at 140.5 min): strong scaling: 2 runs per point instead of 3; dump size: without 100k hotels per supplier; strong scaling: without 16 workers; large city: without 10k hotels.
- **Note:** The 5,000-hotel one-city run was stopped by hand (estimated 36 min from the measured growth); restore done with tests/fresh.sh. The one-large-city (skew) test ran again on 2026-12-23 19:58–20:03 after the large-city fix in the worker, with 10k hotels included (its section below); the Baseline section's one-city numbers are from before that fix.

## Strong scaling: the same work, more workers

Figures: [S1](Strong/S1_time_vs_workers.png) · [S2](Strong/S2_speedup.png) · [S3](Strong/S3_efficiency.png) · [S4](Strong/S4_fast_threads.png)

| suppliers | workers | time (mean) | fastest–slowest | speed-up | efficiency | cores busy | runs |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3 suppliers | 1 | 4.3 s | 4.3–4.3 s | 1.00x | 100% | 3.0 | 2 |
| 3 suppliers | 2 | 3.0 s | 2.9–3.1 s | 1.43x | 72% | 4.5 | 2 |
| 3 suppliers | 4 | 2.0 s | 1.9–2.1 s | 2.16x | 54% | 8.7 | 2 |
| 3 suppliers | 8 | 2.1 s | 2.1–2.1 s | 2.02x | 25% | 8.4 | 2 |
| 6 suppliers | 1 | 18.6 s | 17.3–19.9 s | 1.00x | 100% | 2.5 | 2 |
| 6 suppliers | 2 | 10.4 s | 10.3–10.6 s | 1.79x | 89% | 4.6 | 2 |
| 6 suppliers | 4 | 6.3 s | 6.3–6.3 s | 2.95x | 74% | 10.6 | 2 |
| 6 suppliers | 8 | 6.7 s | 6.7–6.8 s | 2.77x | 35% | 10.7 | 2 |

- 3 suppliers: every run and worker count gave the same result (hotel F1 0.9951).
- 6 suppliers: every run and worker count gave the same result (hotel F1 0.9948).

## Weak scaling: more work and more workers together

Figures: [W1](Weak/W1_time_vs_workers.png) · [W2](Weak/W2_efficiency.png) · [W3](Weak/W3_throughput.png)

| workers = suppliers | supplier hotels | time | ingestor done publishing | efficiency | hotels / s | hotel F1 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,020 | 3.9 s | 0.4 s | 100% | 517 | 0.9989 |
| 2 | 4,007 | 5.7 s | 0.7 s | 69% | 705 | 0.9995 |
| 4 | 7,984 | 10.4 s | 3.0 s | 38% | 767 | 0.9994 |
| 8 | 15,971 | 33.2 s | 9.5 s | 12% | 481 | 0.9993 |

## Dump size: bigger whole-database dumps

Figures: [D1](Dump/D1_time_vs_size.png) · [D2](Dump/D2_throughput.png) · [D3](Dump/D3_stages.png)

| hotels per supplier | hotels + offers | time | reading | publishing done | hotels / s | hotel F1 |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 2,000 + 6,000 | 1.6 s | 0.4 s | 0.9 s | 1262 | 0.9884 |
| 10,000 | 20,000 + 60,000 | 2.0 min | 0.7 s | 3.9 s | 169 | 0.9862 |

Fitted: time grows as size^1.87 (1.00 = linear).

## One very large city: the skew

Figures: [C1](Skew/C1_work_per_worker.png) · [C2](Skew/C2_one_city_vs_16.png) · [C3](Skew/C3_time_vs_city_size.png) · [C4](Skew/C4_memory_vs_city_size.png)

After the large-city fix in the worker's blocking (worker/src/matching.rs; see the README). Before = the same test on the worker before the fix (kept in `skew.json`).

| hotels per supplier, one city | before the fix | after the fix | after: busiest worker CPU | after: peak memory | hotel F1 before → after | 16 cities, after |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 40 s | 4.0 s | 3 s | 80 MB | 0.9884 → 0.9884 | 0.8 s |
| 2,500 | 6.5 min | 11 s | 9 s | 131 MB | 0.9876 → 0.9876 | 1.6 s |
| 5,000 | not run (too slow) | 24 s | 19 s | 209 MB | — → 0.9858 | 3.0 s |
| 10,000 | not run (too slow) | 56 s | 48 s | 391 MB | — → 0.9862 | 7.8 s |

After the fix, fitted on 4 sizes: time grows as size^1.15, memory as size^0.68. **Estimates** (not measured): 100k hotels in one city ≈ 13 min and 1.7 GB; 1M ≈ 3.0 h and 8.1 GB.

Before the fix the time grew as size^2.48 (fitted on 2 sizes); 10,000 hotels in one city would have taken ≈ 3.4 h (estimate).

## Accuracy

| order | hotel F1 | precision | recall | left for a person | groups different from A,B,C | time |
|---|---:|---:|---:|---:|---:|---:|
| A,B,C | 0.9951 | 0.9984 | 0.9919 | 27 | 0 | 2.2 s |
| C,B,A | 0.9951 | 0.9984 | 0.9919 | 27 | 0 | 2.2 s |
| B,A,C | 0.9951 | 0.9984 | 0.9919 | 27 | 0 | 2.2 s |
| together | 0.9951 | 0.9984 | 0.9919 | 27 | 0 | 2.1 s |

- **Merge twice:** PASS: 0 hotels added; rows with changed data: 0 of 55,171.
- **100 changed hotels:** PASS: 100 listings changed (exactly the 100), 0 unrelated rows changed.
- **Simpler matchers (hotel F1):** trained matcher (the system) 0.9951, exact name in the city 0.6438, fuzzy name, best threshold 0.7812.
- **Errors by cause:** 3 errors in 3,211 hotels; spelling 2, other 1.

Details: [Accuracy/Results.md](Accuracy/Results.md).

## Baseline: one program instead of the pipeline

Figures: [B1](Baseline/B1_time.png) · [B2](Baseline/B2_f1.png)

| data set | way | time | cores busy (all parts) | peak memory | hotel F1 | same matching as the pipeline |
|---|---|---:|---:|---:|---:|:---:|
| 3 suppliers | script, 1 thread | 6.4 s | 0.98 | 174 MB | 0.9950 | yes |
| 3 suppliers | script, all 16 threads | 1.0 s | 9.23 | 263 MB | 0.9950 | yes |
| 3 suppliers | pipeline, 1 worker | 4.1 s | 3.66 | 113 MB | 0.9950 | — |
| 3 suppliers | pipeline, 4 workers | 1.9 s | 9.07 | 237 MB | 0.9950 | — |
| 6 suppliers | script, 1 thread | 21 s | 1.01 | 274 MB | 0.9949 | yes |
| 6 suppliers | script, all 16 threads | 3.1 s | 10.24 | 411 MB | 0.9949 | yes |
| 6 suppliers | pipeline, 1 worker | 19 s | 2.46 | 154 MB | 0.9949 | — |
| 6 suppliers | pipeline, 4 workers | 6.2 s | 10.76 | 277 MB | 0.9949 | — |
| one city, 1,000 | script, 1 thread | 38 s | 1.02 | 144 MB | 0.9884 | yes |
| one city, 1,000 | script, all 16 threads | 37 s | 1.02 | 155 MB | 0.9884 | yes |
| one city, 1,000 | pipeline, 4 workers (Skew test) | 40 s | 1.38 | 252 MB | 0.9884 | — |
| one city, 2,500 | script, 1 thread | 4.0 min | 1.02 | 527 MB | 0.9876 | yes |
| one city, 2,500 | script, all 16 threads | 4.0 min | 1.02 | 535 MB | 0.9876 | yes |
| one city, 2,500 | pipeline, 4 workers (Skew test) | 6.5 min | 1.36 | 559 MB | 0.9876 | — |

- **3 suppliers:** the pipeline with 4 workers took 1.9 s, the script on all threads 1.0 s: the pipeline is 85% slower.
- **6 suppliers:** the pipeline with 4 workers took 6.2 s, the script on all threads 3.1 s: the pipeline is 96% slower.
- **one city, 1,000:** the pipeline with 4 workers took 40 s, the script on all threads 37 s: the pipeline is 7% slower (its time is from the Skew test, an earlier session).
- **one city, 2,500:** the pipeline with 4 workers took 6.5 min, the script on all threads 4.0 min: the pipeline is 63% slower (its time is from the Skew test, an earlier session).

Each pipeline worker runs 4 threads, so "pipeline, 1 worker" already uses up to 4 cores. In one city only one partition has work, so the script's thread count makes no difference there.

Cores busy counts the script (or the workers, ingestor and Kafka) and PostgreSQL. Peak memory: the script's own process; for the pipeline the sum of the worker containers' peaks, which includes page cache.
