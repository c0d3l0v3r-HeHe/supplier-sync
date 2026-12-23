# Two computers: results

This computer: 12th Gen Intel(R) Core(TM) i7-12650H, 16 threads, 30.5 GB. Other computer: a second laptop of the same model, Windows with Docker Desktop (WSL2: 15.5 GB, 16 cores), owner limit 4 workers. Link: home Wi-Fi. Each worker runs 4 threads. Runs: 2026-12-23 22:06:36.

## Whole-database merge, 6 suppliers (A–F)

| Workers | Merge time (s) | Share of listings there | Cores busy here | Ingestor CPU | Hotel F1 | Fingerprint |
|---|---|---|---|---|---|---|
| 4 here | 5.7 (5.8, 5.6) | 0% | 10.2 | 34% | 0.9944 | 669f309d6363 |
| 8 here | 6.2 (6.2, 6.2) | 0% | 10.3 | 32% | 0.9944 | 669f309d6363 |
| 4 here + 4 there | 6.4 (7.2, 5.5) | 49% | 4.6 | 29% | 0.9944 | 669f309d6363 |
| 8 here + 4 there | 8.3 (6.9, 9.7) | 37% | 4.5 | 24% | 0.9944 | 669f309d6363 |
| 4 there | 12.9 (12.9) | 100% | 0.7 | 14% | 0.9944 | 669f309d6363 |

Identical matching in every configuration: **yes**.

## Batch backlog, 100,000 changes

| Workers | Time to clear (s) | Changes/s | Ingestor part (s) | Share of changes there | Cores busy here | Ingestor CPU (mean / peak) | Per-partition rate here / there |
|---|---|---|---|---|---|---|---|
| 4 here | 3.9 (4.0, 3.7) | 26,022 | 3.8 | 0% | 8.7 | 87% / 102% | 1,630 / – |
| 8 here | 4.0 (4.3, 3.8) | 24,992 | 4.0 | 0% | 8.4 | 83% / 102% | 1,566 / – |
| 4 here + 4 there | 5.8 (6.3, 5.4) | 17,294 | 3.1 | 50% | 3.5 | 55% / 110% | 1,967 / 1,171 |
| 8 here + 4 there | 4.4 (4.5, 4.3) | 22,785 | 3.3 | 31% | 6.1 | 82% / 108% | 1,849 / 1,598 |
| 4 there | 15.2 (15.2) | 6,568 | 2.4 | 100% | 0.8 | 18% / 110% | – / 424 |

Correct after every measurement (TBO equals the load supplier, value by value): **9 of 9**.

## Rejoining

Waits for both computers' workers to hold all partitions: 20; longest 57 s; incomplete (the other computer's workers not all back within 60 s): 0.

## evaluate.py with 4 workers here and 4 there

```
hotels        0.9983     0.9918   0.9950
  supplier A: 795 of 795 hotels TBO already had were linked to the right one (100.0%)
  supplier B: 727 of 731 hotels TBO already had were linked to the right one (99.5%)
  supplier C: 601 of 608 hotels TBO already had were linked to the right one (98.8%)
room types    0.9837     0.9855   0.9846   (between suppliers, end to end)
tours         0.9957     1.0000   0.9979   (2017 listings, 939 products)
```

Consistency checks: 10 of 10 ok.

Figures: T1_merge_time.png, T2_batch_time.png, T3_batch_throughput.png, T4_cores_here.png, T5_partition_rate.png.
