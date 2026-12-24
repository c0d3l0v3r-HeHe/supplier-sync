# Stream tests: results

Measured 2026-12-24 02:22 on 12th Gen Intel(R) Core(TM) i7-12650H, 16 threads, 30.5 GB RAM, Ubuntu 26.04.1 LTS, Docker 29.1.3, power: mains (performance). Every number belongs to this machine.

Full run: 33.2 min (estimate 33.5 min, budget 45.0 min).

How each test works, and what it assumes: [README.md](README.md).

## 0. Checking overhead and the test supplier

- Supplier check: the test server alone handed out **642,584 changes/s** (100,000 in 0.156 s).
- Checked every 1 s: median 269 ms, 95% 494 ms, TBO saved 495/s; checking used 0.04% of a core; sampled minus exact: median 238 ms
- Checked every 0.1 s: median 43.9 ms, 95% 85.7 ms, TBO saved 499/s; checking used 0.37% of a core; sampled minus exact: median 13.2 ms

![O1_delays_by_checking](Overhead/O1_delays_by_checking.png) ![O2_checking_cost](Overhead/O2_checking_cost.png)

## 1. Rate of one supplier

- Keeps up with **8,000 changes/s** from one supplier; falls behind at 16,000/s.

| changes/s | median | 95% | worst | keeps up | group size | ingestor CPU |
|---:|---:|---:|---:|:---:|---:|---:|
| 50 | 42.5 ms | 75.3 ms | 95.7 ms | yes | 1.0 | 10% |
| 100 | 37.4 ms | 74.7 ms | 115 ms | yes | 1.0 | 17% |
| 200 | 40.4 ms | 76 ms | 116 ms | yes | 1.0 | 33% |
| 500 | 43.9 ms | 86 ms | 134 ms | yes | 2.2 | 51% |
| 1,000 | 47.1 ms | 96.3 ms | 151 ms | yes | 5.0 | 58% |
| 2,000 | 53.5 ms | 111 ms | 167 ms | yes | 11.2 | 61% |
| 4,000 | 67.7 ms | 124 ms | 180 ms | yes | 38.6 | 42% |
| 8,000 | 107 ms | 186 ms | 279 ms | yes | 67.3 | 86% |
| 16,000 | 4.09 s | 8 s | 8.79 s | no | 812.2 | 81% |

![R1_delay_vs_rate](Rate/R1_delay_vs_rate.png) ![R2_group_size_vs_rate](Rate/R2_group_size_vs_rate.png) ![R3_saved_vs_sent](Rate/R3_saved_vs_sent.png)

## 2. Number of suppliers

| suppliers | changes/s in all | median | 95% | keeps up | ingestor CPU |
|---:|---:|---:|---:|:---:|---:|
| 1 | 300 | 41.2 ms | 79.2 ms | yes | 40% of a core |
| 2 | 600 | 44.1 ms | 88.2 ms | yes | 41% of a core |
| 4 | 1,200 | 49.6 ms | 102 ms | yes | 47% of a core |
| 8 | 2,400 | 52.4 ms | 106 ms | yes | 58% of a core |

![SU1_delay_vs_suppliers](Suppliers/SU1_delay_vs_suppliers.png) ![SU2_ingestor_cpu](Suppliers/SU2_ingestor_cpu.png)

## 3. Strong scaling

Rate: 6,400 changes per second.

| workers | saved/s | median | 95% | keeps up | idle workers |
|---:|---:|---:|---:|:---:|---:|
| 1 | 6,314 | 450 ms | 776 ms | yes | 0 |
| 2 | 6,379 | 131 ms | 238 ms | yes | 0 |
| 4 | 6,381 | 101 ms | 176 ms | yes | 0 |
| 8 | 6,382 | 94.6 ms | 170 ms | yes | 0 |
| 16 | 6,384 | 89.1 ms | 164 ms | yes | 0 |
| 20 | 6,383 | 90.3 ms | 161 ms | yes | 4 |

![ST1_saved_vs_workers](Strong/ST1_saved_vs_workers.png) ![ST2_delay_vs_workers](Strong/ST2_delay_vs_workers.png)

## 4. Weak scaling

| workers | changes/s | median | 95% | oldest unsaved at the end | keeps up |
|---:|---:|---:|---:|---:|:---:|
| 1 | 300 | 49.6 ms | 113 ms | 32 ms | yes |
| 2 | 600 | 49.6 ms | 111 ms | 59 ms | yes |
| 4 | 1,200 | 51.6 ms | 113 ms | 58 ms | yes |
| 8 | 2,400 | 58.4 ms | 121 ms | 99 ms | yes |
| 16 | 4,800 | 73.7 ms | 138 ms | 109 ms | yes |

![W1_backlog_over_time](Weak/W1_backlog_over_time.png) ![W2_delay_vs_workers](Weak/W2_delay_vs_workers.png)

## 5. Mix of changes

Rate: 1,000 changes per second.

| mix | median | 95% | keeps up | worker CPU per 1,000 changes |
|---|---:|---:|:---:|---:|
| all prices | 44.1 ms | 89.3 ms | yes | 0.28 s |
| 80% prices / 20% hotels | 47.2 ms | 98.4 ms | yes | 0.80 s |
| 50% / 50% | 53 ms | 110 ms | yes | 1.54 s |

![M1_delay_by_mix](Mix/M1_delay_by_mix.png) ![M2_worker_cpu_by_mix](Mix/M2_worker_cpu_by_mix.png)

## 6. One city vs 16 cities

Rate: 1,000 changes per second.

| changes in | median | 95% | keeps up | busiest worker | others (mean) |
|---|---:|---:|:---:|---:|---:|
| 16 cities | 48.5 ms | 100 ms | yes | 6% | 5% |
| one city | 131 ms | 211 ms | yes | 47% | 0% |

![SK1_delay_one_city](Skew/SK1_delay_one_city.png) ![SK2_worker_cpu](Skew/SK2_worker_cpu.png)

## 7. Burst

- 20,000 at once on top of 500 per second: at most **20,017 changes** behind, the oldest waited **1.41 s**; back to normal after **1.5 s**
- Delays over the whole run: median 72.8 ms, 95% 1.36 s, worst 1.46 s
- Most changes between the supplier and Kafka at once: 20011

![B1_burst_timeline](Burst/B1_burst_timeline.png) ![B2_oldest_unsaved](Burst/B2_oldest_unsaved.png)

## 8. Catalogue size

| hotels per city | median | 95% | keeps up | worker CPU per hotel change |
|---:|---:|---:|:---:|---:|
| 200 | 44.9 ms | 90 ms | yes | 3.4 ms |
| 1,000 | 48 ms | 101 ms | yes | 7.5 ms |

![C1_delay_by_catalogue](Catalogue/C1_delay_by_catalogue.png) ![C2_worker_cpu_per_change](Catalogue/C2_worker_cpu_per_change.png)

## 9. Connection drops and an ingestor restart

- After 3 cut connections and one ingestor restart: TBO equals the supplier: **yes** (0 missing, 0 extra, 0 different, checks: nothing found)
- Changes read again after a break (ignored by the workers): 15
- Delays over the run: median 51.4 ms, 95% 1.69 s, worst 3.22 s

| break at | why | reconnected after | resumed from | read again |
|---:|---|---:|---:|---:|
| 10.0 s | dropped by the test (half an event sent) | 2.02 s | 2631500 | 0 |
| 20.0 s | dropped by the test (half an event sent) | 2.02 s | 2641500 | 0 |
| 30.0 s | dropped by the test (half an event sent) | 2.02 s | 2651500 | 0 |

The ingestor's container was restarted 45.16 s in; it answered again after 2.68 s and was streaming again after 3.07 s.

![RC1_reconnects](Reconnect/RC1_reconnects.png)

## 10. Batch and stream together

- 10,000 changes, each sent through both feeds: TBO equals the supplier: **yes**; saved from the first copy: **10,000**, from the second: **0**, unclear 0
- Stream copy: median 44 ms; batch copy: median 2.58 s (it is pulled every 5 s)

![BS1_delay_by_feed](BatchAndStream/BS1_delay_by_feed.png)

## 11. Correct after every measurement

- TBO equal to the supplier after **36 of 36** measurements.

| test | measurement | equal | hotels | offers | missing | extra | different | checks | sent twice (ignored) |
|---|---|:---:|---:|---:|---:|---:|---:|---|---:|
| overhead | checked every 1 s | yes | 3,200 | 12,800 | 0 | 0 | 0 | nothing found | 0 |
| overhead | checked every 0.1 s | yes | 3,200 | 12,800 | 0 | 0 | 0 | nothing found | 0 |
| rate | 50/s | yes | 3,200 | 11,776 | 0 | 0 | 0 | nothing found | 0 |
| rate | 100/s | yes | 3,200 | 11,772 | 0 | 0 | 0 | nothing found | 0 |
| rate | 200/s | yes | 3,200 | 11,748 | 0 | 0 | 0 | nothing found | 0 |
| rate | 500/s | yes | 3,200 | 11,672 | 0 | 0 | 0 | nothing found | 0 |
| rate | 1000/s | yes | 3,200 | 11,528 | 0 | 0 | 0 | nothing found | 0 |
| rate | 2000/s | yes | 3,200 | 11,292 | 0 | 0 | 0 | nothing found | 0 |
| rate | 4000/s | yes | 3,200 | 10,788 | 0 | 0 | 0 | nothing found | 0 |
| rate | 8000/s | yes | 3,200 | 9,968 | 0 | 0 | 0 | nothing found | 0 |
| rate | 16000/s | yes | 3,200 | 8,036 | 0 | 0 | 0 | nothing found | 0 |
| suppliers | 1 supplier | yes | 3,200 | 11,776 | 0 | 0 | 0 | nothing found | 0 |
| suppliers | 2 suppliers | yes | 3,200 | 12,748 | 0 | 0 | 0 | nothing found | 0 |
| suppliers | 4 suppliers | yes | 3,200 | 12,640 | 0 | 0 | 0 | nothing found | 0 |
| suppliers | 8 suppliers | yes | 3,200 | 12,468 | 0 | 0 | 0 | nothing found | 0 |
| strong | 1 worker at 6,400/s | yes | 3,200 | 6,204 | 0 | 0 | 0 | nothing found | 0 |
| strong | 2 workers at 6,400/s | yes | 3,200 | 5,536 | 0 | 0 | 0 | nothing found | 0 |
| strong | 4 workers at 6,400/s | yes | 3,200 | 4,772 | 0 | 0 | 0 | nothing found | 0 |
| strong | 8 workers at 6,400/s | yes | 3,200 | 3,992 | 0 | 0 | 0 | nothing found | 0 |
| strong | 16 workers at 6,400/s | yes | 3,200 | 3,208 | 0 | 0 | 0 | nothing found | 0 |
| strong | 20 workers at 6,400/s | yes | 3,200 | 2,428 | 0 | 0 | 0 | nothing found | 0 |
| weak | 1 worker at 300/s | yes | 3,200 | 8,016 | 0 | 0 | 0 | nothing found | 0 |
| weak | 2 workers at 600/s | yes | 3,200 | 7,956 | 0 | 0 | 0 | nothing found | 0 |
| weak | 4 workers at 1,200/s | yes | 3,200 | 7,848 | 0 | 0 | 0 | nothing found | 0 |
| weak | 8 workers at 2,400/s | yes | 3,200 | 7,548 | 0 | 0 | 0 | nothing found | 0 |
| weak | 16 workers at 4,800/s | yes | 3,200 | 6,976 | 0 | 0 | 0 | nothing found | 0 |
| mix | all prices | yes | 3,200 | 12,540 | 0 | 0 | 0 | nothing found | 0 |
| mix | 80% prices / 20% hotels | yes | 3,200 | 12,432 | 0 | 0 | 0 | nothing found | 0 |
| mix | 50% / 50% | yes | 3,200 | 12,164 | 0 | 0 | 0 | nothing found | 0 |
| skew | 16 cities | yes | 3,200 | 12,680 | 0 | 0 | 0 | nothing found | 0 |
| skew | one city | yes | 3,200 | 12,540 | 0 | 0 | 0 | nothing found | 0 |
| burst | 20,000 at once | yes | 3,200 | 11,936 | 0 | 0 | 0 | nothing found | 0 |
| catalogue | 200 hotels per city | yes | 3,200 | 11,792 | 0 | 0 | 0 | nothing found | 0 |
| catalogue | 1,000 hotels per city | yes | 16,000 | 63,884 | 0 | 0 | 0 | nothing found | 0 |
| reconnect | 3 cut connections and a restart | yes | 3,200 | 2,188 | 0 | 0 | 0 | nothing found | 15 |
| batch_and_stream | batch and stream | yes | 3,200 | 12,800 | 0 | 0 | 0 | nothing found | 0 |
