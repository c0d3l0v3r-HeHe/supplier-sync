# Stream tests: results

Measured 2026-12-23 18:25 on 12th Gen Intel(R) Core(TM) i7-12650H, 16 threads, 30.5 GB RAM, Ubuntu 26.04.1 LTS, Docker 29.1.3, power: mains (performance). Every number belongs to this machine.

Full run: 57.2 min (estimate 34.3 min, budget 45.0 min).

The run went in 4 parts:

- 18:25: overhead, batch_and_stream, skew, mix, burst, catalogue. Stopped in the suppliers setup: each level's suppliers listed the same hotels, so each level's merge was slower than the last
- 18:44: nothing kept. Stopped: the 8-supplier cities lay closer than 40 km to each other (see README)
- 18:53: suppliers, rate, weak, strong. Strong's 20-worker point failed (the test waited for all 20 workers to hold partitions; past 16 some hold none); reconnect skipped, the budget was used up
- 19:18: strong (20 workers only, same rate), reconnect. Then restored

How each test works, and what it assumes: [README.md](README.md).

## 0. Checking overhead and the test supplier

- Supplier check: the test server alone handed out **599,036 changes/s** (100,000 in 0.167 s).
- Checked every 1 s: median 264 ms, 95% 489 ms, TBO saved 495/s; checking used 0.04% of a core; sampled minus exact: median 239 ms
- Checked every 0.1 s: median 39 ms, 95% 75.9 ms, TBO saved 500/s; checking used 0.38% of a core; sampled minus exact: median 14.4 ms

![O1_delays_by_checking](Overhead/O1_delays_by_checking.png) ![O2_checking_cost](Overhead/O2_checking_cost.png)

## 1. Rate of one supplier

- Keeps up with **8,000 changes/s** from one supplier; falls behind at 16,000/s.

| changes/s | median | 95% | worst | keeps up | group size | ingestor CPU |
|---:|---:|---:|---:|:---:|---:|---:|
| 50 | 32.7 ms | 75.4 ms | 95.5 ms | yes | 1.0 | 8% |
| 100 | 37.5 ms | 74.8 ms | 105 ms | yes | 1.0 | 14% |
| 200 | 37.8 ms | 70.8 ms | 111 ms | yes | 1.0 | 27% |
| 500 | 41.8 ms | 83.5 ms | 134 ms | yes | 2.2 | 43% |
| 1,000 | 45.8 ms | 95.6 ms | 146 ms | yes | 5.3 | 51% |
| 2,000 | 53.5 ms | 114 ms | 178 ms | yes | 12.3 | 57% |
| 4,000 | 78.5 ms | 137 ms | 230 ms | yes | 70.7 | 37% |
| 8,000 | 386 ms | 656 ms | 1.03 s | yes | 257.8 | 60% |
| 16,000 | 12.3 s | 23.5 s | 25.3 s | no | 979.6 | 51% |

![R1_delay_vs_rate](Rate/R1_delay_vs_rate.png) ![R2_group_size_vs_rate](Rate/R2_group_size_vs_rate.png) ![R3_saved_vs_sent](Rate/R3_saved_vs_sent.png)

## 2. Number of suppliers

| suppliers | changes/s in all | median | 95% | keeps up | ingestor CPU |
|---:|---:|---:|---:|:---:|---:|
| 1 | 300 | 39.3 ms | 75.4 ms | yes | 34% of a core |
| 2 | 600 | 43.9 ms | 84.6 ms | yes | 35% of a core |
| 4 | 1,200 | 52.2 ms | 106 ms | yes | 42% of a core |
| 8 | 2,400 | 69.2 ms | 116 ms | yes | 53% of a core |

![SU1_delay_vs_suppliers](Suppliers/SU1_delay_vs_suppliers.png) ![SU2_ingestor_cpu](Suppliers/SU2_ingestor_cpu.png)

## 3. Strong scaling

Rate: 6,400 changes per second.

| workers | saved/s | median | 95% | keeps up | idle workers |
|---:|---:|---:|---:|:---:|---:|
| 1 | 3,735 | 10.2 s | 19.8 s | no | 0 |
| 2 | 6,284 | 426 ms | 750 ms | yes | 0 |
| 4 | 6,369 | 169 ms | 288 ms | yes | 0 |
| 8 | 6,363 | 162 ms | 276 ms | yes | 0 |
| 16 | 6,372 | 141 ms | 241 ms | yes | 0 |
| 20 | 6,367 | 135 ms | 235 ms | yes | 4 |

![ST1_saved_vs_workers](Strong/ST1_saved_vs_workers.png) ![ST2_delay_vs_workers](Strong/ST2_delay_vs_workers.png)

## 4. Weak scaling

| workers | changes/s | median | 95% | oldest unsaved at the end | keeps up |
|---:|---:|---:|---:|---:|:---:|
| 1 | 300 | 48.6 ms | 110 ms | 21 ms | yes |
| 2 | 600 | 48.4 ms | 107 ms | 73 ms | yes |
| 4 | 1,200 | 51.2 ms | 112 ms | 72 ms | yes |
| 8 | 2,400 | 62 ms | 127 ms | 95 ms | yes |
| 16 | 4,800 | 92.4 ms | 157 ms | 113 ms | yes |

![W1_backlog_over_time](Weak/W1_backlog_over_time.png) ![W2_delay_vs_workers](Weak/W2_delay_vs_workers.png)

## 5. Mix of changes

Rate: 1,000 changes per second.

| mix | median | 95% | keeps up | worker CPU per 1,000 changes |
|---|---:|---:|:---:|---:|
| all prices | 41.4 ms | 84.8 ms | yes | 0.29 s |
| 80% prices / 20% hotels | 48.6 ms | 104 ms | yes | 1.96 s |
| 50% / 50% | 109 ms | 255 ms | yes | 6.13 s |

![M1_delay_by_mix](Mix/M1_delay_by_mix.png) ![M2_worker_cpu_by_mix](Mix/M2_worker_cpu_by_mix.png)

## 6. One city vs 16 cities

Rate: 1,000 changes per second.

| changes in | median | 95% | keeps up | busiest worker | others (mean) |
|---|---:|---:|:---:|---:|---:|
| 16 cities | 48.6 ms | 104 ms | yes | 13% | 13% |
| one city | 11 s | 16.8 s | no | 94% | 0% |

![SK1_delay_one_city](Skew/SK1_delay_one_city.png) ![SK2_worker_cpu](Skew/SK2_worker_cpu.png)

## 7. Burst

- 20,000 at once on top of 500 per second: at most **20,018 changes** behind, the oldest waited **5.71 s**; back to normal after **5.8 s**
- Delays over the whole run: median 80.9 ms, 95% 5.26 s, worst 5.76 s
- Most changes between the supplier and Kafka at once: 18824

![B1_burst_timeline](Burst/B1_burst_timeline.png) ![B2_oldest_unsaved](Burst/B2_oldest_unsaved.png)

## 8. Catalogue size

| hotels per city | median | 95% | keeps up | worker CPU per hotel change |
|---:|---:|---:|:---:|---:|
| 200 | 47.5 ms | 100 ms | yes | 9.1 ms |
| 1,000 | 75 ms | 151 ms | yes | 23.2 ms |

![C1_delay_by_catalogue](Catalogue/C1_delay_by_catalogue.png) ![C2_worker_cpu_per_change](Catalogue/C2_worker_cpu_per_change.png)

## 9. Connection drops and an ingestor restart

- After 3 cut connections and one ingestor restart: TBO equals the supplier: **yes** (0 missing, 0 extra, 0 different, checks: nothing found)
- Changes read again after a break (ignored by the workers): 0
- Delays over the run: median 52 ms, 95% 1.76 s, worst 2.91 s

| break at | why | reconnected after | resumed from | read again |
|---:|---|---:|---:|---:|
| 10.0 s | dropped by the test (half an event sent) | 2.02 s | 202000 | 0 |
| 20.0 s | dropped by the test (half an event sent) | 2.02 s | 212000 | 0 |
| 30.0 s | dropped by the test (half an event sent) | 2.02 s | 222000 | 0 |

The ingestor's container was restarted 45.14 s in; it answered again after 2.22 s and was streaming again after 2.85 s.

![RC1_reconnects](Reconnect/RC1_reconnects.png)

## 10. Batch and stream together

- 10,000 changes, each sent through both feeds: TBO equals the supplier: **yes**; saved from the first copy: **10,000**, from the second: **0**, unclear 0
- Stream copy: median 39.4 ms; batch copy: median 2.58 s (it is pulled every 5 s)

![BS1_delay_by_feed](BatchAndStream/BS1_delay_by_feed.png)

## 11. Correct after every measurement

- TBO equal to the supplier after **36 of 36** measurements.

| test | measurement | equal | hotels | offers | missing | extra | different | checks | sent twice (ignored) |
|---|---|:---:|---:|---:|---:|---:|---:|---|---:|
| overhead | checked every 1 s | yes | 3,200 | 12,800 | 0 | 0 | 0 | nothing found | 0 |
| overhead | checked every 0.1 s | yes | 3,200 | 12,800 | 0 | 0 | 0 | nothing found | 0 |
| rate | 50/s | yes | 3,200 | 12,772 | 0 | 0 | 0 | nothing found | 0 |
| rate | 100/s | yes | 3,200 | 12,760 | 0 | 0 | 0 | nothing found | 0 |
| rate | 200/s | yes | 3,200 | 12,728 | 0 | 0 | 0 | nothing found | 0 |
| rate | 500/s | yes | 3,200 | 12,652 | 0 | 0 | 0 | nothing found | 0 |
| rate | 1000/s | yes | 3,200 | 12,504 | 0 | 0 | 0 | nothing found | 0 |
| rate | 2000/s | yes | 3,200 | 12,328 | 0 | 0 | 0 | nothing found | 0 |
| rate | 4000/s | yes | 3,200 | 11,840 | 0 | 0 | 0 | nothing found | 0 |
| rate | 8000/s | yes | 3,200 | 10,836 | 0 | 0 | 0 | nothing found | 0 |
| rate | 16000/s | yes | 3,200 | 9,084 | 0 | 0 | 0 | nothing found | 0 |
| suppliers | 1 supplier | yes | 3,200 | 12,776 | 0 | 0 | 0 | nothing found | 0 |
| suppliers | 2 suppliers | yes | 3,200 | 12,748 | 0 | 0 | 0 | nothing found | 0 |
| suppliers | 4 suppliers | yes | 3,200 | 12,640 | 0 | 0 | 0 | nothing found | 0 |
| suppliers | 8 suppliers | yes | 3,200 | 12,468 | 0 | 0 | 0 | nothing found | 0 |
| strong | 1 worker at 6,400/s | yes | 3,200 | 7,184 | 0 | 0 | 0 | nothing found | 0 |
| strong | 2 workers at 6,400/s | yes | 3,200 | 6,428 | 0 | 0 | 0 | nothing found | 0 |
| strong | 4 workers at 6,400/s | yes | 3,200 | 5,780 | 0 | 0 | 0 | nothing found | 0 |
| strong | 8 workers at 6,400/s | yes | 3,200 | 4,992 | 0 | 0 | 0 | nothing found | 0 |
| strong | 16 workers at 6,400/s | yes | 3,200 | 4,208 | 0 | 0 | 0 | nothing found | 0 |
| strong | 20 workers at 6,400/s | yes | 3,200 | 12,036 | 0 | 0 | 0 | nothing found | 0 |
| weak | 1 worker at 300/s | yes | 3,200 | 9,056 | 0 | 0 | 0 | nothing found | 0 |
| weak | 2 workers at 600/s | yes | 3,200 | 8,932 | 0 | 0 | 0 | nothing found | 0 |
| weak | 4 workers at 1,200/s | yes | 3,200 | 8,780 | 0 | 0 | 0 | nothing found | 0 |
| weak | 8 workers at 2,400/s | yes | 3,200 | 8,440 | 0 | 0 | 0 | nothing found | 0 |
| weak | 16 workers at 4,800/s | yes | 3,200 | 7,976 | 0 | 0 | 0 | nothing found | 0 |
| mix | all prices | yes | 3,200 | 12,540 | 0 | 0 | 0 | nothing found | 0 |
| mix | 80% prices / 20% hotels | yes | 3,200 | 12,432 | 0 | 0 | 0 | nothing found | 0 |
| mix | 50% / 50% | yes | 3,200 | 12,164 | 0 | 0 | 0 | nothing found | 0 |
| skew | 16 cities | yes | 3,200 | 12,680 | 0 | 0 | 0 | nothing found | 0 |
| skew | one city | yes | 3,200 | 12,540 | 0 | 0 | 0 | nothing found | 0 |
| burst | 20,000 at once | yes | 3,200 | 11,936 | 0 | 0 | 0 | nothing found | 0 |
| catalogue | 200 hotels per city | yes | 3,200 | 11,792 | 0 | 0 | 0 | nothing found | 0 |
| catalogue | 1,000 hotels per city | yes | 16,000 | 63,884 | 0 | 0 | 0 | nothing found | 0 |
| reconnect | 3 cut connections and a restart | yes | 3,200 | 11,800 | 0 | 0 | 0 | nothing found | 0 |
| batch_and_stream | batch and stream | yes | 3,200 | 12,800 | 0 | 0 | 0 | nothing found | 0 |
