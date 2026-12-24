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
