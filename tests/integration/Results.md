# Integration: measured results

Measured on 24 December 2026 on the development laptop (Intel i7-12650H, 16 threads, 31 GB, Linux), everything in Docker on this
one machine: the hotel side, the sightseeing pipeline and the mediator from one `docker compose up -d --build`, with every service
started through `config/with-db.sh`.

## The hotel side, unchanged

| Test | Result |
|---|---|
| `tests/evaluate.py` after a fresh merge of A, B and C | hotels precision 0.9983, recall 0.9918, F1 0.9950; room types F1 0.9849; all 10 integrity checks ok (before this work: F1 0.9947) |
| `tests/failures.py --reset` | 20 of 20 passed: crashes in the middle of a merge, dumps that go wrong, events in awkward order, live changes during merges (median 43 ms) |
| `tests/outages.py` | 7 of 7 passed: tbo-db, Kafka, the ingestor and a supplier each down for 20 s with nothing lost or doubled; a dead worker's 4 cities taken over after 11 s |

## The sightseeing pipeline

| Test | Result |
|---|---|
| `tests/sightseeing/evaluate.py --compare` | 1,818 tours, 905 products, 53 waiting for a person; precision 0.9991, recall 0.9352, F1 0.9661; all 10 integrity checks ok; TBO equal to P, Q and R (0 tours and 0 rate plans different) |
| `tests/sightseeing/console.py` | all passed |

## The mediator

| Test | Result |
|---|---|
| `tours_real.py` (the real suppliers P, Q and R) | 26 of 26 passed in 67 s. 22,248 rows over 6 cities, 6 dates and 4 traveller mixes checked against the rate plans (seasons, children's prices, weekdays, closed dates, dates without a rate plan, six currencies). Live answer median 215 ms, 95% 335 ms; from the cache 2.4 ms. Seats after bookings, the next best supplier when one is sold out, and the same ref answered once. Every one of 329 changes from the suppliers' simulators reached the mediator and dropped only that product's cached entries (for a rate plan, only its dates); a whole database merge of Q dropped its 622 products in 1.2 s |
| `mediator_stubs.py` (the mediator's own tests on the whole system) | 60 of 60 passed. 100 identical tour searches at once: 3 supplier calls instead of 300. A supplier answering after 10 s: the search answers after 8.0 s with its last known prices, marked as old. A rateplan event clears the cache in 141 ms (stream) and 208 ms (batch) |

The two mediator tests need the mediator started after the database was last emptied: it creates its `mediator` schema when it
starts. After `tests/failures.py --reset`, restart it (`docker compose restart mediator`) or start from `sh tests/fresh.sh`.

## Your own PostgreSQL for the whole system

An empty PostgreSQL 16 container was added to the same Docker network, and chosen in the console (Settings → Database → Save &
connect, **Use for the whole system**), the way a user does it.

| Step | Result |
|---|---|
| The switch | `tbo-init` created the `tbo` schema and loaded TBO's catalogue (1,100 hotels, 4,306 room types); every service (ingestor, 4 workers, search, enricher, tours, trainer, mediator, sightseeing ingestor, 2 tour workers, sightseeing trainer and console) started again on the new database within about 20 s |
| Merge A, B and C into it | done; `tests/evaluate.py` against it: hotels F1 0.9950, room types F1 0.9849, all 10 integrity checks ok |
| The traveller site on it | 88 of 89 Mumbai hotels with a price |
| The bundled database meanwhile | not written: listings, hotels, offers and the table statistics' count of writes exactly as before the switch |
| Switching back to the bundled database | every service back on it within seconds, with its data as it was; `tbo-init` left it as it was |

`tests/evaluate.py` reads the database through `docker compose exec tbo-db`; for the run against the other database those calls were
sent to that container instead, by a stand-in `docker` command used for this measurement only. No test was changed.
