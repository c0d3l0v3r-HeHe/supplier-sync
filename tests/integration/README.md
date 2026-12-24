# Integration tests

Tests of the hotel side, the sightseeing side and the mediator running together from one `docker compose up -d --build`. Measured
results: [Results.md](Results.md).

| Test | What it checks |
|---|---|
| `tours_real.py` | The checks of `tests/mediator/test_tours.py` against the real sightseeing suppliers P, Q and R and the tables the sightseeing pipeline fills. Every row of 6 cities x 6 dates x 4 traveller mixes (price in INR, available, reason, seats, option name, cancellation hours, paying later, best offer) against each supplier's whole database; seasons, children's prices, weekdays, closed dates, dates without a rate plan; seats after bookings and the next best supplier; the cache; the rate plan and tour changes of the suppliers' own simulators reaching the mediator through the sightseeing ingestor and Kafka; a whole database merge |
| `mediator_stubs.py` | The mediator's own tests (`tests/mediator/`) on the whole system: the stub tour suppliers are put into the pipeline's tables for the time of the tests, P, Q and R switched off meanwhile; at the end everything is taken away and the sightseeing side merged again |

```bash
sh tests/fresh.sh                                   # the whole system from nothing, hotels merged
sh tests/sightseeing/fresh.sh --merge               # tours merged
python3 tests/integration/tours_real.py             # about 3 minutes
python3 tests/integration/mediator_stubs.py         # about 6 minutes; needs the stubs: tests/mediator/compose.stubs.yml
```

The stubs are started with the rest when `COMPOSE_FILE` in `.env` names `tests/mediator/compose.stubs.yml` too, or with
`docker compose -f docker-compose.yml -f tests/mediator/compose.stubs.yml up -d --build tourstub-p tourstub-q tourstub-r`.

Both read the same `.env` as docker compose. They pause the suppliers' simulators while measuring and set them back at the end. Their
numbers are written to `tests/results/` (not kept in git).
