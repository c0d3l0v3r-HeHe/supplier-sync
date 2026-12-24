# Mediator tests

Tests of the mediator ([../../mediator/README.md](../../mediator/README.md)): hotels through the hotel suppliers as they are, tours through
three stub tour suppliers that answer the shared tour contract. Results: [Results.md](Results.md).

## Run

```bash
sh tests/fresh.sh                                   # or a running system with A, B and C merged
docker compose -f docker-compose.yml -f tests/mediator/compose.stubs.yml up -d --build mediator tourstub-p tourstub-q tourstub-r
python3 tests/mediator/run_all.py                   # about 5 minutes; writes Results.md
```

With other ports (`.env`), the tests read the same `.env`: `MEDIATOR_PORT`, `STUB_P_PORT`, `STUB_Q_PORT`, `STUB_R_PORT`,
`SUPPLIER1_PORT` ..., `TBO_DB_PORT`, and `KAFKA_EXTERNAL` (Kafka from this computer, `localhost:29092` by default).
Needs Python with `aiohttp`, `psycopg`, `confluent-kafka` on this computer, as the other tests do.

## Files

| File | What |
|---|---|
| `stub_tour_supplier.py` | A tour supplier with the shared contract: `POST /quote` for any date and travellers, `POST /book` by ref. Rate plans with seasons, child prices, weekdays, closed dates and seats. For tests: `/control` (slow, failing, down, declining), `/rateplan` (a price change), `/stats`, `/reset` |
| `stub_data.py` | The stubs' products and rate plans: 12 tours in Goa and Jaipur, sold by STUB-P (INR), STUB-Q (USD) and STUB-R (AED) |
| `compose.stubs.yml`, `Dockerfile.stub` | The three stubs as services, added to the main compose file |
| `setup.py` | The sightseeing tables with the stubs' products and listings, and the Kafka topics `tour.stream` and `tour.batch` |
| `test_hotels.py` | Hotel wrapper and fusion against the suppliers' own answers, currency, the one stay, cache, booking |
| `test_tours.py` | Tours by date and travellers against the rate plans, seats after bookings, cache, invalidation after a rateplan event |
| `test_failures.py` | Slow, down and failing suppliers, last known prices, resting, booking (same ref at once, next best, declines, price changes, no answer), load, hotel feeds, Redis keys |
| `run_all.py` | All of them, then Results.md |

Each test file also runs alone (`python3 tests/mediator/test_tours.py`).

## What the tests assume

- The hotel suppliers' simulators are paused while measuring, and their failure settings are set to 0, so answers can be compared with
  the suppliers' own. They are started again at the end with the settings of `tests/live.py`.
- The rateplan event is sent to Kafka by the test, the way the sightseeing pipeline will send it: `{"e": {"kind": "rateplan", "listing_id",
  "supplier", "from", "to"}}`.
- Only the mediator's Redis keys (database 1, `med:`) are emptied. Bookings go to mock suppliers.
