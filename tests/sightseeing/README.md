# Sightseeing tests

Tests of the sightseeing pipeline (`sightseeing/`) and its suppliers (`databases/sightseeing_suppliers/`). They read the same
`.env` as docker compose. Measured results: [Results.md](Results.md).

| Test | What it checks |
|---|---|
| `check_suppliers.py` | For P, Q and R: the three feeds agree while the simulator changes things; quotes follow the contract (price, seasons, weekdays, closed dates, seats); booking takes seats, is idempotent by ref (also 20 at once) and declines too many travellers |

`truth/listings_truth.csv` is the answer key: which real tour every listing is. The system never reads it.
