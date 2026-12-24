# Sightseeing console

The pages a person needs for tours, on port 8831 (`SIGHTSEEING_CONSOLE_PORT`). A copy of the hotel console (`console/`), with
the same look, changed for tours: it reads the schema `sightseeing` and talks to the sightseeing ingestor and trainer. `server.py`
explains itself at the top and lists its API.

| Page | What |
|---|---|
| Overview | Tours in TBO, tours sold by more than one supplier, rate plans; how each supplier tour was linked (by the model, by a person, started a tour of its own, waiting); tours by city |
| Tours | One card per product with its suppliers, places, inclusions, duration and lowest price. A card opens the product: each supplier's tour as sent, what the worker read in it, and its rate plans. `#tours/<product id>` links to one |
| Suppliers | P, Q and R and their feeds (whole database, batch, stream): Merge, live feed state, add, edit, disable or remove a supplier |
| Unsure matches | The tour next to the tour already in TBO it may be: title, places, inclusions, duration, start times, price, operator, description. **Same tour** or **Different tours**. The Retrain card (at least 25 decisions) and the candidate next to the active model |
| Tables, SQL console | Every table of the schema; read-only queries (5 s, 500 rows) |
| Settings | The database connection; Matcher model versions with Activate, Roll back and **Test on real data**; changes read ahead per feed |

In docker compose it is connected from the start and creates the schema `sightseeing` if the ingestor has not yet (the same
`db/schema.sql`). Run it alone:

```bash
pip install -r sightseeing/console/requirements.txt
TBO_URL=postgresql://tbo:tbo-local@localhost:5434/tbo python3 sightseeing/console/server.py   # http://127.0.0.1:8831
```

`tests/sightseeing/console.py` goes through every page's API and compares the numbers with the database.
