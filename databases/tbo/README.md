# TBO database

TBO's own database: PostgreSQL 16. It starts with TBO's catalogue (`catalogue/`), and suppliers' data is merged into it later. Every table is in one schema, `tbo`, so it never mixes with other tables in the same database.

## Start

It starts with everything else, from the top folder of the repository (`docker compose up -d --build`; the password is `TBO_DB_PASSWORD` in `.env`). On first start it creates the tables and loads the catalogue; `docker compose down -v` deletes the data, and the next start loads the catalogue again.

Inside Docker the database is `tbo-db:5432`; on this machine it is `localhost:5434`.

Connection string, for the dashboard's Settings page or any client:

```
postgresql://tbo:<TBO_DB_PASSWORD from .env>@localhost:5434/tbo
```

## Your own PostgreSQL for the whole system

![Your own database](../../docs/c4/9-own-database.png)

Every service (the ingestor, the workers, search, the trainers, both consoles, the mediator) can use another PostgreSQL instead of
the bundled one:

- **In the console**: Settings → Database. Enter the URL (`postgresql://USER:PASSWORD@HOST:5432/DATABASE`), keep **Use for the
  whole system** ticked, and press **Save & connect**. The services start again on that database within seconds. The panel says
  whether the console and the services use the same database.
- **Or in `.env`**: `TBO_DATABASE_URL=postgresql://...`. The console's choice comes first; with neither, the bundled database is used.

An empty database is set up first: `tbo-init` (`config/tbo-init.sh`) runs `db/setup.sh` against it, which creates the `tbo` schema
and loads TBO's catalogue. A database that already has them is left as it is. The sightseeing and mediator schemas are created by
their services. Then press **Merge** for each supplier. Every service starts through `config/with-db.sh`, which reads the chosen
database and starts the service again when it changes. The bundled database is not written after the switch, and switching back
finds its data as it was.

- A PostgreSQL on this computer is `host.docker.internal`, not `localhost` (inside Docker, localhost is the container itself).
- The services connect without TLS: a PostgreSQL on this computer or the local network. A cloud database (Supabase, RDS, Cloud SQL)
  needs an encrypted connection; that would be a connection gateway such as PgBouncer in front of it. It is not built or tested.
- The URL has no `?options`, and the schema is `tbo`: some services add their own options to it.
- The crash and outage tests stop and start the bundled `tbo-db` container, so they test the bundled setup.
- Workers on other computers (`node-agent/`) use the main computer's bundled database.

Measured: [tests/integration/Results.md](../../tests/integration/Results.md).

## Loading the schema by hand into another Postgres

The same schema and catalogue can go into any Postgres. This needs no local psql: it uses the `postgres:16` image.

```bash
DATABASE_URL='postgresql://USER:PASSWORD@HOST:5432/postgres?sslmode=require' ./db/load.sh          # schema tbo
DATABASE_URL='...' ./db/load.sh tbo_test                                                           # another schema
```

It only creates what is missing, and loads the catalogue only into an empty `hotel` table, so running it again changes nothing. Photos are stored as file paths, not image data. That keeps the database small: about 90 MB of images stay out of it.

## Tables (schema `tbo`)

Every table is created by `db/setup.sh`, and running it again changes nothing. The services read and write only these tables.

### TBO's catalogue

| Table | Holds | Written by | Read by | At start |
|---|---|---|---|---|
| `hotel` | TBO's hotels, the master record. `source` = catalogue, or merge for hotels first seen at a supplier. `own` keeps TBO's own values, so a merge only fills gaps. `active` is false for a merge-made hotel no supplier lists any more | catalogue load, workers | search, console, workers | 1,100 |
| `room_type` | room types per hotel, in a standard style ("Deluxe Room, 1 King Bed, Sea View") | catalogue load, workers | search, console | 4,306 |
| `photo` | photo file paths per hotel; `source` = catalogue or a supplier code | catalogue load, workers, photo enricher | search, console | 3,750 |
| `amenity` | amenities per hotel; `source` as above | catalogue load, workers | search, console | 9,365 |
| `city` | one row per TBO city: name, other spellings (`aliases`), centre. The city decides the Kafka partition, and so which worker owns its hotels | `schema_sync.sql`, ingestor (a city it has not seen) | ingestor, workers | 16 |
| `meta` | small settings: `schema_version`, `catalogue_loaded_at`, `feed_read_ahead` (changes read ahead per feed, set in the console) | setup, console | ingestor, console | |

### Suppliers and what they sent

| Table | Holds | Written by | Read by |
|---|---|---|---|
| `supplier` | the suppliers, where their `/db`, `/batch`, `/stream` live, and their schema mapping; added from the console | console | ingestor, search |
| `supplier_listing` | every hotel a supplier sent: raw data, version, city, deleted flag, and the TBO hotel it was matched to | workers | workers, search, console |
| `supplier_room` | suppliers' rooms ("DLX KNG SV") and the TBO room type each maps to | workers | search |
| `offer` | suppliers' prices: raw, plus converted (total INR, board, free cancellation, pay at hotel, availability) | workers | search |
| `review_queue` | unsure matches for a person to decide, and the decision | workers, console | workers, trainer (Retrain learns from the decisions) |
| `sync_state` | per supplier: the change-log position TBO has read up to, and which mode | ingestor | console |

### The sync itself

| Table | Holds | Written by | Read by |
|---|---|---|---|
| `partition_state` | one row per Kafka partition: epoch, offsets, owner. Saved in the same transaction as the hotels, so each message is applied once | workers | workers, console |
| `sync_job`, `sync_job_part` | "Merge database" jobs and the partitions that have applied each one | ingestor, workers | ingestor, console |
| `merge_snapshot` | what TBO knew about each hotel when Merge was pressed (the before / after page) | ingestor | search |
| `feed_position` | how far the ingestor has read each supplier's batch and stream | ingestor | ingestor, console |
| `listing_route` | which city each supplier hotel went to; prices and removals carry no city | ingestor | ingestor |
| `held_event` | changes for a hotel not seen yet; sent once it arrives | ingestor | ingestor |
| `dead_event` | messages a worker could not read, kept for inspection | workers | console |
| `photo_todo`, `photo_hash` | hotels waiting for photo work, and each photo's fingerprint for finding duplicates | workers, photo enricher | photo enricher |

### The hotel model

| Table | Holds | Written by | Read by |
|---|---|---|---|
| `model_version` | every model version: its file (`builtin` for version 1, the one in the worker image), shipped or candidate, and a description with its thresholds and test scores. The description is also kept next to the model file in the `models` volume, so a database reset does not lose it | trainer | console, trainer |
| `model_activation` | every switch of the active version, newest last. With no row, version 1 is active | trainer | workers (checked every 2 s, between batches) |

### Other computers

| Table | Holds | Written by | Read by |
|---|---|---|---|
| `computer` | computers on the local network that run workers through their node agent: address, name, pairing token, workers asked, what the agent said about itself, last seen | console | console |

### Bookings and sightseeing

| Table | Holds | Written by | Read by |
|---|---|---|---|
| `booking_event` | past bookings and every booking made here; the supplier's booking history in the ranking | catalogue load, search | search |
| `booking` | bookings made on the traveller site; the browser's key makes a second click harmless | search | search, console |
| `attraction` | TBO's list of places (Wikidata and OpenStreetMap names) | catalogue load | tours |
| `tour`, `tour_supplier`, `tour_listing`, `tour_offer` | one row per different tour product, the tour suppliers, each supplier's tour as sent, and its price | tours | search, console |

## Settings

| File | What |
|---|---|
| `../../.env` | password (`TBO_DB_PASSWORD`) and host port (`TBO_DB_PORT`, 5434). Keep it out of git; `../../.env.example` is the template |
| `tbo.env` | database name, user, schema name (`TBO_SCHEMA`); these apply when the volume is first created |

## Files

| Path | What |
|---|---|
| `db/schema.sql` | every table of the catalogue |
| `db/schema_sync.sql` | the tables the merge, search, booking and sightseeing add |
| `db/models.sql` | model versions and activations |
| `db/computers.sql` | other computers that run workers |
| `db/load_catalogue.sql` | loads `catalogue/*.csv` if the hotel table is empty |
| `db/setup.sh` | runs all of them; used by the container on first start and by `db/load.sh` |
| `db/init/10-tbo.sh` | the first-start hook |
| `catalogue/` | TBO's catalogue (see its README) |
