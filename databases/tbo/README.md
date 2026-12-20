# TBO database

TBO's own database: PostgreSQL 16. It starts with TBO's catalogue (`catalogue/`), and suppliers' data is merged into it later. Every table is in one schema, `tbo`, so it never mixes with other tables in the same database.

## Start

```bash
cd "2nd submission/tbo"
[ -f .env ] || cp .env.example .env    # only if .env is missing; then set TBO_DB_PASSWORD in it
docker compose up -d            # first start: creates the tables and loads the catalogue
docker compose down             # stop (data kept)
docker compose down -v          # stop and delete the data; the next start loads the catalogue again
```

The suppliers (`../suppliers`) create the `supplier-net` Docker network, so start them first. The database is on that network as `tbo-db:5432`, and on this machine at `localhost:5433`.

Connection string, for the dashboard's Settings page or any client:

```
postgresql://tbo:<TBO_DB_PASSWORD from .env>@localhost:5433/tbo
```

## Another Postgres (Supabase, a server, …)

The same schema and catalogue can go into any Postgres. This needs no local psql: it uses the `postgres:16` image.

```bash
DATABASE_URL='postgresql://USER:PASSWORD@HOST:5432/postgres?sslmode=require' ./db/load.sh          # schema tbo
DATABASE_URL='...' ./db/load.sh tbo_test                                                           # another schema
```

It only creates what is missing, and loads the catalogue only into an empty `hotel` table, so running it again changes nothing. Photos are stored as file paths, not image data. That keeps the database small: about 90 MB of images stay out of it.

## Tables (schema `tbo`)

| Table | Holds | At start |
|---|---|---|
| `hotel` | TBO's hotels, the master record; `source` = catalogue, or merge for hotels first seen at a supplier | 1,100 |
| `room_type` | room types per hotel, in a standard style ("Deluxe Room, 1 King Bed, Sea View") | 4,306 |
| `photo` | photo file paths per hotel; `source` = catalogue or a supplier code | 3,750 |
| `amenity` | amenities per hotel; `source` as above | 9,365 |
| `supplier` | the suppliers and where their `/db`, `/batch`, `/stream` live; added from the dashboard | empty |
| `supplier_listing` | every hotel a supplier sent: raw data, version, deleted flag, and the TBO hotel it was matched to | empty |
| `supplier_room` | suppliers' rooms ("DLX KNG SV") and the TBO room type each maps to | empty |
| `offer` | suppliers' prices: raw, plus converted (total INR, board, free cancellation, pay at hotel, availability) | empty |
| `review_queue` | unsure matches for a person to decide | empty |
| `sync_state` | per supplier: the change-log position TBO has read up to, and which mode | empty |
| `meta` | schema version, catalogue load time | |

## Settings

| File | What |
|---|---|
| `.env` | password, host port (5433), CPU cores (8–11), memory (1 GB). Keep it out of git; `.env.example` is the template |
| `tbo.env` | database name, user, schema name (`TBO_SCHEMA`); these apply when the volume is first created |

## Files

| Path | What |
|---|---|
| `db/schema.sql` | every table |
| `db/load_catalogue.sql` | loads `catalogue/*.csv` if the hotel table is empty |
| `db/setup.sh` | runs both; used by the container on first start and by `db/load.sh` |
| `db/init/10-tbo.sh` | the first-start hook |
| `catalogue/` | TBO's catalogue (see its README) |
