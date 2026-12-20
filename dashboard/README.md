# SupplierSync developer console

A web console over a TBO database. It starts with **no database**: every page is empty until you connect one in
**Settings** (any PostgreSQL URL: local, Docker, Supabase, ...).

## Run

```bash
cd dashboard
docker compose up -d --build        # http://127.0.0.1:8810
```

or without Docker (Python 3.12+):

```bash
pip install -r requirements.txt
python server.py                    # http://127.0.0.1:8810
```

## Connect the bundled TBO database

Start it first (`cd databases && docker compose up -d`), then in Settings:

| Field | From Docker | Without Docker |
|---|---|---|
| PostgreSQL URL | `postgresql://tbo:<password>@tbo-db:5432/tbo` | `postgresql://tbo:<password>@127.0.0.1:5433/tbo` |
| Schema | `tbo` | `tbo` |
| Photo location | empty (uses the mounted `/photos`) | `../databases/tbo/catalogue/images` |

The password is `TBO_DB_PASSWORD` in `databases/tbo/.env`. A database on your own machine is reachable from the
container as `host.docker.internal`.

## Pages

| Page | Shows |
|---|---|
| Overview | row counts, hotels per city, the schema's `meta` |
| Hotels | TBO hotels (filter by city, search by name or id); a hotel shows its row, photos, room types, amenities and the supplier listings linked to it |
| Suppliers | `supplier` with `sync_state`: mode, position, last read, listings and matched counts |
| Schema mapping (`#map/<code>`, from a supplier's **Map schema** button) | TBO's columns on the left, every field found in a sample of the supplier's `/db`, `/batch` and `/stream` records on the right; auto-mapped by name, synonyms, position in the record and type, with conversions flagged. Link by click or drag; saved in `supplier.mapping` |
| Tables | every table in the schema, its columns and rows (paged) |
| SQL console | one query at a time in a read-only transaction: 5 s limit, first 500 rows |
| Settings | test, save or forget the connection |

## Settings

`.env` holds the port (`DASHBOARD_PORT`, bound to 127.0.0.1), the photo folder mounted at `/photos`, `CPUSET` and
`MEM_LIMIT`. The saved connection lives in `data/connection.json` (Docker: volume `dashboard_dashboard-data`); it holds
the password, is git-ignored and is never sent to the browser.
