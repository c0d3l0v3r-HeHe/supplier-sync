# Databases

The three mock suppliers and TBO's database.

```bash
cd databases
[ -f tbo/.env ] || cp tbo/.env.example tbo/.env     # first time only: then set TBO_DB_PASSWORD in it
docker compose up -d --build                         # all four
docker compose down                                  # stop all (data kept)
docker compose down -v                               # stop all and reset every database to its starting data
```

| Folder | What | Port |
|---|---|---|
| [suppliers/](suppliers/README.md) | Supplier 1, 2, 3: each has its own database and serves `/db` (full dump), `/batch` (changes since a position) and `/stream` (live events) | 8101, 8102, 8103 |
| [tbo/](tbo/README.md) | TBO's database: PostgreSQL 16, schema `tbo`, loaded with TBO's catalogue on first start | 5433 |
| [source/](source/README.md) | the inputs `suppliers/build_data.py` rebuilds the data from | |

Each part can also be started on its own from its folder. Both ways use the same data volumes, so when you switch, Docker prints a warning that a volume "was created for project …". It is harmless.
