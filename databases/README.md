# Databases

The mock suppliers and TBO's database. They start with everything else, from the top folder: `docker compose up -d --build`.

| Folder | What | Port |
|---|---|---|
| [suppliers/](suppliers/README.md) | Hotel suppliers A, B, C: each has its own database and serves `/db` (full dump), `/batch` (changes since a position), `/stream` (live events), and `/rates` and `/book` (live prices and bookings) | 8201, 8202, 8203 |
| [tour_suppliers/](tour_suppliers/service.py) | Sightseeing suppliers X, Y, Z: 2,017 tour listings between them | inside Docker only |
| [tbo/](tbo/README.md) | TBO's database: PostgreSQL 16, schema `tbo`, loaded with TBO's catalogue on first start | 5434 |
| [source/](source/README.md) | The inputs `suppliers/build_data.py` rebuilds the supplier data from | |
