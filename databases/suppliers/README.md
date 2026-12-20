# Supplier services

Three simulated suppliers, each a separate service with its own database, handing out hotel data the three ways
suppliers do in practice. TBO's own catalogue (the data TBO already has) is in `../tbo/catalogue/`.

| Service | Code | Style | Port | At start | Held back (appear later as new hotels) |
|---|---|---|---|---|---|
| `supplier1` | A | wholesaler: clean names, exact locations | 8101 | 1,126 hotels, 8,000 offers | 125 |
| `supplier2` | B | OTA feed: city in names, phone often missing, USD prices | 8102 | 1,014 hotels, 6,571 offers | 113 |
| `supplier3` | C | bed bank: abbreviations, typos, rough locations, `DLX KNG SV` rooms | 8103 | 863 hotels, 4,859 offers | 96 |

Every city has photos and amenities. Each supplier serves its own copies of the photos: A full size; B smaller, some cropped; C low quality, some watermarked. Supplier 1 has 3,651 photos, Supplier 2 has 2,154 and Supplier 3 has 1,684.

## Start

```bash
cd "2nd submission/suppliers"
docker compose up -d --build        # all three
docker compose ps                   # healthy after a few seconds
python3 check_supplier.py http://localhost:8101    # checks the three modes agree (see below)
docker compose down                 # stop (data kept)
docker compose down -v              # stop and reset every supplier to its starting data
```

## The three modes

Every supplier keeps one numbered **change log**. All three modes read it, so they always agree.

| Mode | Request | Returns |
|---|---|---|
| Database dump | `GET /db` | NDJSON: a header line with `position`, then every live hotel, then every live offer, then an `end` line |
| Batch | `GET /batch?since=<position>&limit=1000` | JSON: `events` after that position (oldest first), `next` (ask from here next time), `has_more` |
| Stream | `GET /stream?since=<position>` | Server-Sent Events, live. Each event's `id` is its position; reconnecting with `Last-Event-ID` resumes with nothing missed |

Take `/db`, then continue with `/batch` or `/stream` from its `position`: every change is seen exactly once.

Other endpoints:

- `GET /`: counts, position and simulator settings.
- `GET /health`
- `GET /images/<file>`: photos referenced by hotels.
- `POST /simulator?state=pause|resume&rate=<events/s>`: control the simulator during a demo.

```bash
curl -s localhost:8103/ | python3 -m json.tool
curl -s localhost:8103/db | head -3
curl -s "localhost:8103/batch?since=0&limit=5"
curl -sN localhost:8103/stream                       # Ctrl-C to stop
curl -s -X POST "localhost:8103/simulator?state=pause"
```

### Message format

This is the format the system's consumers in `../system` already read:

```json
{"kind": "upsert", "listing_id": "C-00002", "supplier": "C", "version": 3,
 "hotel": {"name": "...", "address": "...", "city": "Mumbai", "lat": 19.0676, "lon": 72.8902, "phone": "...", "stars": 4},
 "rooms": [{"room_listing_id": "C-00002-R00011", "room_name": "JR STE RM", "max_occupancy": null, "size_m2": null}],
 "photos": [{"url": "/images/C-00587_0.jpg", "width": 640, "height": 427}], "amenities": ["A/C", "Beachfront"]}
{"kind": "delete", "listing_id": "C-00002", "supplier": "C", "version": 4}
{"kind": "rate", "offer_id": "O000018", "room_listing_id": "C-00002-R00011", "supplier": "C", "version": 2,
 "offer": {"board": "BED & BREAKFAST", "price": 18259.19, "currency": "INR", "price_basis": "PER NIGHT", "taxes": "INCL",
           "cancellation": "CXL 48HRS PRIOR", "payment": "PREPAY", "availability": "ALLOT 1"}}
```

A higher `version` replaces a lower one. A delete removes the hotel's rooms and offers too.

## What changes (the simulator)

At `EVENTS_PER_SEC` (default 5 per second):

- **80% price and availability changes.** These are the supplier's own changes from `dataset/synthetic/availability_events.csv`, replayed in order, in its own wording and currency.
- **20% content changes:**
  - **New hotel (10%):** a held-back hotel appears, followed by its offers.
  - **Deletion (2%):** a hotel is removed, together with its offers.
  - **Location fix (10%):** a wrong or missing location is corrected. Only Supplier 3 has these: 101 hotels that were over 500 m off or had no location.
  - **Cosmetic edit (the rest):** the phone format or the name's capitalisation changes, or the hotel is re-sent unchanged with a new version.

## Settings

| Where | What |
|---|---|
| `.env` | host ports, CPU cores (`CPUSET=8-11`, the same 4 as the benchmarks), memory per supplier |
| `supplierN/supplier.env` | that supplier's simulator and API settings; edit, then `docker compose up -d supplierN` |
| `supplierN/Dockerfile` | the defaults baked into the image |

## Files

| Path | What |
|---|---|
| `common/supplier_service.py` | the service; Python standard library only, SQLite database |
| `supplierN/data/seed/` | what supplier N's database starts with and what its simulator releases |
| `supplierN/data/images/` | its photo files |
| `build_data.py` | rebuilds all seed data and TBO's catalogue from `../source/` (`python build_data.py`; needs pandas and Pillow) |
| `check_supplier.py` | consistency check of one supplier's three modes |
| `truth/` | answer keys (which listing is which real hotel); never served |
