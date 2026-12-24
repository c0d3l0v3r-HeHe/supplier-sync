# Sightseeing suppliers P, Q and R

Three simulated tour suppliers with rate plans. Each is a separate service with its own database, and hands out its tours the
same three ways as the hotel suppliers (`../suppliers/README.md`): a whole database dump, a batch API and a live stream. It also
answers live quotes and bookings. The exact messages and answers are in [`sightseeing/CONTRACT.md`](../../sightseeing/CONTRACT.md).

| Service | Code | Made from | Style | Port | At start | Held back |
|---|---|---|---|---|---|---|
| `sightseeing-supplier-p` | P | tour supplier X | activity marketplace: clean titles, INR | 8211 | 670 tours, 787 rate plans | 89 |
| `sightseeing-supplier-q` | Q | tour supplier Y | travel agency feed: "Explore ...", USD, taxes added at checkout | 8212 | 621 tours, 722 rate plans | 61 |
| `sightseeing-supplier-r` | R | tour supplier Z | trade wholesaler: `TAJ MAHAL ENTRY W/ FAST TRACK`, local currency, often no operator | 8213 | 524 tours, 623 rate plans | 52 |

The tours are those of `../tour_suppliers/` (X, Y and Z), in the same words. `build_data.py` adds what a real tour supplier also
has: the operator who runs the tour, departure times, options, and a rate plan per option. It also makes some tours harder to
match, as real feeds are: Q shortens a place to its first word in 8% of its titles ("Explore Burj with licensed guide"), Q and R
state another duration than the others for 8% of their tours, and R gives 60% of its tours of several places, 15% of its guided
tours and 5% of its tickets a title that names no place ("AGRA SIGHTSEEING HALF DAY CITY TOUR W/ GUIDE"), with the places in the
description only.

## Rate plans

A rate plan says, for a range of dates: the weekdays the tour runs, its time slots, seats per slot, seasons (date ranges with a
price factor), adult and child price, currency, cancellation, payment and closed dates. There is no row per date; only bookings
are kept per date. Each option has a base plan for 2027 and up to three changes on top of it, each for a few days or weeks.

## What changes (the simulator)

At `EVENTS_PER_SEC` (2 per second by default):

- **80% rate plan changes**, each for a date range: a price change for some weeks, a busy-time factor, closed dates, fewer or more
  seats; sometimes a new price for the whole year.
- **20% tour changes**: a held-back tour appears with its rate plans (15%), a tour is removed (3%, while 90% stay), or a cosmetic
  edit (R switches the title between capitals and title case; P and Q re-send the tour with a new version).

## Endpoints

| Request | Returns |
|---|---|
| `GET /db` | NDJSON: a header with `position`, every live tour, every rate plan, an `end` line |
| `GET /batch?since=<position>&limit=1000` | changes after that position, oldest first, `next`, `has_more` |
| `GET /stream?since=<position>` | Server-Sent Events; each event's `id` is its position |
| `POST /quote` | prices, seats and availability of some tours on one date (CONTRACT.md) |
| `POST /book` | book one slot; idempotent by `ref` (CONTRACT.md) |
| `GET /`, `GET /health` | who it is, counts, simulator settings |
| `POST /simulator?state=pause\|resume&rate=<events/s>&live_ms=` | control the simulator |

```bash
curl -s localhost:8211/ | python3 -m json.tool
curl -s -X POST localhost:8211/quote -d '{"listing_ids": ["P-00000"], "date": "2027-03-14", "adults": 2, "children": 1}'
python3 tests/sightseeing/check_suppliers.py      # feeds agree, quotes and bookings keep the contract
```

## Files

| Path | What |
|---|---|
| `service.py` | the service; Python standard library only, SQLite database |
| `data/<code>/` | what each supplier's database starts with (`listings.jsonl`, `rateplans.jsonl`) and the tours its simulator releases later (`new_listings.jsonl`) |
| `build_data.py` | rebuilds `data/` from `../tour_suppliers/data/` and writes the answer key to `tests/sightseeing/truth/listings_truth.csv` (never served) |
