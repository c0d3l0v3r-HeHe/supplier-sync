# Sightseeing: the contract between the suppliers, TBO's database and whoever sells the tours

The sightseeing suppliers (`databases/sightseeing_suppliers/`, codes P, Q and R) and the sightseeing pipeline (`sightseeing/`)
keep to this. A service that sells tours (searching prices, booking) needs only this page.

## 1. Quote: prices and seats for one date

```
POST {supplier_base}/quote
{"listing_ids": ["P-00000", "P-00003"], "date": "2027-03-14", "adults": 2, "children": 1}
```

```json
{"supplier": "P",
 "quotes": [{"listing_id": "P-00000", "option_id": "P-00000-1", "slot": "09:00", "seats_left": 118,
             "price": 6215.4, "currency": "INR", "price_basis": "total",
             "cancellation": "Free cancellation up to 24 hours before the start", "payment": "pay later",
             "available": true, "reason": null}]}
```

- One quote per option and time slot of each listing.
- `price` = (adult price × adults + child price × children) × the season factor for that date. It is the total for everyone,
  taxes included (`price_basis` is always `"total"`), in `currency`, the supplier's own currency (P: INR, Q: USD, R: INR, AED, THB,
  SGD or GBP by city).
- `payment` is `"prepaid"` or `"pay later"`. `cancellation` is the supplier's own words.
- `available` is `false`, with a `reason`, when the tour does not run on that weekday (`"does not run on Mon"`), the date is
  closed (`"closed on this date"`), fewer seats are left than travellers (`"only 3 seats left"`, `"sold out"`), or no rate
  plan covers the date (`"no rate plan for this date"`; plans cover 2027). Otherwise `reason` is `null`.
- Unknown or removed listing ids are simply absent from `quotes`.
- A bad request (no date, a date not `YYYY-MM-DD`, adults not a whole number, no travellers) gets status 400 and `{"error": ...}`.
- Answers take about 150 ms (`LIVE_MS`).

## 2. Book one slot

```
POST {supplier_base}/book
{"listing_id": "P-00000", "option_id": "P-00000-1", "date": "2027-03-14", "slot": "09:00", "adults": 2, "children": 1, "ref": "TBO-7F3A"}
```

```json
{"status": "confirmed", "ref": "TBO-7F3A"}
{"status": "declined", "ref": "TBO-7F3A", "reason": "only 2 seats left"}
```

- Idempotent by `ref`: the same `ref` again returns the first answer and books nothing more (also when sent many times at once).
  A declined `ref` stays declined; book again with a new `ref`.
- A confirmed booking takes `adults + children` seats of that option, date and slot.
- `declined` when the quote for that option, date and slot would say `available: false`, or the listing, option or slot is unknown.
- Besides `status` and `ref`, a confirmed answer also has `price` and `currency`, and a declined one a `reason`. Readers may ignore them.
- `GET {supplier_base}/book?ref=TBO-7F3A` returns the stored answer, or `{"status": "unknown", "ref": ...}`.

## 3. TBO's tables (PostgreSQL, schema `sightseeing`, in TBO's database)

The sightseeing ingestor creates the schema and these tables when it starts (`sightseeing/db/schema.sql`). Columns may be added
later; none of these will be renamed.

| Table | Columns a seller reads |
|---|---|
| `sightseeing.supplier` | `code` text (P, Q, R), `name` text, `base_url` text (inside docker compose: `http://sightseeing-supplier-p:8000`), `feeds` jsonb (`[{"kind": "db", "url": ...}, ...]`), `enabled` boolean |
| `sightseeing.product` | `product_id` text primary key, `city` text, `name` text, `attraction_ids` text[], `inclusions` text[], `private` boolean, `access` text (`standard`, `premium`), `minutes` int, `active` boolean |
| `sightseeing.supplier_listing` | `listing_id` text primary key, `supplier` text, `product_id` text (null while a person has to decide), `deleted` boolean, `data` jsonb (`{"tour": {...}, "options": [...]}` as the supplier sent it), `match_prob` float |
| `sightseeing.rate_plan` | `plan_id`, `listing_id`, `option_id`, `supplier`, `version`, `priority`, `date_from`, `date_to`, `plan` jsonb: the suppliers' rate plans as last received |

Who sells a product: `SELECT l.listing_id, s.code, s.base_url FROM sightseeing.supplier_listing l JOIN sightseeing.supplier s ON s.code = l.supplier
WHERE l.product_id = $1 AND NOT l.deleted AND s.enabled`, then one `/quote` per supplier with all its listing ids.
Only products with `active` are for sale.

## 4. The feeds (how TBO's database learns about tours)

The same three ways as the hotel suppliers (`databases/suppliers/README.md`): `GET /db` (a header with `position`, every tour,
every rate plan, an end line), `GET /batch?since=N&limit=M`, `GET /stream?since=N` (Server-Sent Events). Messages:

```json
{"kind": "upsert", "listing_id": "P-00000", "supplier": "P", "version": 1,
 "tour": {"title": "Taj Mahal: Entry Ticket", "description": "...", "includes": "...", "excludes": "...", "duration": "1 hour",
          "city": "Agra", "lat": 27.17, "lon": 78.04, "operator": "Agra Royal Experiences", "from_price": 2376.36, "currency": "INR",
          "price_basis": "per person", "taxes": "included", "cancellation": "...", "payment": "...", "start_times": ["09:00", "13:00"]},
 "options": [{"option_id": "P-00000-1", "name": "Standard"}]}
{"kind": "delete", "listing_id": "P-00000", "supplier": "P", "version": 2}
{"kind": "rateplan", "plan_id": "P-00000-1-base", "listing_id": "P-00000", "option_id": "P-00000-1", "supplier": "P", "version": 1,
 "priority": 0, "from": "2027-01-01", "to": "2027-12-31",
 "plan": {"weekdays": ["Mon", "Tue", "Wed", "Thu", "Sat", "Sun"], "slots": ["09:00", "13:00"], "seats": 120,
          "seasons": [{"from": "2027-10-01", "to": "2027-12-31", "factor": 1.15}], "adult_price": 2376.36, "child_price": 1188.18,
          "currency": "INR", "cancellation": "...", "payment": "...", "closed_dates": ["2027-01-26"]}}
```

- A rate plan covers the dates `from`..`to`. Each option has a base plan for the whole year (priority 0) and up to three changes
  on top of it (`<option_id>-o1` .. `-o3`), each for a date range. On a date, the plan with the highest `priority` covering it counts.
- One `rateplan` event replaces that plan (a higher `version` wins). There is no row per date; only bookings are kept per date.
- A `delete` removes the tour and its rate plans.
- A group price is shown per person for the 2 adults it is for: `adult_price` = `child_price` = half the group price.
