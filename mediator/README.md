# Mediator: one virtual schema for prices and availability

Prices and availability change all the time, and every supplier has its own API. TBO's database holds the products (hotels, tours) and
who sells them. The prices stay at the suppliers. The mediator is a virtual table over them: a question goes to the suppliers that sell
the products, and their answers come back as rows of one table, `Offer`, for hotels and tours alike.

It is a service of its own (port 8870). The search service and the traveller site are not changed by it and do not use it yet.

```bash
docker compose up -d --build mediator
curl -s "localhost:8870/offers?kind=hotel&city=Goa"
curl -s "localhost:8870/offers?kind=tour&city=Goa&date=2027-02-10&adults=2&children=1"
```

Tours come from the sightseeing suppliers P, Q and R (`databases/sightseeing_suppliers/`), through the tables the sightseeing pipeline
fills (schema `sightseeing`). Their rate plans cover 2027.

## The mediated schema: `Offer`

One row is one supplier's price for one option of one product, for one question. The JSON schema is [offer.schema.json](offer.schema.json)
(also served at `GET /schema`).

| Field | Hotels | Tours |
|---|---|---|
| `kind` | `hotel` | `tour` |
| `product_id` | TBO's hotel id (`tbo.hotel`) | TBO's product id (`sightseeing.product`) |
| `supplier`, `listing_id` | the supplier's code and its own id for the hotel | the same, for the tour |
| `option_id` | `<TBO room type>:<board>`, so the same room and meals compare across suppliers | `<supplier's option id>@<start time>` |
| `name`, `slot` | room type name; no slot | the option's name; start time `HH:MM` |
| `date`, `nights` | check-in, nights | the tour's date; no nights |
| `adults`, `children` | travellers | travellers |
| `price_inr` | total for the stay in INR, taxes included | total for all travellers in INR |
| `price`, `currency`, `price_basis`, `taxes` | as the supplier quoted them | as the supplier quoted them |
| `cancellation`, `free_cancel_h` | the supplier's words, and the free cancellation hours read from them | the same |
| `payment`, `pay_later` | the supplier's words, and whether it can be paid later | the same |
| `availability` | `available`, rooms `left`, `reason` when not | `available`, seats `left`, `reason` in the supplier's words: `does not run on Tue`, `closed on this date`, `only 2 seats left`, `sold out`, `no rate plan for this date` |
| `booking` | what the wrapper needs to book: offer id and version | option id and start time |
| `fetched_at` | when the supplier gave the price | the same |
| `freshness` | `live`, `cached`, `last_known` or `failed` | the same |

**Freshness.** `live`: the supplier answered this question now. `cached`: it answered the same question within the cache time and nothing
changed since. `last_known`: it was late or failed now; this is its last answer, old, so the product does not disappear. `failed`: it
sells the product but did not answer, and no price is known.

## Wrappers

A wrapper turns a mediated question into a supplier's own request, and the answer back into `Offer` rows ([wrappers.py](wrappers.py)).

| Wrapper | Asks | Books | Reads the answer with |
|---|---|---|---|
| Hotels | `POST /rates {"listings": [...]}`, the hotel suppliers' API as it is | `POST /book {"key", "offer_id", "version"}`; no answer: `GET /book?key=` | the supplier's saved schema mapping (`common/mapping.py`) and the price rules of `common/offers.py` |
| Tours | `POST /quote {"listing_ids", "date", "adults", "children"}` | `POST /book {"listing_id", "option_id", "date", "slot", "adults", "children", "ref"}` | the tour suppliers' contract ([sightseeing/CONTRACT.md](../sightseeing/CONTRACT.md)); currencies with the rates of `common/offers.py`; the option's name from the tour as the supplier sent it (`supplier_listing.data`), since a quote has only its id; free cancellation hours from each supplier's own words (P: `up to 24 hours before`, Q: `at least 2 days in advance`, R: `CXL 48HRS PRIOR`) |

The hotel suppliers quote one stay only: 15 January 2027, 2 nights, 2 adults. That is not changed. A hotel question for another stay is
answered with 422 and the reason. Leave date, nights and travellers out to get that stay. Tour suppliers answer for any date and any
number of travellers.

All wrappers share one caller: 8 s for an answer, 2 s to connect, and a supplier that failed 3 times in a row is not asked for 20 s
(state `resting`). The same question asked twice at the same time is sent once. The 8 s are exact: aiohttp rounds a time limit of 5 s
or more up to the next whole second unless told not to (`ceil_threshold`), which would make it 8 to 9 s.

## Tours by date and travellers

Tour suppliers price from rate plans, so the same tour has a different answer for each date and each mix of travellers:

```bash
curl -s "localhost:8870/offers?kind=tour&city=Goa&date=2027-02-10&adults=2&children=2"   # a season, children's prices
curl -s "localhost:8870/offers?kind=tour&city=London&date=2027-01-26&adults=4"             # some do not run or are closed that day
```

Every option and start time is a row, also when it cannot be booked: `availability.reason` then says why (`does not run on Tue`,
`closed on this date`, `only 2 seats left`, `no rate plan for this date`). Each date and mix of travellers is its own cache entry. A booking drops the
entries of that product and day, so the next search shows the seats that are left. A `rateplan` event drops only the dates it names.

## The query planner

A question is: kind, a city or product ids, date, nights, adults, children ([planner.py](planner.py)).

1. **Who sells what**, from the merged catalogue. Hotels: `tbo.hotel` ← `tbo.supplier_listing.tbo_hotel_id` ← `tbo.supplier_room`.
   Tours: `sightseeing.product` ← `sightseeing.supplier_listing.product_id`, only products that are `active` (for sale). Only enabled
   suppliers. A tour waiting for a person (no `product_id` yet) is not offered.
2. **The cache**, per product and supplier.
3. **One sub-query per supplier** for everything not cached, all at the same time.
4. **Fusion.** Per product: every offer of every supplier, in INR, sorted by price, and the best one: the cheapest that can be booked;
   on a tie, free cancellation, then paying later. A supplier that is late or fails gets its last known prices, marked `last_known`.
   For hotels with nothing in Redis, the prices the feeds last saved in TBO's database are used. Without either, one `failed` row says that
   it sells the product.

A search that is asked again while it is still being answered waits for that answer (`joined` in `/status`), so a hundred travellers
asking the same at once cost one question per supplier. The check before a booking is never shared.

## Cache and invalidation

Redis database 1, keys starting with `med:` ([cache.py](cache.py)). The search service uses database 0 and is never touched.

- One entry per product, supplier and question (kind, product, date, nights, adults, children), for 180 s (`MEDIATOR_TTL`). A city search
  is put together from these, so it reuses what other searches asked.
- The last live answer is kept for 24 hours, for `last_known`.
- **Invalidation** reads Kafka with its own consumer group, `mediator-cache`, and never writes to Kafka.
  Hotel events on `supplier.stream`, `supplier.batch` and `supplier.db` (`rate`, `upsert`, `delete`) drop that hotel's entries.
  Tour events on `tour.stream`, `tour.batch` and `tour.db`: a `rateplan` drops that product's entries for the dates in its range
  (`from`/`to` in the sightseeing suppliers' events; `date_from`/`date_to`, `start`/`end`, `valid_from`/`valid_to`, `dates` or `date`
  are read too; no range: every date). An `upsert` or `delete` of a tour drops that product's entries for every date, so a whole
  database merge drops every product of that supplier.
- An answer that was asked for before a change is not cached after it: each product has a counter that a change raises, and an entry is
  only written if the counter is the same as when the question started.
- A booking drops that product's entries for its date, because rooms or seats were taken.

## Booking

`POST /book {"ref", "offer"}` with an `Offer` row from `/offers`.

1. The ref is written down first (`mediator.booking`, its own schema). The same ref again, at once or later, returns the first answer.
2. All suppliers of the product are asked again, live.
3. The price moved by more than 1% (and at least 1 INR): `price_changed` with the new offer, and nothing is booked
   (send `"accept_price_change": true` to book anyway).
4. The chosen supplier books. If it declines, or the room or seats are gone, the next best supplier's comparable offer is booked:
   hotels the same room type and meals, tours the same product, date and travellers, the same start time first. `"fallback": false` stops that.
5. A supplier that does not answer a booking: `unknown`, and no second supplier is tried, so nobody is booked twice.

Each supplier gets its own ref, `<ref>.<supplier>`, so asking it again is safe.

## API

| | |
|---|---|
| `GET /offers?kind=&city=&date=&nights=&adults=&children=` | every product of a city with all its offers and the best one. `products=id,id` instead of `city`; `live=1` skips the cache |
| `GET /offers/{kind}/{product_id}?date=&...` | one product |
| `POST /book` | above |
| `GET /status` | searches, cache entries used and asked, supplier calls, resting suppliers, bookings, latency (median, 95%), invalidations |
| `GET /schema` | the `Offer` schema |

An answer to `/offers` has `suppliers` (per supplier: `live`, `cache`, `late`, `failed` or `resting`, and how long it took), `cache`
(entries and how many came from the cache) and `products`, each with `best`, `offers` and the state of each of its suppliers.

## Settings

| Environment | Default | |
|---|---|---|
| `MEDIATOR_PORT` (compose) | 8870 | host port |
| `DATABASE_URL`, `KAFKA`, `REDIS_URL` | set in `docker-compose.yml` | `REDIS_URL` ends in `/1` |
| `MEDIATOR_TTL` | 180 | seconds an answer is cached |
| `MEDIATOR_GROUP` | `mediator-cache` | Kafka consumer group |

## Tests

[tests/mediator/](../tests/mediator/README.md): stub tour suppliers, fusion and currency, slow and failed suppliers, cache and
invalidation, booking, load. Results: [tests/mediator/Results.md](../tests/mediator/Results.md).

[tests/integration/](../tests/integration/README.md): the same tour checks against the real suppliers P, Q and R and the rate plan
changes their simulators make, and the stub tests run on the whole system. Results: [tests/integration/Results.md](../tests/integration/Results.md).

## Limits

- Exchange rates and hotel tax are fixed (`common/offers.py`). Tour prices are taken as taxes included.
- One mediator process. Entries in flight are not shared between two of them; the cache is.
- Bookings go to mock suppliers. Nothing is paid.
