# Mediator: results

`python3 tests/mediator/run_all.py`, 2026-12-24, commit 7a5651d, 3.8 minutes. 12th Gen Intel(R) Core(TM) i7-12650H, 16 threads, 31 GB, Linux; everything in Docker on this one machine.

Hotels come from the three mock hotel suppliers (A, B, C) after merging them; tours from the three stub tour suppliers in this folder
(`stub_tour_supplier.py`), which answer the shared tour contract from rate plans. The stubs take a usual 150, 300 and 600 ms to answer;
the hotel suppliers 300, 600 and 1,200 ms. Their simulators were paused while measuring, so prices stood still.

**60 of 60 checks passed.**

## In numbers

| What | Result |
|---|---|
| Hotel prices against the suppliers' own answers (Goa, 91 hotels) | 1101 offers, every INR total equal to common/offers.py |
| Tour rows against the rate plans (2 cities, 6 dates, 4 traveller mixes) | 1488 rows: price, availability and reason all as expected |
| First hotel search of a city / the same again from the cache | 1052 ms / median 21.6 ms |
| A supplier answering after 10 s | the search answers after 8006 ms (tours), 8025 ms (hotels), with that supplier's last known prices marked as old |
| A supplier down | 348.8 ms median per search; after 3 failures it rests for 20 s and is not asked |
| 100 identical tour searches at once | 3 supplier calls instead of 300; median 403.9 ms, 95% 411.1 ms |
| 100 more of the same | 0 supplier calls; median 5.8 ms, 95% 8.4 ms |
| 100 identical hotel searches at once (103 hotels in Jaipur) | 3 supplier calls instead of 300; median 803.4 ms, 95% 810.1 ms |
| 100 more of the same | 0 supplier calls; median 87.0 ms, 95% 105.6 ms |
| 300 tour searches over 30 different questions, 10 at a time | 88.1% of entries from the cache, 90 supplier calls; median 2.8 ms, 95% 676.2 ms |
| A rateplan event on Kafka until the cache entries are gone | 205 ms (tour.stream), 114 ms (tour.batch) |
| Hotel price changes from supplier A's feed (62 events) | 7 Jaipur hotels dropped from the cache, 96 kept |
| Suppliers declining 30% of bookings | 56.2% booked at the first supplier, 90.6% with the next best |

Latency is measured by the test client to the last byte of the answer. A hotel answer for a whole city is large (about 1 MB for 100
hotels with every room and meal plan of every supplier), and that is most of the cached time.

## Hotels: wrapper and fusion

| | Check | Detail |
|---|---|---|
| pass | every supplier answered live | {'C': {'state': 'live', 'ms': 990, 'products': 41, 'from_cache': 0}, 'A': {'state': 'live', 'ms': 507, 'products': 78, 'from_cache': 0}, 'B': {'state': 'live', 'ms': 652, 'products': 60, 'from_cache': 0}} |
| pass | same offers and the same INR totals as the suppliers' own answers read with common/offers.py | 1101 equal of 1101 expected, 1101 returned |
| pass | cancellation hours, pay later and availability as common/offers.py reads them |  |
| pass | USD prices: price x 85, x 2 nights when per night, +12% when taxes are excluded | 335 of 335 USD offers |
| pass | best offer of each hotel is its cheapest bookable offer |  |
| pass | every row has every field of offer.schema.json |  |

## Hotels: the one stay

| | Check | Detail |
|---|---|---|
| pass | another date, nights or travellers: refused with the reason (422) | [422, 422, 422] |
| pass | the stay they quote, written out: answered |  |

## Hotels: cache

| | Check | Detail |
|---|---|---|
| pass | the same search again: every entry from the cache, no supplier asked | 179 of 179 entries, 0 supplier calls |
| pass | cached rows say so (freshness cached) | {'cached'} |
| pass | one hotel: GET /offers/hotel/{id} |  |

## Hotels: booking

| | Check | Detail |
|---|---|---|
| pass | a room and meals sold by two suppliers | TBO-00354-R05:BB |
| pass | the same ref 10 times at once: one booking, the same answer each time | {'confirmed'}, refs {'ABA156373'}, supplier says {'status': 'confirmed', 'ref': 'ABA156373'} |
| pass | the supplier declines: booked at the next best supplier, same room and meals | [{"supplier": "A", "option_id": "TBO-00354-R05:BB", "price_inr": 12465.58, "status": "failed", "at": "book"}, {"supplier": "C", "option_id": "TBO-00354-R05:BB", "price_inr": 13884.24, "status": "confirmed", "at": "book"}] |

## Tours: any date and any number of travellers

| | Check | Detail |
|---|---|---|
| pass | 1488 rows over 2 cities x 6 dates x 4 traveller mixes: price in INR, available and reason as the rate plans say | 1488 rows |
| pass | season: STUB-P's high season (20 Dec - 5 Jan) is 1.30 x | 5200.0 -> 6760.0 |
| pass | season: STUB-Q's low season (Jun - Sep) is 0.80 x, in USD converted at 85 | 5096.6 -> 4077.45 |
| pass | children half price: 2 adults + 2 children = 1.5 x 2 adults | 5200.0 -> 7800.0 |
| pass | an adults-only option with a child: not available, reason given | {'available': False, 'left': 6, 'reason': 'adults only'} |
| pass | weekday: STUB-R never runs on Sundays | {'available': False, 'left': 12, 'reason': 'does not run on Sundays'} |
| pass | closed date: STUB-P is closed on 26 Jan | {'available': False, 'left': 12, 'reason': 'closed on this date'} |

## Tours: seats running out after bookings

| | Check | Detail |
|---|---|---|
| pass | two bookings of 5 adults at STUB-P 09:00 | ['confirmed', 'confirmed'] |
| pass | the cached search of that day was dropped by the bookings: 2 seats left at 09:00, 12 at 14:00 | ('live', {'available': True, 'left': 2, 'reason': None}, 12) |
| pass | 4 travellers: not available, only 2 seats left | {'available': False, 'left': 2, 'reason': 'only 2 seats left'} |
| pass | booking 4 there anyway: the check finds too few seats, and the next best supplier at 09:00 is booked | [{'supplier': 'STUB-P', 'status': 'sold_out', 'at': 'check'}, {'supplier': 'STUB-Q', 'option_id': 'STD@09:00', 'price_inr': 6075.8, 'status': 'confirmed', 'at': 'book'}] |

## Tours: cache

| | Check | Detail |
|---|---|---|
| pass | first search: every supplier asked once | {'STUB-P': 1, 'STUB-Q': 1, 'STUB-R': 1} |
| pass | the same search again: all from the cache, no supplier asked | 11 of 11 |
| pass | other travellers: not the same question, asked again |  |

## Tours: invalidation after a rate plan change

| | Check | Detail |
|---|---|---|
| pass | tour.stream: the event reached the mediator | {'at': 1798092731.04, 'kind': 'tour', 'product': 'STUB-T03', 'first': '2027-05-12', 'last': '2027-05-12', 'dropped': 3} |
| pass | tour.stream: that product on that day is asked again and shows the new price | 4320.0 -> 6480.0 (live) |
| pass | tour.stream: the other products that day, and the same product on another day, still come from the cache | 30 of 30 rows; other day 15 of 15 |
| pass | tour.stream: only the suppliers of that product were asked again | 3 entries asked |
| pass | tour.batch: the event reached the mediator | {'at': 1798092733.049, 'kind': 'tour', 'product': 'STUB-T03', 'first': '2027-05-13', 'last': '2027-05-13', 'dropped': 3} |
| pass | tour.batch: that product on that day is asked again and shows the new price | 4320.0 -> 6480.0 (live) |
| pass | tour.batch: the other products that day, and the same product on another day, still come from the cache | 30 of 30 rows; other day 15 of 15 |
| pass | tour.batch: only the suppliers of that product were asked again | 3 entries asked |

## Failures: a slow supplier

| | Check | Detail |
|---|---|---|
| pass | STUB-Q answers after 10 s: marked late, the others answered, all within the 8 s limit | 8006 ms, {'STUB-Q': 'late', 'STUB-R': 'live', 'STUB-P': 'live'} |
| pass | its last known prices are shown, marked last_known; the others' are live | {'STUB-Q': {'last_known'}, 'STUB-P': {'live'}, 'STUB-R': {'live'}} |
| pass | a day it never answered for: one failed row per product it sells, no price | 6 rows |

## Failures: a supplier down

| | Check | Detail |
|---|---|---|
| pass | connection dropped: failed at once, last known prices marked old, the others live | [('failed', 1), ('failed', 1), ('failed', 1), ('resting', 0)] |
| pass | after 3 failures in a row it rests: not asked at all | [('failed', 1), ('failed', 1), ('failed', 1), ('resting', 0)] |
| pass | back up: asked again once its 20 s rest is over | 20.1 s after it came back |
| pass | an HTTP 503: failed, last known prices |  |

## Failures: hotel suppliers

| | Check | Detail |
|---|---|---|
| pass | supplier C fails, nothing cached: the prices the feeds saved in TBO's database, marked last_known | 210 rows |
| pass | supplier B takes 10 s: late, its last known prices from the cache; A and C live, within 8 s | 8025 ms |

## Booking

| | Check | Detail |
|---|---|---|
| pass | the same ref 20 times at once: one booking at the supplier, the same answer every time | 1 supplier calls |
| pass | the same ref again later: the first answer, marked repeated |  |
| pass | its seats are taken once: 12 - 2 = 10 left | 10 |
| pass | the supplier declines: the next best supplier, same start time, is booked | [('STUB-Q', 'declined'), ('STUB-P', 'confirmed')] |
| pass | the price moved since the search: price_changed, nothing booked, and the same ref can be sent again | ('price_changed', 'confirmed') |
| pass | suppliers declining 30% of bookings: the next best supplier saves most of the rest | 18 first supplier, 11 next best, 3 not booked, of 32 |
| pass | the supplier does not answer a booking: unknown, and no other supplier is booked | unknown after 26.2 s |

## Load and cache

| | Check | Detail |
|---|---|---|
| pass | 100 identical tour searches at once: each supplier asked once | 3 supplier calls |
| pass | 100 more: all from the cache |  |
| pass | 100 identical hotel searches at once (Jaipur): each hotel supplier asked once | {'hotel:A': 1, 'hotel:B': 1, 'hotel:C': 1} |
| pass | 300 searches over 30 different questions, 10 at a time: the cache answers the repeats | 2891 of 3281 entries from the cache, 90 supplier calls |

## Hotel prices from the feeds drop cached searches

| | Check | Detail |
|---|---|---|
| pass | every Jaipur hotel whose price changed was asked again, not served from the cache | 6 changed in TBO's database, 7 asked again, 7 dropped by events |
| pass | only those: the others still came from the cache | 96 of 103 hotels from the cache |

## Search's Redis keys left alone

| | Check | Detail |
|---|---|---|
| pass | every key of the mediator is in Redis database 1 and starts with med: | 638 keys |
| pass | database 0 (the search service's) has nothing from the mediator |  |

## The mediator's own counters during the run

```
searches: 469
joined: 425
entries_from_cache: 5092
entries_asked: 2758
last_known_used: 170
failed_rows: 6
supplier_calls: {'hotel:A': 8, 'hotel:B': 6, 'hotel:C': 8, 'tour:STUB-R': 181, 'tour:STUB-Q': 199, 'tour:STUB-P': 199}
bookings: {'asked': 71, 'confirmed': 37, 'with_next_best': 14, 'declined': 3, 'unknown': 1, 'repeated': 29, 'price_changed': 1}
invalidation: {'events_read': 147, 'products_invalidated': 183, 'entries_dropped': 142}
latency of its last 1000 searches, inside the mediator: median 2 ms, 95% 965 ms
```

## Every number

```
hotels.city: Goa
hotels.products: 91
hotels.offers: 1101
hotels.products_with_several_suppliers: 64
hotels.latency_first_search_ms: 1052
hotels.latency_cached_median_ms: 21.6
tours.rows_checked: 1488
tours.rows_by_reason: {'None': 964, 'adults only': 84, 'closed on this date': 104, 'does not run on Sundays': 108, 'does not run on Thursdays': 76, 'does not run on Tuesdays': 152}
tours.latency_live_median_ms: 653.3
tours.latency_first_ms: 862.6
tours.latency_cached_ms: 2.2
tours.invalidation_delay_ms.tour.stream: 205
tours.invalidation_delay_ms.tour.batch: 114
failures.slow_supplier_search_ms: 8006
failures.search_with_supplier_down_ms_median: 348.8
failures.slow_hotel_supplier_search_ms: 8025
booking.declining_30pct.first_supplier_share: 0.562
booking.declining_30pct.with_next_best_share: 0.906
load.tours_100_at_once.supplier_calls: 3
load.tours_100_at_once.latency_ms: {'median': 403.9, 'p95': 411.1, 'max': 414.2}
load.tours_100_cached.latency_ms: {'median': 5.8, 'p95': 8.4, 'max': 10.8}
load.hotels_100_at_once.products: 103
load.hotels_100_at_once.supplier_calls: 3
load.hotels_100_at_once.latency_ms: {'median': 803.4, 'p95': 810.1, 'max': 815.8}
load.hotels_100_cached.latency_ms: {'median': 87.0, 'p95': 105.6, 'max': 111.0}
load.repeated_300.entry_hit_rate: 0.881
load.repeated_300.supplier_calls: 90
load.repeated_300.distinct_questions: 30
load.repeated_300.latency_ms: {'median': 2.8, 'p95': 676.2}
feeds.events_read: 62
feeds.jaipur_hotels_dropped: 7
feeds.jaipur_hotels_kept: 96
```
