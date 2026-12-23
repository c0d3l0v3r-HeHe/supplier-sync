# TBO Voyage: many suppliers, one hotel list

Hotels from several suppliers become one clean list in TBO's database, and a traveller sees each hotel once, with the best offer and the reason for it. Sightseeing tours work the same way. Built for TBO VoyageHack 4.0, "Multi Supplier Optimization".

![Suppliers to database](docs/architecture.png)

![Search and booking](docs/search.png)

## Start

Needs Docker with Compose, about 2 GB of memory and 4 GB of disk.

```bash
cp .env.example .env        # then set TBO_DB_PASSWORD
```
```bash
docker compose up -d --build
```

| Open | What |
|---|---|
| <http://localhost:8830> | **Console**: merge suppliers, decide unsure matches, map a supplier's schema |
| <http://localhost:8840> | **Traveller site**: hotels, sightseeing, before and after |

The database starts with TBO's own catalogue only. In the console, go to **Suppliers** and press **Merge** for A, B and C, and the same under **Sightseeing**. **Before and after** on the traveller site shows what changed. `docker compose down` stops everything, and `down -v` also returns it to the starting data.

## Parts

| Folder | What |
|---|---|
| `ingestor/` | Reads the suppliers' databases, batch APIs and streams, and puts everything on Kafka, keyed by city. Runs the merges |
| `worker/` | Rust. Matches, merges and enriches hotels, and writes them to PostgreSQL. Also removes duplicate photos |
| `search/` | Live prices, cache, ranking, booking, and the traveller site |
| `tours/` | Reads and matches sightseeing tours |
| `console/` | The developer console |
| `common/` | Schema mapping and price reading, shared by the services |
| `databases/` | TBO's PostgreSQL and catalogue, three mock hotel suppliers, three mock tour suppliers |
| `tests/` | Accuracy, failures, outages, live prices, mapping, load, and the comparison with ordinary workers |
| `docs/` | The two diagrams above; `design-history/` has the three designs we compared before building this one |

Each folder's main file explains itself at the top.

## How it works

**Merging.** Kafka has three topics (`supplier.db`, `supplier.batch`, `supplier.stream`), and a city always goes to the same worker. Within a city, hotels that are close together or share a phone, name or address are compared by 12 similarity scores and a random forest. A clear match is linked. If the match is unsure, a person decides in the console. A hotel nobody has yet becomes a new one. TBO's own details are never replaced, only its gaps are filled.

**Prices** are not copied and trusted. A search takes them from Redis, where the suppliers' feeds keep them current, and asks the suppliers for the rest, all at once and for 8 seconds at most. Before a booking the supplier is asked again. If the room is sold out, the next best supplier for the same room is offered.

**Ranking** gives up to 100 points: price 45, the supplier's booking history 20, cancellation 15, paying later 10, a complete listing 10. The page shows the reasons.

**Tours** are the same product only if city, attractions, inclusions, private or shared, access and duration all agree. A tour with lunch is never merged with one without.

## Why this design: compare the engineering, not the milliseconds

How fast something runs on a laptop says little about production, where the machines are bigger. What carries over is how a system behaves when something breaks, when suppliers send bad data, and when it has to grow. These are the points to compare.

An ordinary first version, in Python or Rust, has workers that take messages from a shared queue and write to the database. `tests/simple_workers.py` builds one and gives it the same suppliers: all three databases merged while prices keep changing, about 24,000 rows.

| | Ordinary workers | This system |
|---|---|---|
| Outdated prices after a merge with live changes | 183 to 219 | **0** |
| Rows missing after a worker died | 93 and 99 (two runs) | **0** |
| Hotels created twice | 0 | 0 |

The ordinary workers' mistakes can all be fixed by hand, with version checks, late acknowledgement and locks. This system has them built in, and tested. The language is not the reason: Python with the same design would be just as safe.

### What was tested

| Quality | What we did to it | Result |
|---|---|---|
| **Recoverability**: is anything lost in a crash? | Killed two workers and the ingestor in the middle of a merge, then a third worker | Same hotels, links and 20,214 prices as without the crash |
| **Tolerating downtime** | PostgreSQL, Kafka, the ingestor and a supplier each down for 20 s, with 1,300 to 1,500 changes meanwhile | All caught up by themselves, 0 rows different |
| **Taking over** | One of four workers died | The others had its cities after 11 to 12 s, with nobody doing anything |
| **Availability of search** | Redis down | Prices come straight from the suppliers |
| | A supplier down or hanging | Results from the others, plus its last known prices, marked as old |
| | PostgreSQL and Kafka both down | Hotel search still works in every city tried. Booking is refused, because it could not be recorded |
| **Reliability of data** | A supplier's database cut off halfway | Refused, nothing removed |
| | Half of a supplier's hotels missing | Waits for a person before removing anything |
| | Events late, doubled or in the wrong order | The newest version wins, and deleted hotels do not come back |
| **Reliability of booking** | The same booking sent 20 times at once | One booking |
| | A supplier that does not answer a booking | Marked unknown, and no second room is booked |
| | Suppliers declining 30% of bookings | 64 to 72% got their room from the first supplier alone, 96 to 98% with the next best (92 bookings per run) |
| **Isolation**: do merges disturb live prices? | Three merges at once with 150 changes per second | 95% of live prices saved within 0.3 s |
| **Load on suppliers** | 100 travellers searching one city at once | 3 supplier calls instead of 300 |
| **New suppliers** | A fourth supplier with different names for every field | Works after mapping its schema, without new code: all 1,040 hotels landed where they should |

### How much it takes

`tests/load.py` raised the suppliers' change rate step by step, then stopped the workers for 3 minutes and timed how fast they cleared the backlog.

- The three mock suppliers make at most about 580 changes per second together. At every rate up to that, the workers saved each change as it came, never more than 28 behind.
- Clearing a backlog of 80,000 to 140,000 changes: one worker about 10,500 per second, two about 17,300, four about 30,300, eight about 62,700. Doubling the workers roughly doubled the speed.
- Afterwards TBO matched the suppliers exactly: 22,398 rows compared, 0 different.

Many changes in that backlog are the same prices changing again, which is cheaper than as many different changes, so take these as upper limits. Search and booking under load are not measured yet (`tests/search_load.py` is written, not run).

### What follows from the design, but was not tested

- **Replay:** Kafka keeps every message for 7 days, so a fault in the matching can be repaired by reading them again.
- **Growing:** more workers means fewer cities each, up to one worker per partition (16 now). One very large city stays with one worker.
- **New readers:** another service can read the same topics without touching the workers. The price cache already does.

### What it is not yet

There is one Kafka broker, one PostgreSQL, one Redis, one ingestor and one search service. The system **recovers from** losing any of the first four, and none of our tests lost data, but it is **not highly available**: merging stops while they are down. Production needs three Kafka brokers with replicated topics, a PostgreSQL standby, and two or more search services.

## Accuracy

All suppliers here are simulated, so these numbers show that the method works on this data, not what TBO's real suppliers would give. `python3 tests/evaluate.py` compares with answer keys the system never reads.

| | Precision | Recall | F1 |
|---|---|---|---|
| Hotels (3,164 supplier hotels) | 0.998 | 0.994 | 0.996 |
| Room types | 0.984 | 0.986 | 0.985 |
| Tours (2,017 listings, 939 products) | 0.996 | 1.000 | 0.998 |

No real hotel appeared twice in that run. In a run right after a fresh start, 1 of 1,550 did.

**Filled gaps.** We took details out of TBO's catalogue on purpose (`databases/tbo/make_gaps.py`). Of those at hotels a supplier sells, the merge filled 292 of 351 phone numbers (285 correct) and 205 of 206 star ratings (201 correct), and brought back 4,180 of 5,031 amenities. 372 of 375 hotels without a photo now have one.

**Tours are easier than they look here.** The rules were written knowing how the dataset words things. Real suppliers will use words the rules do not know.

## Tests

```bash
python3 tests/evaluate.py            # accuracy and integrity
python3 tests/live.py                # prices, cache, suppliers and services in trouble, booking
python3 tests/mapping.py             # schema mappings, with a fourth supplier
python3 tests/outages.py             # each part down for 20 s
python3 tests/failures.py --reset    # crashes and bad data; empties TBO's database first
python3 tests/simple_workers.py      # the comparison with ordinary workers
python3 tests/tours.py               # tour matching alone; needs: pip install rapidfuzz
python3 tests/load.py                # how many changes per second the workers keep up with
sh tests/fresh.sh                    # empties everything, starts and merges all
```

## Limits

- Suppliers, prices, photos and booking history are simulated. Every supplier quotes one stay: 15 January 2027, 2 nights, 2 adults. Exchange rates and tax are fixed.
- Bookings go to mock suppliers. Nothing is paid.
- A changed schema mapping applies to new events at once, and to everything else at the supplier's next merge.
- Tours are read as whole lists and do not go through Kafka. Their prices are not checked live.
- The number of Kafka partitions is fixed once the topics exist.
- There is no login. All ports are open to this computer only.

## Data

Attractions: Wikidata (CC0) and © OpenStreetMap contributors, under the [Open Database License](https://www.openstreetmap.org/copyright). Hotels, tours, prices and photos are synthetic; hotel photos are drawings made by our own script.
