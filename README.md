# TBO Voyage: many suppliers, one hotel list

Hotels from several suppliers become one clean list in TBO's database, and a traveller sees each hotel once, with the best offer and the reason for it. Sightseeing tours work the same way: a second pipeline, with its own console, merges three tour suppliers that have rate plans. A mediator asks the suppliers for prices and seats for any date and number of travellers, and returns one table of offers for hotels and tours. Built for TBO VoyageHack 4.0, "Multi Supplier Optimization".

![Suppliers to database](docs/architecture.png)

![Search and booking](docs/search.png)

How it is built, level by level, as C4 diagrams: [Architecture (C4)](#architecture-c4).

## What it looks like

| | |
|---|---|
| ![One hotel before and after merging](docs/screenshots/one-hotel.png) | ![Hotel search](docs/screenshots/hotel-search.png) |
| **One hotel, before and after.** Four listings of the same hotel became one. TBO had no photo, phone, stars or amenities; they came from supplier A, labelled with their source. | **Hotel search.** Each hotel once, the best offer among the suppliers, and why it ranks where it does. |
| ![Before and after for the whole catalogue](docs/screenshots/before-and-after.png) | ![Unsure matches in the console](docs/screenshots/unsure-matches.png) |
| **The whole catalogue.** After merging A, B and C: hotels with prices 49 → 1,490, with a photo 64% → 97%, with a phone number 67% → 90%. | **Unsure matches.** What the matcher was not sure about waits for a person: Same hotel or Different hotels. After 25 decisions, Retrain learns from them. |

To try it yourself in five minutes, follow [DEMO.md](DEMO.md).

## Start

Needs Docker with Compose, about 2 GB of memory and 4 GB of disk.

```bash
docker compose up -d --build
```

No settings are needed. To change ports or the database password, copy `.env.example` to `.env` and edit it; the tests read the same file.

**Your own PostgreSQL** instead of the bundled one: in the console, Settings → Database → **Save & connect** with **Use for the whole system**. Every service starts again on it within seconds; an empty database gets TBO's schema and catalogue first, then you merge the suppliers. Or set `TBO_DATABASE_URL` in `.env`. Local and network PostgreSQL only, without TLS ([databases/tbo/README.md](databases/tbo/README.md#your-own-postgresql-for-the-whole-system); diagram: [docs/c4/9-own-database.png](docs/c4/9-own-database.png)).

| Open | What |
|---|---|
| <http://localhost:8830> | **Console**: merge suppliers, decide unsure matches, map a supplier's schema |
| <http://localhost:8831> | **Sightseeing console**: tour suppliers P, Q and R, their rate plans, unsure tour matches, tour model versions |
| <http://localhost:8840> | **Traveller site**: hotels, sightseeing, before and after |
| <http://localhost:8870/offers?kind=tour&city=Goa&date=2027-02-10&adults=2> | **Mediator** (an API): prices and seats from the suppliers, for hotels and tours |

The database starts with TBO's own catalogue only. In the console, go to **Suppliers** and press **Merge** for A, B and C, and the same under **Sightseeing**. **Before and after** on the traveller site shows what changed. In the sightseeing console, press **Merge** for P, Q and R under **Suppliers**. Both consoles run at the same time.

Every port is open to this computer only. Each can be changed in `.env`:

| Port | Service | `.env` |
|---|---|---|
| 8830 | Console | `CONSOLE_PORT` |
| 8831 | Sightseeing console | `SIGHTSEEING_CONSOLE_PORT` |
| 8840 | Traveller site and its API | `SEARCH_PORT` |
| 8870 | Mediator | `MEDIATOR_PORT` |
| 8820 | Ingestor (hotels) | `INGESTOR_PORT` |
| 8822 | Sightseeing ingestor | `SIGHTSEEING_INGESTOR_PORT` |
| 8850 | Tours (tour suppliers X, Y, Z) | `TOURS_PORT` |
| 8860 | Trainer (hotel model) | `TRAINER_PORT` |
| 8862 | Sightseeing trainer (tour model) | `SIGHTSEEING_TRAINER_PORT` |
| 8201-8203 | Hotel suppliers A, B, C | `SUPPLIER1_PORT` ... |
| 8211-8213 | Sightseeing suppliers P, Q, R | `SIGHTSEEING_SUPPLIER_P_PORT` ... |
| 5434 | PostgreSQL (TBO's database) | `TBO_DB_PORT` |
| 29092 | Kafka, for other computers | fixed in `docker-compose.yml` |

`docker compose down` stops everything, and `down -v` also returns it to the starting data.

The hotel matcher's model has versions. Version 1 comes with the workers. After at least 25 decisions under **Unsure matches**, **Retrain** there makes a candidate; **Settings → Matcher model** compares the versions, tests any of them on real hotels (OpenStreetMap ↔ Wikidata), and activates one or rolls back. The workers switch between two batches.

### Workers on other computers

Other computers on the same local network can run workers too. Kafka stays on this computer; the other computer needs only Docker (Docker Desktop on Windows) and a small node agent. Every connection goes out from the other computer, so it needs no open port and no firewall rule.

1. Here: `sh node-agent/remote.sh on`. It opens Kafka, TBO's database, the trainer and the console's agent port (8880, not its pages) to the local network, and prints a firewall rule that admits only that network.
2. There: run the install command shown in **Settings → Computers** (PowerShell on Windows: `irm http://<this computer>:8860/install.ps1 | iex`). The agent calls this computer every 3 s and shows a 6-digit code at <http://localhost:8871> on that computer.
3. Here: the computer appears under **Settings → Computers → Waiting to be added**. Type its code and click **Add**. It downloads the worker image; then set how many workers it runs.

Tried with a Windows laptop on home Wi-Fi: it paired, downloaded the image and its 4 workers shared the cities with the 4 here, with identical results. On Wi-Fi it saved changes more slowly than the workers here; [tests/two_computers/](tests/two_computers/Analysis.md) has the numbers and the estimates for a wired network.

The other computer's owner sets, on its own page, how many cores, which cores, threads per worker, memory and workers the main computer may use, and can pause. Kafka moves cities (partitions) to and from its workers within seconds; at most 16 workers in all have work. Details, Windows notes and limits: [node-agent/README.md](node-agent/README.md). `sh node-agent/remote.sh off` closes it again.

## Architecture (C4)

The system from the outside in, in the four C4 levels: who uses it, the services it runs, the parts of the Rust worker, and the code path of one batch and one hotel. The diagrams are drawn by [docs/make_c4.py](docs/make_c4.py); all of them, with the views that cut across the levels, are in [docs/c4](docs/c4/README.md).

### Level 1 · System context

![C4 level 1: system context](docs/c4/1-context.png)

- **People.** A traveller searches hotels and tours and sees live prices. TBO operations merges suppliers, decides unsure matches and changes settings in the console. A seller of tours asks for offers and books through the mediator.
- **Outside systems**, all simulated here. Hotel suppliers A, B and C send feeds, quote rates and take bookings. Tour suppliers X, Y and Z send tour lists. Sightseeing suppliers P, Q and R send feeds, quote and take bookings.
- **PostgreSQL** holds TBO's catalogue: the bundled one, or your own, given as a URL.

### Level 2 · Containers

![C4 level 2: containers](docs/c4/2-containers.png)

Every box is a service in `docker-compose.yml`.

| Container | Technology | Job |
|---|---|---|
| Console | Python | The operator's pages: merges, unsure matches, schema mapping, model versions, other computers, settings. Starts merges through the ingestor |
| Ingestor | Python | The only producer. Reads every hotel supplier's database dump, batch API and stream, finds the TBO city, and puts each change on Kafka, keyed by city |
| Kafka | one broker | 3 topics × 16 partitions; port 29092 for workers on other computers |
| Sync workers (×N) | Rust, rdkafka | Read Kafka, match and merge hotels, and save them to PostgreSQL together with their Kafka offsets |
| Photo enricher | Rust, the workers' image | Downloads hotel photos and drops copies |
| Trainer | Python, scikit-learn | Retrains the hotel model from review decisions; serves the model versions, and the install for other computers |
| Models volume | files | `hotel_model_v<N>.json`, read by the workers |
| Search | Python | The traveller site and its API: live prices, ranking, booking |
| Redis | | Live prices, kept current from Kafka by the search service |
| Mediator | Python, :8870 | One virtual schema of prices and availability for hotels and tours; asks the suppliers live |
| Tours | Python | Tour suppliers X, Y and Z: whole lists, matched without Kafka |
| Sightseeing | Python and Rust | Its own ingestor, Rust tour workers, trainer and console (:8831) for P, Q and R (diagram 8) |
| DB setup | tbo-init | Gives an empty database TBO's schema and catalogue |
| Database URL | file | `/config/database.url`, written by the console; every service restarts on it (diagram 9) |
| PostgreSQL | | Schemas `tbo`, `sightseeing` and `mediator` |

On another computer of the same network, a node agent (Python) calls the main computer on port 8880, downloads the worker image from the trainer and starts remote workers. They read Kafka on 29092 and write PostgreSQL on 5434. Every connection starts on the other computer, and its owner sets the limits.

### Level 2, zoomed in · Feeds → Kafka → workers

![C4 level 2, zoomed in: feeds, Kafka and workers](docs/c4/2b-kafka-pipeline.png)

- Supplier A sends a database dump and a batch API, B a dump and a stream, C all three.
- Inside the ingestor, feed readers read the batch APIs and the streams, and dump jobs check each dump before anything is sent. The router finds the city (the city the hotel names comes first) and its partition. The saver sends each feed's changes to Kafka in order and saves the feed's position only after Kafka has them; it reads 4 groups ahead by default (1 to 8 in Settings).
- Kafka has `supplier.db` (dumps), `supplier.batch` (pulled) and `supplier.stream` (live), 16 partitions each. The key is the city, and a city has the same partition number in all three topics, so one worker owns a city everywhere.
- The `sync-workers` group shares the partitions: with 4 workers, each has 4 partitions and runs 4 threads. Workers on other computers join the same group. The search service reads the price changes in its own group, `price-cache`.

### Level 3 · Components of the Rust worker

![C4 level 3: components of the Rust worker](docs/c4/3-worker-components.png)

| Component | File | Job |
|---|---|---|
| Consumer loop | `main.rs` | Polls Kafka, up to 4,000 messages or 50 ms per batch; every 2 s, checks whether another model version is active |
| Thread pool | `main.rs` | 4 threads, one partition each at a time |
| Partition runner | `main.rs` | Skips offsets already saved; retries |
| Partition state | `state.rs` | The partition's cities, in memory |
| Matcher | `matching.rs` | Blocking, 12 similarity features, random forest |
| Converter | `convert.rs` | Rooms, prices and amenities into TBO's form |
| Store | `store.rs` | One transaction for the data and the Kafka offsets |
| Photo enricher | `photos.rs` | Runs in its own container |

The model is version 1, built in (300 trees), or a file from `/models` or `MODELS_URL`; a new version is swapped in between batches. In PostgreSQL the worker writes TBO's tables and `partition_state` (each partition's saved offsets and its owner's epoch), and reads `model_activation`.

### Level 4 · Code

**One batch through a worker** (`main.rs`, `store.rs`):

![C4 level 4: one batch through a worker](docs/c4/4a-worker-batch.png)

1. **Poll** up to 4,000 messages or 50 ms.
2. **Group** them by partition: stream before batch before dumps.
3. **Share out** the partitions over 4 threads, the biggest batch first.
4. **Load** a partition the worker has just been given from PostgreSQL. Taking it raises its epoch, so the previous owner can no longer save.
5. **Apply** each message, skipping offsets below the saved one.
6. **Save** the data and the offsets in one transaction.
7. **Commit** to Kafka, asynchronously; Kafka's own offsets only feed the lag figures.

When something fails: a rebalance drops the memory and polls again; a message that cannot be read goes to `dead_event` and the batch goes on; if the epoch moved, the worker reloads and retries; a database error waits 1 s and retries. A crash before the commit writes nothing, and Kafka sends the messages again. After the commit, the saved offsets make the worker skip them. A stale owner's save is refused by the epoch check.

**One hotel listing** (`state.rs`, `matching.rs`, `convert.rs`), in memory on one thread and saved at the end:

![C4 level 4: one hotel listing](docs/c4/4b-worker-matching.png)

1. **Apply** the event: upsert, delete, rate, dump_end, decision or move_out.
2. **Version check**: skip it if it is not newer than what the worker has.
3. **Prepare**: normalise the name and address, and build trigrams.
4. **Block**: candidates from a 2 km grid and from shared words and keys. A word or key that more than min(2% of the city, 50) hotels share is no hint.
5. **Score** each candidate: 12 features, a random forest of 300 trees.
6. **Decide**: below `t_low` is no match. The best candidate is linked if it is at or above `t_high` and more than 0.05 ahead of the second. Otherwise a person decides it under Unsure matches. With no candidate, the listing becomes a new hotel.
7. **Map rooms** onto the hotel's room types, **enrich** TBO's gaps (never its own details), and **save**.

At the end of a dump (`dump_end`), **settle** regroups the city, the best pairs first.

### Views across the levels

| View | Diagram | Shows |
|---|---|---|
| Dependencies | [5-dependencies.png](docs/c4/5-dependencies.png) | Which service depends on which (HTTP, Kafka, SQL), start-up order, and what nothing depends on |
| Model versions | [6-model-loop.png](docs/c4/6-model-loop.png) | Review decisions → retrain → candidate → a person activates → workers switch between batches; roll back |
| Other computers | [7-remote-workers.png](docs/c4/7-remote-workers.png) | Install the agent, it calls the main computer, pair with a code, it downloads the image, the owner's limits |
| Sightseeing and mediator | [8-sightseeing-mediator.png](docs/c4/8-sightseeing-mediator.png) | Tour suppliers P, Q, R → sightseeing ingestor → `tour.*` topics → Rust tour workers → schema `sightseeing`; the mediator asking hotel and tour suppliers live, cached in Redis database 1 and invalidated from Kafka |
| Your own database | [9-own-database.png](docs/c4/9-own-database.png) | The PostgreSQL URL from the console's Settings or `TBO_DATABASE_URL` in `.env`; tbo-init sets an empty database up; every service moves to it within seconds |

## Parts

| Folder | What |
|---|---|
| `ingestor/` | Reads the suppliers' databases, batch APIs and streams, and puts everything on Kafka, keyed by city. Runs the merges |
| `worker/` | Rust. Matches, merges and enriches hotels, and writes them to PostgreSQL. Also removes duplicate photos. `worker bulk-merge` merges whole dumps in one process, without Kafka, for comparison |
| `search/` | Live prices, cache, ranking, booking, and the traveller site |
| `tours/` | Reads and matches sightseeing tours of suppliers X, Y and Z (whole lists, no Kafka) |
| `sightseeing/` | The hotel pipeline's design for tours: suppliers P, Q and R with rate plans, an ingestor, Rust tour workers, a tour model trainer and the sightseeing console. [sightseeing/README.md](sightseeing/README.md); what a seller of tours needs: [CONTRACT.md](sightseeing/CONTRACT.md) |
| `mediator/` | One virtual table of prices and availability (`Offer`) over all suppliers: a wrapper per kind of supplier, a query planner, a cache in Redis that Kafka events invalidate, booking with the next best supplier. [mediator/README.md](mediator/README.md) |
| `console/` | The developer console |
| `trainer/` | Retrains the hotel model from people's review decisions, as a candidate; versions, activate, roll back, test on real hotels. Features come from the Rust worker (`worker features`), so there is one implementation |
| `node-agent/` | Runs workers on another computer of the local network: the agent and its own page (limits, pause), the install commands, `remote.sh` to open this computer to the network |
| `common/` | Schema mapping and price reading, shared by the services |
| `databases/` | TBO's PostgreSQL and catalogue, three mock hotel suppliers, two sets of three mock tour suppliers (X, Y, Z and, with rate plans, P, Q, R); `real/` has real hotels and attractions from OpenStreetMap and Wikidata, with their licences |
| `tests/` | Accuracy, failures, outages, live prices, schema mapping, search load, the comparison with ordinary workers; scaling and accuracy of whole-database merges, the batch API and the stream; the sightseeing pipeline, the mediator, and all of them together; and the testing plan |
| `docs/` | The two diagrams above; `c4/` has the C4 diagrams (context, containers, Kafka, the Rust worker's components and code, the retrain loop, workers on other computers, sightseeing and the mediator, your own database); `design-history/` has the three designs we compared before building this one |

Each folder's main file explains itself at the top.

## How it works

**Merging.** Kafka has three topics (`supplier.db`, `supplier.batch`, `supplier.stream`), and a city always goes to the same worker. Within a city, hotels that are close together or share a phone, name or address are compared by 12 similarity scores and a random forest. A word or key that more than 2% of the city, or more than 50 hotels, share is no hint, so a large city does not compare every hotel with every other. A clear match is linked. If the match is unsure, a person decides in the console. A hotel nobody has yet becomes a new one. TBO's own details are never replaced, only its gaps are filled.

**Cities.** A hotel goes to the city it names, or to a city that has that name as an alias. A different name joins a city within 40 km only if it is a close spelling of it ("Bengluru"); otherwise it becomes a new city, and the ingestor's log suggests an alias. A hotel without a city name goes to the nearest city within 40 km.

**Reading feeds.** The ingestor sends each feed's changes to Kafka in order, and saves the feed's position only after Kafka has every earlier change. While one group is being saved it already reads the next; how far ahead is **Settings → Reading suppliers' feeds** (1 to 8, 4 by default).

**Prices** are not copied and trusted. A search takes them from Redis, where the suppliers' feeds keep them current, and asks the suppliers for the rest, all at once and for 8 seconds at most. Before a booking the supplier is asked again. If the room is sold out, the next best supplier for the same room is offered.

**Ranking** gives up to 100 points: price 45, the supplier's booking history 20, cancellation 15, paying later 10, a complete listing 10. The page shows the reasons.

**Tours** are the same product only if city, attractions, inclusions, private or shared, access and duration all agree. A tour with lunch is never merged with one without.

**The sightseeing pipeline** does for tours what the hotel side does: P, Q and R send whole databases, batches and streams; the sightseeing ingestor puts them on Kafka (`tour.db`, `tour.batch`, `tour.stream`, keyed by city); Rust workers apply the same hard rules, score the other pairs with a random forest, and save tours, products, rate plans and Kafka offsets in one transaction (schema `sightseeing`). Rate plans are kept as the suppliers send them, one row per date range. The diagram: [docs/c4/8-sightseeing-mediator.png](docs/c4/8-sightseeing-mediator.png).

**The mediator** keeps no prices of its own. A question (hotels or tours, a city or products, date, travellers) goes to every supplier of those products at once through that supplier's wrapper, for 8 s at most, and the answers come back as rows of one table, in INR, with the best offer per product. A supplier that is late or down gets its last known prices, marked as old. Answers are cached in Redis (database 1) per product, supplier and question; a rate plan change on Kafka drops only that product's entries for its dates, and a booking drops that day. The hotel suppliers quote one stay only, so hotel questions are for that stay. The traveller site does not use the mediator yet.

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

### What follows from the design, but was not tested

- **Replay:** Kafka keeps every message for 7 days, so a fault in the matching can be repaired by reading them again.
- **Growing:** more workers, on this computer or on others, means fewer cities each, up to one worker per partition (16 now). One very large city stays with one worker.
- **New readers:** another service can read the same topics without touching the workers. The price cache already does.

### What it is not yet

There is one Kafka broker, one PostgreSQL, one Redis, one ingestor and one search service. The system **recovers from** losing any of the first four, and none of our tests lost data, but it is **not highly available**: merging stops while they are down. Production needs three Kafka brokers with replicated topics, a PostgreSQL standby, two or more ingestors (this one needs a code change: a lock or feed ownership) and two or more search services. What each part needs, what it would cost on this laptop and on servers, and how it maps to Kubernetes: [docs/production.md](docs/production.md).

## Accuracy

All suppliers here are simulated. `python3 tests/evaluate.py` compares with answer keys the system never reads. Model C (version 1), after the large-city fix:

| | Precision | Recall | F1 |
|---|---|---|---|
| Hotels | 0.9985 | 0.9909 | 0.9947 |
| Room types | 0.9852 | 0.9866 | 0.9859 |
| Tours (2,017 listings, 939 products) | 0.9957 | 1.0000 | 0.9979 |

Hotels TBO already had were linked to the right one for 100.0% (supplier A), 99.4% (B) and 98.7% (C); 25 waited for a person. All 10 consistency checks passed.

**Real hotels.** 2,450 hotels from Wikidata matched against 11,137 from OpenStreetMap, with the OpenStreetMap `wikidata=` tags as the answer key (`databases/real/`, the console's "Test on real data"):

| | Previous model | Model C |
|---|---|---|
| Linked to the right hotel automatically | 21% | 80.0% (1,959) |
| Wrong links | 1 | 8 (precision of its own links 0.996) |
| Sent to a person | 66% | 15.1% (the true hotel in the top 3 for 353 of 369) |
| Missed | 13% | 4.7% |
| Pairwise F1 | 0.35 | 0.88 |

The previous model scored an empty address as "completely different", and real suppliers often send none. Model C treats it as unknown and was trained with gaps. It was trained on simulated data only; the real hotels are only used to test it.

**Filled gaps.** We took details out of TBO's catalogue on purpose (`databases/tbo/make_gaps.py`). Of those at hotels a supplier sells, the merge filled 285 of 347 phone numbers (277 correct) and 197 of 199 star ratings (193 correct), and brought back 4,052 of 4,955 amenities (4,052 of the 4,061 it added are correct). 371 of 373 hotels without a photo now have one.

## Speed and scale

Measured on one laptop (Intel i7-12650H, 16 threads, 30 GB), everything in Docker. The numbers belong to that machine. Details, figures and how to re-run: each suite's Results.md.

| What | Result |
|---|---|
| Whole-database merge ([whole_db_merge](tests/whole_db_merge/Results.md)) | 6 suppliers: 16.9 s with 1 worker, 5.6 s with 4. Each worker runs 4 threads, so more than 4 workers do not help on one laptop. Merge order, merging twice and 100 changed hotels give exactly the expected catalogue |
| One large city | 10,000 hotels per supplier in one city: 56 s (estimated 3.4 hours before the fix), same matches. 1,000: 4.0 s (was 40 s) |
| Pipeline vs one program | A single program with the same Rust code is about 2× faster on a one-off full merge, with identical matches. The pipeline pays that for live changes during merges, crash safety and more than one computer |
| Batch API ([batch_api](tests/batch_api/Results.md)) | 100,000 waiting changes cleared in 3.4 s (29,400 changes/s) with 4 workers; 16 workers keep up with 16,000 changes/s arriving all the time. Correct value by value after every measurement (15 of 15). The single ingestor (47,500 changes/s on one core, while the workers can save 58,000) is the limit for larger backlogs |
| Stream ([stream](tests/stream/Results.md)) | Median 37 to 47 ms from a change at the supplier to TBO, from 50 to 1,000 changes/s. Keeps up with 8,000 changes/s from one supplier (median 107 ms); at 16,000/s it falls behind. Dropped connections and an ingestor restart: nothing lost or doubled. A change sent by batch and stream is saved once. TBO equal to the supplier after all 36 measurements |
| Two computers ([two_computers](tests/two_computers/Results.md)) | Identical results with workers on two laptops. On home Wi-Fi the second laptop takes load off the first (10 to 4.5 busy cores) but is not faster: the Wi-Fi carries about 6,600-9,400 changes/s. Expected on a wired network: [Analysis.md](tests/two_computers/Analysis.md) |

The large-city, batch API and stream rows were measured with the current worker, after the large-city fix. The whole-database scaling row was measured just before it; with the fix, the same suppliers give identical matches, and its times have not been measured again. The two-computer row comes from its own run, on home Wi-Fi.

## Tests

How each test works: [tests/README.md](tests/README.md). What is still to be tested: [tests/testing_plan.md](tests/testing_plan.md).

```bash
python3 tests/evaluate.py            # accuracy and integrity
python3 tests/whole_db_merge/run_all.py   # whole-database merges: scaling, large cities, accuracy (about 30-45 min)
python3 tests/batch_api/run_all.py   # the batch API: ceilings, scaling, most it keeps up with, mix (about 30-45 min)
python3 tests/stream/run_all.py      # the stream: delay per change, scaling, bursts, reconnects (about 30-45 min)
python3 tests/live.py                # prices, cache, suppliers and services in trouble, booking
python3 tests/supplier_schema_mapping.py   # saved schema mappings, and a fourth supplier with other field names
python3 tests/outages.py             # each part down for 20 s
python3 tests/failures.py --reset    # crashes and bad data; empties TBO's database first
python3 tests/simple_workers.py      # the comparison with ordinary workers
python3 tests/tours.py               # tour matching alone
python3 tests/sightseeing/evaluate.py --compare   # the sightseeing pipeline: accuracy, integrity, TBO equal to each supplier
python3 tests/integration/tours_real.py   # the mediator on the real tour suppliers and their changes
python3 tests/integration/mediator_stubs.py   # the mediator's own tests on the whole system
sh tests/fresh.sh                    # empties everything, starts and merges all
sh tests/fresh.sh --empty            # empties everything and starts; TBO's own catalogue only, nothing merged
```

## Limits

- Suppliers, prices, photos and booking history are simulated. Every supplier quotes one stay: 15 January 2027, 2 nights, 2 adults. Exchange rates and tax are fixed.
- Bookings go to mock suppliers. Nothing is paid.
- A changed schema mapping applies to new events at once, and to everything else at the supplier's next merge.
- The first tour matcher (`tours/`, suppliers X, Y and Z) reads whole lists, without Kafka, and does not check prices live. The sightseeing pipeline (P, Q and R) goes through Kafka, and the mediator asks its suppliers live. Their rate plans cover 2027.
- The traveller site does not use the sightseeing pipeline or the mediator yet. The mediator is an API only.
- The mediator is one process: questions in flight are shared within it, not between two of them.
- The number of Kafka partitions is fixed once the topics exist.
- There is no login. All ports are open to this computer only, unless `node-agent/remote.sh on` opens Kafka, TBO's database, the trainer and the console's agent port to the local network. Kafka and the trainer have no password, and while it is on anyone on that network can reach the trainer's controls (train, activate, roll back), so do that only on a trusted network and switch it off afterwards.
- Workers on other computers save every change over the network: on home Wi-Fi they were slower than the workers here ([tests/two_computers/Analysis.md](tests/two_computers/Analysis.md)).
- A supplier that names a suburb as its city ("Andheri") gets a city of its own until someone adds the name as an alias. Hotels in different cities are never compared.
- There is one ingestor process, and it uses one core; very large batch backlogs are limited by it.
- `docker compose down -v` also removes retrained model versions and the list of paired computers.

## Data

Attractions, and the real hotels used for testing (`databases/real/`): Wikidata (CC0) and © OpenStreetMap contributors, under the [Open Database License](https://www.openstreetmap.org/copyright). Hotels, tours, prices and photos are synthetic; hotel photos are drawings made by our own script.

## Licence

The code is under the MIT licence ([LICENSE](LICENSE)). The OpenStreetMap and Wikidata data keeps its own licences, above.
