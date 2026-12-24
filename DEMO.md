# A five-minute demo

Shows the whole idea in order: TBO's catalogue with its gaps, three suppliers merged into it while a worker is killed, nothing lost, the gaps filled, one clean list for the traveller, and the unsure matches a person decides. Needs Docker with Compose; everything runs on this computer.

## 0. Start empty (about a minute, plus the first build)

```bash
docker compose up -d --build
sh tests/fresh.sh --empty
```

`fresh.sh --empty` returns the system to TBO's own catalogue: no supplier database merged. Open two tabs:

- the console, <http://localhost:8830>
- the traveller site, <http://localhost:8840>

## 1. The problem: TBO's catalogue alone

Traveller site → **Before and after**. It says nothing has been merged yet, and the table shows TBO's catalogue as it is: about 1,100 hotels, almost none with a price, a third without a phone number and a third without a photo. Those gaps were made on purpose (`databases/tbo/make_gaps.py`), so we know the right answers.

Console → **Overview**: TBO's hotels by city. A few dozen supplier listings are already there: the suppliers' live feeds (batch API and stream) start at once and bring in the hotels that change. Their whole databases are not merged yet.

## 2. Merge three suppliers, and kill a worker in the middle

Console → **Suppliers**. The three databases are three mock suppliers, each with its own names, spellings, prices and gaps. Press **Merge** on supplier A. It takes a second or two.

A merge is too quick to kill a worker by hand halfway through, so start B and C from a terminal and kill one of the four workers half a second later:

```bash
curl -X POST localhost:8820/merge/B; curl -X POST localhost:8820/merge/C; sleep 0.5; docker kill supplier-sync-worker-2
```

Nothing has to be done about it. Within about 10 seconds the other three workers take over its cities (Kafka partitions) and carry on from the last change it had saved. Each hotel and the position it was read up to are saved in one PostgreSQL transaction, so no change is lost or saved twice. The **Suppliers** page shows all three merged. Bring the worker back with `docker start supplier-sync-worker-2`; it gets cities again.

## 3. Check that nothing was lost

```bash
python3 tests/evaluate.py
```

It compares TBO's database with answer keys the system never reads. With the worker killed, the result is the same as without: hotel matches F1 0.995, room types 0.986, 25 hotels waiting for a person, and all 10 consistency checks `ok` (no hotel twice, no listing lost, no price without a room). When we ran these steps, the result matched a merge without the kill; the small differences came from the prices and hotels the suppliers changed meanwhile.

## 4. The result: one clean list

Traveller site → **Before and after**. The figures at the top compare TBO alone with TBO after each merge: more hotels with prices, with photos, with a phone number. Under **See it on one hotel**, pick a hotel. The left side shows it the way it was: separate listings in TBO and at each supplier, under slightly different names and addresses. The right side shows the one hotel it became. Blue details were filled in by a supplier; TBO's own details are never replaced.

Traveller site → **Hotels**. Each hotel appears once, with the best offer among the suppliers and the reason it ranks where it does (price, the supplier's booking history, cancellation, paying later, a complete listing). Prices are live: they come from the suppliers' feeds through Redis, and are checked with the supplier again before a booking.

## 5. What the matcher was not sure about

Console → **Unsure matches** (about 25 after the merge). For each one the console shows the supplier's listing and TBO's hotel side by side (name, address, phone, stars), how sure the matcher was and how far apart they are. Press **Same hotel** or **Different hotels**. The decision goes through Kafka to the worker for that city, like any other change, and stays: a later merge does not ask again.

After at least 25 decisions, **Retrain** makes a candidate model from them. **Settings → Matcher model** compares the versions, tests any of them on real hotels (**Test on real data**: OpenStreetMap against Wikidata), and activates one or rolls back; the workers switch between two batches.

## 6. Sightseeing (optional)

Console → **Sightseeing**: merge tour suppliers X, Y and Z (the first, simpler tour matcher). A tour with lunch is never merged with one without. Traveller site → **Sightseeing** shows each tour once.

## 7. Sightseeing pipeline and the mediator (optional)

The second sightseeing side works like the hotels: tour suppliers P, Q and R with rate plans, Kafka, Rust workers, its own console.

```bash
curl -X POST localhost:8822/merge/P; curl -X POST localhost:8822/merge/Q; curl -X POST localhost:8822/merge/R
```

The sightseeing console, <http://localhost:8831>: **Tours** shows each tour once with the suppliers that sell it and their rate plans; **Unsure matches** works as for hotels.

The mediator answers prices for any date and number of travellers, asking the suppliers live:

```bash
curl -s "localhost:8870/offers?kind=tour&city=Goa&date=2027-02-10&adults=2&children=1" | python3 -m json.tool | head -60
```

Each product has every supplier's options and start times in INR, the best offer, and why a row cannot be booked (`does not run on Tue`, `closed on this date`, `only 2 seats left`). Ask the same again: it comes from the cache (`"from_cache"`). The suppliers keep changing their rate plans; a change drops only that tour's cached prices for the dates it covers (`localhost:8870/status`, under `invalidation`).

## 8. Live changes (optional)

The suppliers keep changing prices while all this runs; the batch API and stream feeds on **Suppliers** show them arriving. A price changed at a supplier reaches TBO in about 40 ms (median).

## Back to the start

`sh tests/fresh.sh --empty` again. `docker compose down` stops everything; `docker compose down -v` also deletes the data, the retrained model versions and the list of paired computers.

## The same, by script

`python3 tests/failures.py --reset` does step 2 with two workers and the ingestor killed, then checks that every hotel, link and price is the same as without the crash. [tests/README.md](tests/README.md) explains every test.
