# Testing plan

What is tested already, how, and what is still to be tested. Tick a box when its result is in `tests/results/` and in the README.

All suppliers are simulated. Every number belongs to the machine it ran on (so far: one laptop, 16 cores, 30 GB), so the useful part of a result is how it changes as the load grows, and whether the data stays correct.

## Rules for every new test

- [ ] Start from a known state: `sh tests/fresh.sh` (empties everything, starts, merges all suppliers).
- [ ] Fixed random seeds, written into the result, so a run can be repeated.
- [ ] Each point run 3 times; report the median and the spread.
- [ ] Correctness checked after every run, not only speed: `evaluate.py` and "TBO equals the suppliers" (see below).
- [ ] A time limit: at most 5 minutes per point. The ranges below are chosen so that no section runs for hours.
- [ ] Results saved as JSON in `tests/results/`, with the machine, the settings and the seed.

### Strong and weak scaling

- **Strong scaling:** the work stays the same (for example one backlog of 100,000 changes, or the same three dumps), and the number of workers grows: 1, 2, 4, 8, 16. Ideal: twice the workers, half the time.
- **Weak scaling:** the work grows with the workers (for example 300 changes per second per worker, or one supplier per worker). Ideal: the time, or how far behind the workers are, stays flat.
- 16 is the upper limit: Kafka has 16 partitions, and one partition is read by one worker.

## Already done

| Test | What it checks | Result |
|---|---|---|
| `evaluate.py` | Accuracy of the merge against answer keys, and 10 integrity checks | Hotels F1 0.996, room types 0.985, tours 0.998; 0–1 duplicates; all checks pass |
| `failures.py --reset` | Crashes in the middle of a merge, bad dumps, events in awkward order | 20 of 20 |
| `outages.py` | Each part of the system down for 20 s while changes keep coming | 7 of 7 |
| `supplier_schema_mapping.py` | Saved schema mappings, and a fourth supplier with other field names | 9 of 9 |
| `simple_workers.py` | Ordinary workers on the same data, for comparison | Ordinary: 183–219 outdated prices, 93–99 rows lost when a worker died. Ours: 0 and 0 |
| `live.py` | Live prices and booking (the virtual side; kept for section 5) | 21 of 21 |
| `tours.py` | Tour matching alone | 2,017 of 2,017 |
| `fresh.sh` | Not a test: loads the system fresh, used before every test | |

Helpers: `fake_supplier.py` (a supplier that misbehaves on request) and `foreign_supplier.py` (supplier B's hotels under other ids and field names). `truth/` holds the answer keys.

### How `evaluate.py` works

1. **Answer keys.** `truth/` says which real hotel ("property") every TBO catalogue hotel and every supplier listing is, which real room type every supplier room is, and which tour product every tour listing is. They come from the data generator. The system never reads them.
2. **Hotels: pairwise precision and recall.** Every TBO catalogue hotel and every supplier listing is an item. Two items are a *pair* when they ended up in the same TBO hotel (predicted) or are the same real hotel (true).
   - Precision = correct pairs / predicted pairs.
   - Recall = correct pairs / true pairs.
   - A listing still waiting for a person counts as a hotel of its own. That lowers recall, never precision.
3. **Per supplier.** For hotels TBO already had: how many of each supplier's listings were linked to the right TBO hotel.
4. **Duplicates.** Real hotels that ended up as more than one TBO hotel.
5. **Room types and tours.** The same pairwise method.
6. **Gaps.** `make_gaps.py` took phones, stars, photos and amenities out of TBO's catalogue. The full catalogue is in `truth/tbo_catalogue_full/`. This step counts how many of those gaps the merge filled, and how many filled values are the true one.
7. **Integrity.** 10 SQL checks: one supplier twice in one hotel, deleted hotels still linked, rooms mapped to another hotel's room type, prices not converted, and others. If any fails, the script exits with an error.

Weak points to fix:
- [ ] **Bigger groups count more.** Pairwise scores weigh a hotel sold by four suppliers (6 pairs) more than one sold by two (1 pair). Also report the share of listings linked exactly right, which weighs every listing the same.
- [ ] **Unmapped rooms are left out of the room type score.** That can make recall look better. The integrity check "linked hotels with unmapped rooms" partly covers it; count them in the score instead.
- [ ] **Listings missing from the answer key are skipped without a word.** For example, new hotels the simulator adds later. Print how many.
- [ ] **The data is our own.** Accuracy on data we generated proves less than accuracy on real data (see 1.2).

### How `failures.py` kills things

It is **not random**: the timing is fixed, so every run does the same thing.

1. **Baseline.** Merge A, B and C with the suppliers paused, and take a snapshot: which listings are in which TBO hotel, which wait for a person, and every price with its version.
2. **Crash run.** Delete the database, Kafka and the ingestor's files, and start again.
   - 0.25 s after the three merges start: `docker kill` (immediate, like pulling the plug) the ingestor and 2 of the 4 workers.
   - Restart the ingestor and one worker. 1.5 s later, kill a third worker, then restart both.
   - The test checks that the kill really landed in the middle: last run, 2,733 of 3,127 hotels were saved at that moment.
3. **Compare.** The result after the crashes must equal the baseline: same groups, same waiting listings, same prices, nothing damaged.
4. **Bad dumps** from `fake_supplier.py`:
   - cut off halfway: refused
   - half the hotels missing: waits for a person
   - 10 missing from a complete dump: exactly those 10 removed
   - the complete dump again: they come back
5. **Events in awkward order** from a test supplier:
   - a price before its hotel
   - "Bangalore" for Bengaluru
   - an older price after a newer one
   - a hotel moving city
   - late events after a delete
   - a message that is not JSON
6. **Merges during live changes.** Three merges at once while each supplier makes 50 changes per second. B's prices must still reach TBO within 2 s, and TBO must end equal to the suppliers.

To make it stronger:
- [ ] Kill at random moments: a seeded random time and a random set of containers, repeated 10 times.
- [ ] Kill during each input type (dump, batch, stream), not only during a dump.
- [ ] Cut the network instead of killing (`docker network disconnect`), and kill everything at once (power cut).

### How `outages.py` works

1. Merge A, B and C, then let each supplier make 20 changes per second.
2. One after another, take down PostgreSQL, Kafka, the ingestor and supplier B with `docker compose kill`. Each stays down for 20 s, then is started again.
   - While B is down, it checks that A's changes still arrive.
3. After each one: pause the suppliers and wait until everything has caught up. Then download every supplier's whole database and compare it with TBO, version by version, for every listing and price. 0 different means nothing was lost or doubled. Plus the integrity checks.
4. Kill the worker that owns partition 0. Time until the other workers own its partitions (11–12 s; this is Kafka's session timeout), then compare as above.

To make it stronger:
- [ ] The comparison looks at versions only. Also compare the values (price, availability).
- [ ] One fixed order and one 20 s outage. Also try longer outages (5 minutes) and two parts down at once.
- [ ] The output says "cities" where it means partitions; fix the wording.

## 1  Full database merge: scaling and accuracy

Scaling:
- [ ] **Strong.** The same dumps (3 suppliers, then 6) with 1, 2, 4, 8, 16 workers. Measure merge time, hotels per second, and F1 (which must not change with the number of workers).
- [ ] **Weak.** One supplier per worker: 1/1, 2/2, 4/4, 8/8. Needs generated suppliers (see "Additional suppliers").
- [ ] **Dump size.** 1,000, 10,000 and 100,000 hotels per supplier. Does the time grow in a straight line?
- [ ] **One very large city.** For example 20,000 hotels in one city. One city is handled by one worker, so this is the weak spot of the design; show it honestly.

Accuracy:
- [ ] Any order gives the same result: A→B→C, C→B→A, all six orders, and all at once.
- [ ] Merging the same dump twice changes nothing: 0 rows changed, no new hotels.
- [ ] Re-merging after 100 hotels changed at a supplier changes exactly those 100.
- [ ] Accuracy on real data: the OpenStreetMap ↔ Wikidata hotels (2,515 links made by volunteers).
- [ ] Compared with simpler matchers: exact name, and fuzzy name only. Same data, same metrics.
- [ ] Errors broken down by cause: same chain in one city, no coordinates, spelling, city in the name.
- [ ] A person's decisions on unsure matches survive a re-merge.

## 2  Batch API: scaling and accuracy

- [ ] **Strong.** One fixed backlog of 100,000 changes pulled from the batch API, 1–16 workers: time to clear it.
- [ ] **Weak.** A fixed number of changes per second per worker (for example 300), with workers 1–16. Measure how far behind the workers are (seconds and changes), and whether it stays flat.
- [ ] **Most it keeps up with.** Raise the rate until the delay keeps growing.
- [ ] **Correct.** Afterwards TBO equals every supplier, values included.
- [ ] **The mix.** All prices; the normal 80% prices / 20% hotels; 50/50. Hotel changes need matching and cost more.
- [ ] **A faster mock supplier first.** Each mock supplier makes at most about 480 changes per second (its own SQLite database), so above that we would measure the mock. Plan: a load supplier that serves pre-made events from memory at a set rate.

## 3  Stream: scaling and accuracy

- [ ] The same as the batch API, with the stream.
- [ ] Time from a change at the supplier to it being saved in TBO, for every change: median, 95%, worst.
- [ ] Nothing lost or doubled when the stream connection breaks and reconnects.
- [ ] A supplier that sends both batch and stream (C): every change is saved once.

## 4  All together

- [ ] Merges, batch and stream from all suppliers at the same time, at a rate from sections 2 and 3.
- [ ] The same, plus random kills from the failure tests.
- [ ] Afterwards: `evaluate.py`, and TBO equal to the suppliers.

## 5  Live prices and availability (the virtual side)

`live.py` (correctness) stays as it is. Load uses `search_load.py` and `loadgen.py`, which are written but have never finished a run.

- [ ] **Cache full.** 1, 10, 25, 50, 100, 200, 400 travellers searching at once: searches per second, response times (median, 95%, 99%), supplier calls.
- [ ] **Cache empty.** 16, 160, 800, 1,600 searches at the same moment. Identical questions must reach each supplier only once.
- [ ] **No Redis.** Every search asks the suppliers. This is what the cache saves.
- [ ] **Feeds flat out while travellers search.** Does Redis keep up, and how old can a shown price get?
- [ ] **Bookings under load.** Price check and booking times; no double bookings.
- [ ] **Correct prices.** The price shown equals the supplier's price at that moment. Sample 1,000 and compare.
- [ ] **Strong and weak scaling of the search service.** It runs as one process today. Two or more need a load balancer in front; add that first.
- [ ] **More suppliers.** With 3, 6 and 12 suppliers, how do response times grow?

## 6  Suppliers with other schemas

`supplier_schema_mapping.py` covers one fourth supplier, with every field renamed.

- [ ] More shapes: nested fields, prices per night instead of per stay, another currency, missing fields, two fields joined into one (for example "address, city").
- [ ] How often Auto-map suggests the right mapping on its own, field by field.
- [ ] A mapping changed while the supplier is live: new events use it at once, and old records after the next merge (as the README says).

## 7  Console

Only the Merge buttons have been clicked in a browser so far.

- [ ] Confirm a removal from the console.
- [ ] Decide an unsure match from the console, and check it in the database.
- [ ] Map a supplier's schema from the console.
- [ ] Cancel a merge from the console.

## Open question: the randomness of additional suppliers

Sections 1, 2 and 5 need more suppliers than A, B and C. To decide before building them:

- **Where they come from.** Either copies of A, B and C under new ids (easy, but the same noise again), or new suppliers drawn from the true hotel list (more realistic, more work).
- **Which hotels each sells.** How much each overlaps with TBO's catalogue and with the other suppliers. Real suppliers share most big hotels and differ on small ones.
- **How messy each is**, as a profile with numbers:
  - typos and abbreviations in names, city in the name
  - how far coordinates are off
  - share of missing phones, stars and photos
  - currency, room-name style
  - share of hotels held back to appear later as new
- **How each changes.** Events per second, the mix of prices, hotel changes and deletes.
- **Proposal.** Each new supplier picks a profile at random from ranges measured on A, B and C, with its own seed, and writes its answer key as it is made. The settings and the seed go into `truth/`, so every run can be repeated. Check the result is realistic by comparing its noise with A, B and C.
