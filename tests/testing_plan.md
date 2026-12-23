# Testing plan

What is still to be tested. How the existing tests work is in [README.md](README.md). Tick a box when its result is in `tests/results/` and in the README.

All suppliers are simulated. Every number belongs to the machine it ran on (so far: one laptop, see below), so the useful part of a result is how it changes as the load grows, and whether the data stays correct.

### The test machine

Measured on 2026-12-23. Everything (PostgreSQL, Kafka, Redis, workers, mock suppliers) runs in Docker on this one machine.

| Part | Spec |
|---|---|
| Laptop | Acer Nitro AN515-58 |
| CPU | Intel Core i7-12650H: 10 cores, 16 threads (6 fast P-cores with 2 threads each, up to 4.7 GHz; 4 slower E-cores, up to 3.5 GHz) |
| Memory | 30 GB RAM, 8 GB swap |
| Disk | Samsung 1 TB NVMe SSD (PM9A1) |
| OS | Ubuntu 26.04.1 LTS, Linux 7.0.0-48 |
| Software | Docker 29.1.3 (no CPU or memory limit; it sees all 16 threads and 30 GB), Python 3.14.7 |
| Power | On mains, "performance" power profile |

What this means for the results:
- **Above 12 workers the cores are not equal.** Only 12 threads run on P-cores; the last 4 land on E-cores, and the databases and mock suppliers share the same CPU. Expect 16 workers to fall short of ideal for this reason alone, not only because of the design.
- Write the power source and profile into each result: a laptop on battery runs slower.

## Rules for every new test

- [ ] Start from a known state. Both commands delete every volume and start again:
  - `sh tests/fresh.sh` then merges every supplier (hotels A, B, C; tours X, Y, Z). Use it for tests that need the merged system.
  - `sh tests/fresh.sh --empty` stops before the merges: TBO holds only its own catalogue, with its gaps (missing phones, stars, photos, amenities). Use it for tests of the merge itself (section 1).
- [ ] Fixed random seeds, written into the result, so a run can be repeated.
- [ ] Each point run 3 times; report the median and the spread.
- [ ] Correctness checked after every run, not only speed: `evaluate.py` and "TBO equals the suppliers" (as in `outages.py`, see [README.md](README.md)).
- [ ] A time limit: at most 5 minutes per point. The ranges below are chosen so that no section runs for hours.
- [ ] Results saved as JSON in `tests/results/`, with the machine, the settings and the seed.

### Strong and weak scaling

- **Strong scaling:** the work stays the same (for example one backlog of 100,000 changes, or the same three dumps), and the number of workers grows: 1, 2, 4, 8, 16. Ideal: twice the workers, half the time.
- **Weak scaling:** the work grows with the workers (for example 300 changes per second per worker, or one supplier per worker). Ideal: the time, or how far behind the workers are, stays flat.
- 16 is the upper limit: Kafka has 16 partitions, and one partition is read by one worker.

## Improvements to existing tests

`evaluate.py`:
- [ ] Also report the share of listings linked exactly right. Pairwise scores weigh a hotel sold by four suppliers (6 pairs) more than one sold by two (1 pair).
- [ ] Count unmapped rooms in the room type score, instead of leaving them out.
- [ ] Print how many listings are missing from the answer key (for example new hotels the simulator adds later), instead of skipping them without a word.
- [ ] The data is our own: also measure accuracy on real data (section 1).

`failures.py`:
- [ ] Kill at random moments: a seeded random time and a random set of containers, repeated 10 times.
- [ ] Kill during each input type (dump, batch, stream), not only during a dump.
- [ ] Cut the network instead of killing (`docker network disconnect`), and kill everything at once (power cut).

`outages.py`:
- [ ] Compare the values (price, availability), not only the versions.
- [ ] Longer outages (5 minutes), and two parts down at once.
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
