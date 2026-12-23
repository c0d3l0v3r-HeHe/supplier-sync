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
- [x] The data is our own: also measure accuracy on real data. Done by the trainer: **Settings → Matcher model → Test on real data**.

`failures.py`:
- [ ] Kill at random moments: a seeded random time and a random set of containers, repeated 10 times.
- [ ] Kill during each input type (dump, batch, stream), not only during a dump.
- [ ] Cut the network instead of killing (`docker network disconnect`), and kill everything at once (power cut).

`outages.py`:
- [ ] Compare the values (price, availability), not only the versions.
- [ ] Longer outages (5 minutes), and two parts down at once.
- [ ] The output says "cities" where it means partitions; fix the wording.

## 1  Full database merge: scaling and accuracy

Done: [whole_db_merge/](whole_db_merge/README.md), results in its [Results.md](whole_db_merge/Results.md).

Scaling:
- [x] **Strong.** The same dumps (3 suppliers, then 6) with 1, 2, 4, 8 workers; merge time, speed-up, F1. `whole_db_merge/Strong/`
- [x] **Weak.** One supplier per worker: 1/1, 2/2, 4/4, 8/8, with generated suppliers. `whole_db_merge/Weak/`
- [x] **Dump size.** 1,000 and 10,000 hotels per supplier, over 10 cities. `whole_db_merge/Dump/`
- [x] **One very large city.** 1,000 to 10,000 hotels per supplier in one city, before and after the blocking fix, against the same hotels over 16 cities. `whole_db_merge/Skew/`
- [x] **A single program without Kafka**, the same Rust code (`worker bulk-merge`), for comparison. `whole_db_merge/Baseline/`

Accuracy:
- [x] Any order gives the same result: A→B→C, C→B→A, B→A→C, and all at once. `whole_db_merge/Accuracy/order.py`
- [x] Merging the same dump twice changes nothing. `Accuracy/merge_twice.py`
- [x] Re-merging after 100 hotels changed at a supplier changes exactly those 100. `Accuracy/hundred_changed.py`
- [x] Accuracy on real data: the OpenStreetMap ↔ Wikidata hotels. **Settings → Matcher model → Test on real data** (the trainer).
- [x] Compared with simpler matchers: exact name, and fuzzy name only. `Accuracy/simple_matchers.py`
- [x] Errors broken down by cause. `Accuracy/error_causes.py`

## 2  Batch API: scaling and accuracy

Done: [batch_api/](batch_api/README.md), results in its [Results.md](batch_api/Results.md).

- [x] **A faster mock supplier first:** load suppliers that serve pre-made changes from memory, checked to be at least 3× faster than the highest rate tested.
- [x] **Ceilings:** the ingestor alone, and the workers alone. `batch_api/Ceiling/`
- [x] **Strong.** A backlog of 100,000 changes, 1–16 workers. `batch_api/Strong/`
- [x] **Weak.** 300 changes per second per worker, 1–16 workers: how far behind, in seconds and changes. `batch_api/Weak/`
- [x] **Most it keeps up with.** The rate raised until the delay keeps growing. `batch_api/MaxRate/`
- [x] **The mix.** All prices; 80% prices / 20% hotels; 50/50. `batch_api/Mix/`
- [x] **Correct.** After every test TBO equals the supplier, values included. `batch_api/Correct/`

## 3  Stream: scaling and accuracy

Done: [stream/](stream/README.md), results in its [Results.md](stream/Results.md).

- [x] The same as the batch API, with the stream: rate, number of suppliers, strong, weak, mix, one city, bursts, catalogue size.
- [x] Time from a change at the supplier to it being saved in TBO, for every change: median, 95%, worst (checked every 100 ms, and against the saved times).
- [x] Nothing lost or doubled when the stream connection breaks and reconnects, and when the ingestor restarts. `stream/Reconnect/`
- [x] A supplier that sends both batch and stream: every change is saved once. `stream/BatchAndStream/`

## Still open from sections 1–3

- [ ] Re-run the batch API and stream tests after the blocking fix in the matcher: their hotel-change costs and throughput were measured before it, and are too pessimistic.
- [ ] Measure the read-ahead setting in every batch and stream test, not only in the ceiling and rate tests.
- [ ] Whole-database merge: 16 workers, 100,000 hotels per supplier, and a third run of strong scaling, which were cut to fit the time limit.
- [ ] One city of 100,000 hotels (only estimated so far).
- [ ] A person's decisions on unsure matches survive a re-merge.
- [x] Workers on another computer, on a real second laptop (Windows, Docker Desktop, home Wi-Fi): [two_computers/](two_computers/README.md). Correct everywhere; slower than local workers on Wi-Fi ([Analysis.md](two_computers/Analysis.md)).
- [ ] Two computers on a wired network (Ethernet), to confirm the estimates in [two_computers/Analysis.md](two_computers/Analysis.md).
- [ ] Settle a city once when several dumps end together, instead of once per dump; then compare with the single program again.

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

## Decided: additional suppliers

Sections 1–3 needed more suppliers than A, B and C:

- **Strong scaling with 6 suppliers:** D, E and F are copies of A, B and C with 20–30% of hotels dropped, names noised again, locations moved, some phones and stars blanked, and new ids. Their answer keys come from A, B and C's.
- **Weak scaling, dump size, one large city, batch and stream:** load suppliers generated with a fixed seed in test cities, with their own answer key.
- Both are made by the tests themselves, served from inside the ingestor container, and removed afterwards.
