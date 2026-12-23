# Tests

How the existing tests work, for whoever runs or extends them. What is still to be tested is in [testing_plan.md](testing_plan.md); the results are in the [main README](../README.md).

## The tests

| Test | What it checks | Result |
|---|---|---|
| `evaluate.py` | Accuracy of the merge against answer keys, and 10 integrity checks | Hotels F1 0.996, room types 0.985, tours 0.998; 0–1 duplicates; all checks pass |
| `failures.py --reset` | Crashes in the middle of a merge, bad dumps, events in awkward order | 20 of 20 |
| `outages.py` | Each part of the system down for 20 s while changes keep coming | 7 of 7 |
| `supplier_schema_mapping.py` | Saved schema mappings, and a fourth supplier with other field names | 9 of 9 |
| `simple_workers.py` | Ordinary workers on the same data, for comparison | Ordinary: 183–219 outdated prices, 93–99 rows lost when a worker died. Ours: 0 and 0 |
| `live.py` | Live prices and booking (the virtual side; load tests for it are section 5 of the [testing plan](testing_plan.md)) | 21 of 21 |
| `tours.py` | Tour matching alone | 2,017 of 2,017 |
| `fresh.sh` | Not a test: starts the system from nothing, then merges everything (or, with `--empty`, nothing); used before every test | |

Helpers: `fake_supplier.py` (a supplier that misbehaves on request) and `foreign_supplier.py` (supplier B's hotels under other ids and field names). `truth/` holds the answer keys.

## How `evaluate.py` works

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

## How `failures.py` kills things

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

## How `outages.py` works

1. Merge A, B and C, then let each supplier make 20 changes per second.
2. One after another, take down PostgreSQL, Kafka, the ingestor and supplier B with `docker compose kill`. Each stays down for 20 s, then is started again.
   - While B is down, it checks that A's changes still arrive.
3. After each one: pause the suppliers and wait until everything has caught up. Then download every supplier's whole database and compare it with TBO, version by version, for every listing and price. 0 different means nothing was lost or doubled. Plus the integrity checks.
4. Kill the worker that owns partition 0. Time until the other workers own its partitions (11–12 s; this is Kafka's session timeout), then compare as above.
