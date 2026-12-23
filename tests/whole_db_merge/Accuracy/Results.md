# Accuracy of the whole-database merge: results

How the tests work: [../README.md](../README.md#accuracy). Every number is read from `tests/results/whole_db_merge/accuracy.json`.

- **Machine:** 12th Gen Intel(R) Core(TM) i7-12650H (16 threads), 30.5 GB RAM, Ubuntu 26.04.1 LTS, Linux 7.0.0-48-generic, Docker 29.1.3, power: mains, profile performance; code at 872271c with uncommitted changes.

### Merge order

| order | hotel F1 | precision | recall | left for a person | groups different from A,B,C | time |
|---|---:|---:|---:|---:|---:|---:|
| A,B,C | 0.9951 | 0.9984 | 0.9919 | 27 | 0 | 2.2 s |
| C,B,A | 0.9951 | 0.9984 | 0.9919 | 27 | 0 | 2.2 s |
| B,A,C | 0.9951 | 0.9984 | 0.9919 | 27 | 0 | 2.2 s |
| together | 0.9951 | 0.9984 | 0.9919 | 27 | 0 | 2.1 s |

### Merge twice

**PASS.** The second merge took 1.6 s.

| table | added | removed | data changed | only bookkeeping changed |
|---|---:|---:|---:|---:|
| hotel | 0 | 0 | 0 | 0 |
| supplier_listing | 0 | 0 | 0 | 3211 |
| supplier_room | 0 | 0 | 0 | 0 |
| room_type | 0 | 0 | 0 | 0 |
| offer | 0 | 0 | 0 | 0 |
| amenity | 0 | 0 | 0 | 0 |
| photo | 0 | 0 | 0 | 0 |
| review_queue | 0 | 0 | 0 | 28 |

Bookkeeping columns, not compared: created_at, decided_at, last_job, matched_at, position, received_at, updated_at.

### 100 changed hotels

**PASS.** 100 hotels of A changed (version + 1, phone, stars); 100 listings changed in TBO; 0 of the 100 were linked differently afterwards; 39 other suppliers' listings of the same hotels got a new match score (their own data unchanged).

| table | rows changed that belong to the 100 or their hotels | rows changed that do not |
|---|---:|---:|
| hotel | 64 | 0 |
| supplier_listing | 139 | 0 |
| supplier_room | 0 | 0 |
| room_type | 0 | 0 |
| offer | 0 | 0 |
| amenity | 0 | 0 |
| photo | 0 | 0 |
| review_queue | 0 | 0 |

### Simpler matchers

3,211 supplier hotels against TBO's 1,100. ![A1](A1_simple_matchers.png)

| method | precision | recall | F1 | TBO's hotels linked right | left for a person |
|---|---:|---:|---:|---:|---:|
| trained matcher (the system) | 0.9984 | 0.9919 | 0.9951 | 2253 of 2264 | 27 |
| exact name in the city | 0.8577 | 0.5153 | 0.6438 | 1426 of 2264 | 0 |
| fuzzy name, best threshold (threshold 0.8) | 0.7286 | 0.8419 | 0.7812 | 1950 of 2264 | 0 |

The fuzzy threshold was picked with the answer key: the best that rule can do on this data.

### Errors by cause

3 errors among 3,211 supplier hotels; 27 more left for a person. ![A2](A2_error_causes.png)

| cause | wrong link | missed | examples |
|---|---:|---:|---|
| no coordinates | 0 | 0 |  |
| same chain in one city | 0 | 0 |  |
| city in the name | 0 | 0 |  |
| spelling | 2 | 0 | Hotel Krishna Lodge ↔ The Krishna Lodge (wrong link); Htl Krishna Lodge ↔ The Krishna Lodge (wrong link) |
| other | 1 | 0 | Taj Bengaluru Electronic City ↔ Taj Bengaluru Electronic City (wrong link) |
