# Sightseeing: measured results

Measured on the development laptop (Intel i7-12650H, 16 threads, 30 GB), everything in Docker, 2 sightseeing workers with 2
threads each, while the hotel side ran beside it.

## Suppliers (`check_suppliers.py`)

All checks passed for P, Q and R: about 120 changes in 6 s at 20 changes per second, dump + changes equal to a fresh dump, the
stream equal to the batch; 116 to 123 quotes on 60 random tours and dates equal to the contract computed again from the dump;
weekdays, closed dates, seats and idempotent booking (20 requests with one ref: one booking).

## Reading tours (`parity.py`)

2,017 of 2,017 tours read exactly as `tours/matching.py` reads them: places, inclusions, private, access, duration.

## The tour model, version 1 (`sightseeing/trainer/build_model.py`)

Trained on the simulated tours of 27 cities, tested on the other 11 (500 tours, 232 real tours, never trained on):

| | Precision | Recall | F1 |
|---|---|---|---|
| Pairs the model links by itself (score at least `t_high` = 0.75) | 0.997 | 0.925 | 0.960 |
| The whole merge of the test cities, as the workers do it (20 tours wait for a person, each counted alone) | 1.000 | 0.925 | 0.961 |

`t_low` = 0.07. Most important features: the place names in the titles (0.34), the places in common (0.18 and 0.16), the price
difference (0.09).

## The whole pipeline (`evaluate.py --compare`)

P, Q and R merged while their simulators kept changing rate plans and tours (2 changes per second each):

| | Precision | Recall | F1 |
|---|---|---|---|
| All tours (1,823 tours, 909 real tours, 908 products; 53 wait for a person, each counted alone) | 0.9991 | 0.9346 | 0.9658 |

These include the 27 training cities. All 10 integrity checks passed. With the simulators paused, TBO equalled each supplier:
0 tours and 0 rate plans different (674, 624 and 525 tours; 866, 791 and 694 rate plans).

The three whole databases were merged in 3.0 s (P), 0.2 s (Q) and 0.7 s (R), and in 1.1 s together with the simulators paused.

## Crashes (`crash.py`)

The ingestor and one worker were killed with 1,120 of 1,818 tours saved, then the other worker. After the restarts: the same
1,818 tours and versions, the same 905 products, the same 53 tours waiting for a person, the same 2,162 rate plans, all
integrity checks passed, and TBO equal to each supplier.

## Retrain (`retrain.py --fresh`)

The answer key played the person and decided every unsure match: 55 decisions in 3 rounds (47 Same tour, 8 Different tours),
after which no tour waited. Precision 0.9991 before and after, recall 0.9344 -> 0.9914, F1 0.9657 -> 0.9952.

Retrain made candidate v2 in 3.2 s from 28 decisions about tours of the training cities; 27 were kept aside (the 20% of those,
and all 22 about tours of the test cities, which are never trained on):

| | v1 (shipped) | v2 (candidate) |
|---|---|---|
| Test cities, pairs linked without a person: precision / recall / F1 | 0.997 / 0.925 / 0.960 | 0.997 / 0.933 / 0.964 |
| Test cities, the whole merge: precision / recall / F1 | 1.000 / 0.925 / 0.961 (20 to a person) | 1.000 / 0.944 / 0.971 (14 to a person) |
| The 27 decisions kept aside: as the person / asks a person / the other way round | 0 / 27 / 0 | 5 / 22 / 0 |
| Tours linked by the model now that it would no longer link | | 7 of 1,496 |

Activated: both workers switched to v2 between batches 2.3 s later. Rolled back: both were on v1 again 2.3 s later. All
integrity checks passed afterwards.

## The console (`console.py --decide`)

All 36 checks passed in about 5 s, while P, Q and R kept changing: every page's numbers equal to the database (936 tours, 718
sold by more than one supplier, 1,597 linked by the model, 5 waiting), the filters, one tour with its 2 supplier tours and 4
rate plans, all 7 feeds of P, Q and R answering, place names on every unsure match, a write in the SQL console refused, and
one unsure match decided through the console (it left the queue).

## Real attractions (`real.py`)

1,511 Wikidata items, each a tour that has only a name and a location, against 4,435 OpenStreetMap attractions in TBO's 38
cities (`databases/real/osm_wikidata_attractions/`); 1,560 true pairs, from OpenStreetMap's `wikidata=` tags. Both models were
trained on simulated tours only. About 5.5 s per version.

| | Linked right without a person | Wrong links | Its own links right | Sent to a person (right one in the top 3) | Missed | Pairs: precision / recall / F1 |
|---|---|---|---|---|---|---|
| v1 (shipped) | 72.5% (1,095) | 25 | 97.8% | 25.8% (354 of 390) | 0.1% | 0.634 / 0.876 / 0.736 |
| v2 (retrained) | 72.4% (1,094) | 27 | 97.6% | 25.7% (354 of 389) | 0.1% | 0.652 / 0.877 / 0.748 |

310 of the 1,511 Wikidata items are among TBO's own 318 places (TBO's place list comes from Wikidata and OpenStreetMap), so the
matcher can recognize the place on both sides; v1 linked 222 of those right without a person, and 873 of the other 1,201
(72.7%). The pairwise precision is low because OpenStreetMap often has the same place twice (a node and a building, or the
site and its museum): the pairs score high, but each Wikidata item is linked once at most, and two close candidates go to a
person. Each result was kept with its version and was the same when run again.
