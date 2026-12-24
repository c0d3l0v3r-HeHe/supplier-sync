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
