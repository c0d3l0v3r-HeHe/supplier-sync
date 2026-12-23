# Two computers

Does a second computer make the system faster, with nothing else changed? The workers on the other computer are added in the
console (Settings > Computers, see [node-agent/README.md](../../node-agent/README.md)); they read Kafka and write TBO's database on
the main computer over the local network, like the main computer's own workers.

Configurations (workers on this computer + workers on the other one; at most 16 have work, one per partition):

| Name | Here | There |
|---|---|---|
| 4 here | 4 | 0 |
| 8 here | 8 | 0 |
| 4 here + 4 there | 4 | 4 |
| 8 here + 4 there | 8 | 4 |
| 4 there | 0 | 4 |

The other computer's owner decides how many workers it may run (its own page, port 8871); the test records what it actually got.

## Tests

1. **Whole-database merge** of 6 suppliers (A, B, C and their noisy copies D, E, F, from `tests/whole_db_merge`): time from pressing
   merge to every partition having applied every dump, from an empty TBO database each time. The match fingerprint must be the same
   in every configuration.
2. **Batch backlog** of 100,000 changes (80% prices, 20% hotel changes) from `tests/batch_api`'s load supplier: time from the
   ingestor's first read to the last change saved, changes per second, and the single ingestor's CPU. After each, TBO must equal the
   load supplier value by value (`tests/batch_api/Correct`).
3. **evaluate.py** once at the end, with 4 workers here and 4 there.

CPU is measured on this computer only (its containers' cgroup files). For the other computer the test records, per partition, how
fast its workers saved compared with this computer's.

## Running it

Both computers on, the other one paired in the console, the remote switch on (`sh node-agent/remote.sh on`). Then:

```bash
python3 tests/two_computers/merge.py --runs 2
python3 tests/two_computers/batch.py --runs 2 --restore   # --restore: ends as fresh.sh would, 4 workers there
python3 tests/evaluate.py
python3 tests/two_computers/figures.py                     # Results.md and the figures
```

Raw results: `tests/results/two_computers/`. Results: [Results.md](Results.md). Why the second computer was slower on Wi-Fi, and
estimates for a wired network and a data centre: [Analysis.md](Analysis.md).

## Figures

- **T1** merge time per configuration, split by the share of the work done here and there
- **T2** batch backlog time per configuration, split the same way
- **T3** batch changes per second, with the ingestor's CPU
- **T4** cores busy on this computer
- **T5** save rate per partition, here vs the other computer
