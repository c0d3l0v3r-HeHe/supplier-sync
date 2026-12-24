# Sightseeing worker (Rust)

A copy of `worker/`, changed for tours. Several run in the Kafka consumer group `sightseeing-workers`; each owns some partitions,
so some cities. `src/main.rs` explains itself at the top.

| File | What |
|---|---|
| `src/main.rs` | the consumer loop, model versions switched between batches, the modes |
| `src/tour.rs` | reading a tour: a port of `tours/matching.py` with the same regular expressions |
| `src/matching.rs` | hard rules, the 10 features, the random forest, blocking by city |
| `src/state.rs` | one partition in memory: linking, unsure matches, products, rate plans, the settle after a whole database |
| `src/store.rs` | loading a partition and saving a batch with its Kafka offsets in one transaction |
| `src/offline.rs` | `parse`, `features`, `merge`: the same code, offline, for the trainer and the tests |
| `model/` | version 1 of the tour model (`tour_model.json`) and its description; made by `../trainer/build_model.py` |

```bash
cargo test --release                      # also run by the Docker build
echo '...' | target/release/tour-worker parse
```
