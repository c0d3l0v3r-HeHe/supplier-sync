# Two computers: what was measured, what limits it, and what to expect on a wired network

Measured numbers come from [Results.md](Results.md). Everything under "Estimates" is calculated from those numbers and is marked as an estimate.

## 1. What was measured

Two laptops of the same model (Intel i7-12650H, 16 threads). The main one runs Kafka, PostgreSQL, the ingestor and its own workers. The second one runs Windows with Docker Desktop and joins with the node agent. They are connected by home Wi-Fi (5 GHz). The second laptop's owner allowed at most 4 workers.

**Batch backlog of 100,000 changes**

| Workers | Time to clear | Changes per second | Cores busy on the main laptop |
|---|---|---|---|
| 4 here | 3.9 s | 26,022 | 8.7 |
| 8 here | 4.0 s | 24,992 | 8.4 |
| 4 here + 4 there | 5.8 s | 17,294 | 3.5 |
| 8 here + 4 there | 4.4 s | 22,785 | 6.1 |
| 4 there | 15.2 s | 6,568 | 0.8 |

**Whole-database merge of 6 suppliers**

| Workers | Merge time | Cores busy on the main laptop |
|---|---|---|
| 4 here | 5.7 s | 10.2 |
| 8 here | 6.2 s | 10.3 |
| 4 here + 4 there | 6.4 s | 4.6 |
| 8 here + 4 there | 8.3 s | 4.5 |
| 4 there | 12.9 s | 0.7 |

**What held:**

- **Results were correct everywhere.** The matching was identical in every configuration (the same fingerprint, hotel F1 0.9944). After all 9 batch runs, TBO equalled the supplier value by value. `evaluate.py` with 4 workers on each laptop gave hotels F1 0.9950 and 10 of 10 consistency checks.
- **The second laptop took load off the main one.** Busy cores on the main laptop dropped from about 10 to about 4.5. The single ingestor finished reading sooner: 3.1–3.3 s against 3.8–4.0 s.
- **It did not make the work faster.** The second laptop's workers saved changes more slowly than the main laptop's.

## 2. Why the second laptop was slower

### The computers are not the limit

- Both laptops are the same model, so 4 workers there should be about as fast as 4 workers here (26,022 changes/s).
- They reached 6,568 changes/s, four times less.
- Meanwhile the main laptop was almost idle (0.8 busy cores), and the ingestor had put all 100,000 changes into Kafka after 2.4 s.
- So neither the main laptop nor the second laptop's processor was the limit. The time went into the path between them.

### It is a shared capacity, not a fixed delay

If each change paid a fixed network delay, every change would cost the same extra time however many partitions the second laptop held. It does not:

| Configuration | Partitions there | Save rate per partition there | Here | Extra time per change there |
|---|---|---|---|---|
| 8 here + 4 there | about 5 | 1,598/s | 1,849/s | 0.09 ms |
| 4 here + 4 there | 8 | 1,171/s | 1,967/s | 0.35 ms |
| 4 there | 16 | 424/s | (1,630/s with 4 here) | 1.75 ms |

- The extra time per change grows with the amount of work sent over the link: 0.09 ms, then 0.35 ms, then 1.75 ms.
- The total the second laptop saved stays in a narrow band: about 8,000/s, 9,400/s and 6,600/s.
- That is the signature of a shared capacity filling up. Adding partitions only splits the same capacity into smaller pieces.

### The bytes fit the Wi-Fi

- A change in Kafka is on average **494 bytes** before compression. This was measured on 3,000 messages of `supplier.batch`; the ingestor sends them lz4-compressed.
- Saving it to PostgreSQL sends a few hundred more bytes back.
- So each change crosses the link as roughly 0.5–1.2 KB in total. This is an estimate: the PostgreSQL part was not measured.
- At 6,600–9,400 changes/s that is about **26–90 Mbit/s**.
- The main laptop's Wi-Fi link runs at 117 Mbit/s sending and 263 Mbit/s receiving. Real throughput is usually about half of that.
- Between two Wi-Fi laptops every byte crosses the air twice (laptop → router → laptop), which halves it again. That leaves roughly 30–80 Mbit/s, the same range as the traffic above.
- The round trip from the main laptop to the router averaged 2.7 ms (1.8–10.3 ms over 20 pings). Laptop to laptop goes through the router twice, so about 4–6 ms, with spikes.

### Not separated

- The second laptop's traffic also passes through Docker Desktop's network layer on Windows (WSL2), which costs some processor time.
- This test cannot tell how much of the limit is Wi-Fi and how much is that layer. A wired run (section 4) separates most of it.

## 3. Estimates for a wired network and for a data centre

### Model

The time a remote worker needs per change is:

> its own processing time + the network's cost

- **Its own processing time** is the main laptop's measured rate per partition, 1,600–1,970 changes/s, which is 0.51–0.61 ms per change. The second laptop is the same model.
- **The network's cost** is the part that changes with the link.

| | Wi-Fi (measured here) | Gigabit Ethernet (estimate) | Data centre, 10–25 Gbit/s (estimate) |
|---|---|---|---|
| Round trip between the computers | 4–6 ms, spikes to 10–20 ms | 0.2–0.3 ms | 0.05–0.1 ms |
| Real throughput | 30–80 Mbit/s between two Wi-Fi laptops | about 940 Mbit/s | 9,000+ Mbit/s |
| Most changes per second over the link, at 0.5–1.2 KB each | about 6,600–9,400 (measured) | about 100,000–235,000 | 1,000,000+ |
| Extra time per change at today's load | 0.09–1.75 ms (measured) | under 0.01 ms | negligible |
| Sending the worker image (31 MB) | 3–8 s | about 0.3 s | about 0.03 s |

**Why the wired numbers follow:**

- The link's capacity is 12–30 times larger. At 26,000 changes/s, which is the most one laptop's workers reached, it would be 10–25% full instead of overflowing.
- The delay is 20 times smaller.
- So the network's cost falls to almost nothing, and a remote worker runs at its own processing speed, which is the main laptop's measured rate.

### Expected times on Gigabit Ethernet (estimate)

| Test | Measured on Wi-Fi | Expected on Ethernet | How it is calculated |
|---|---|---|---|
| Batch 100k, 4 there | 15.2 s | **3.8–4.0 s** | 16 partitions × about 1,630/s, as with 4 here |
| Batch 100k, 4 here + 4 there | 5.8 s | **3.2–3.5 s** | 16 partitions × about 1,970/s (the main laptop less busy) is about 31,000/s, so 3.2 s. The ingestor's own 3.1 s is the floor |
| Batch 100k, 8 here + 4 there | 4.4 s | **3.3–3.6 s** | the same reasoning |
| Merge, 4 there | 12.9 s | **about 5.7 s** | same processing as 4 here |
| Merge, 4 here + 4 there | 6.4 s | **about 5–5.7 s** | little gain, see below |

What this means:

- **On a wire, the second laptop turns from a slowdown into a small gain.** For the 100,000-change backlog that is 10–18% faster than one laptop's 3.9 s.
- **Larger gains need two things the wire does not change:**
  1. **A single ingestor.** One ingestor on one core reads at most about 41,000 changes/s (100,000 in 2.4 s when nothing else ran on its laptop). Once the network is fast, the ingestor sets the pace for batch backlogs.
  2. **Merges this small are not limited by the workers.** 8 workers on one laptop were no faster than 4 (6.2 s against 5.7 s), so more processors elsewhere do not shorten it much. The second laptop pays off where the matching itself is the heavy part: large cities and many hotel changes. There the workers' share of the work could run up to about 1.7–1.9 times faster with two laptops; that is an estimate, not measured.

### In a data centre (estimate)

- The network stops mattering at all: 0.05–0.1 ms round trips and 10+ Gbit/s.
- The ingestor would get its own machine, so it would not share processors with workers: about 41,000 changes/s, as measured when it ran alone.
- Each 16-thread worker machine handles about 26,000 changes/s (measured on these laptops).
- So two worker machines already outrun one ingestor. A 100,000-change backlog would take about **2.4–2.6 s**, set by the ingestor.
- Going further needs more than one ingestor process, and at most 16 workers can have work, one per partition.

## 4. How to confirm

Connect both laptops to the router with cables (or to each other through a switch), then run the same commands as before:

```bash
python3 tests/two_computers/merge.py --runs 2
python3 tests/two_computers/batch.py --runs 2 --restore
python3 tests/two_computers/figures.py
```

If the estimates hold:

- "4 there" clears the backlog in about 4 s instead of 15.2 s.
- Each partition on the second laptop saves about as fast as on the main one (about 1,600–1,970/s instead of 424–1,598/s).

If "4 there" stays far slower on a cable, the remaining limit is Docker Desktop's network layer on Windows, not the link.
