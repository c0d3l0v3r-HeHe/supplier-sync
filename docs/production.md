# From one laptop to production

Everything in this repository was built and measured on one laptop (Intel i7-12650H, 16 threads, 30 GB), with every service in Docker. This page covers three things:

- what keeps the system from being highly available today;
- what production needs;
- what that would cost on the laptop compared with real servers.

Numbers marked *measured* come from the tests. Everything else is an estimate.

## What is single today

| Part | Today | If it stops |
|---|---|---|
| Kafka | 1 broker | Merging and live changes stop. Nothing is lost: the feeds and the ingestor wait and resume (tested in `tests/outages.py`) |
| PostgreSQL | 1 server | The same: workers and the ingestor wait and resume, 0 rows different (tested) |
| Ingestor | 1 process | No new changes are read until it is back. It resumes from the saved positions (tested) |
| Search | 1 process | Travellers cannot search |
| Redis | 1 | Searches ask the suppliers directly. Slower, nothing lost (tested) |
| Workers | already several | Kafka moves a dead worker's cities to the others in 11–13 s (*measured*) |

So the system **recovers** from any of these, but while one is down, that part of the work stops.

## What production needs

| Part | Change | Code change? |
|---|---|---|
| **Kafka** | 3 brokers; every partition copied to all 3; a write counts once 2 copies have it. The ingestor's producer already waits for that (`acks=all`, idempotent) | No, configuration only |
| **PostgreSQL** | A primary and a standby that confirms every commit before it counts, with automatic switch-over and one fixed address for clients (Patroni, or the CloudNativePG operator on Kubernetes). The workers' exactly-once rule stays safe because no confirmed commit is lost | Small: every service reconnects after a switch |
| **Ingestor** | 2 or more processes. Either one active and one waiting, with a lock in PostgreSQL, or several active, each owning some suppliers' feeds. Feed positions are already in PostgreSQL, so a takeover resumes where the other stopped | **Yes**: the lock or feed ownership, and creating a city safely when two ingestors meet it at once |
| **Search** | 2 or more behind a load balancer. It keeps no state of its own | No |
| **Redis** | A replica with Redis Sentinel | No |

With these changes nothing is single any more. Kafka and PostgreSQL only need more instances and configuration. The ingestor is the one part that needs code.

### The ingestor's speed limit

- One ingestor reads at most about **36,000–47,500 changes per second**, using one full core (*measured* in several runs after the large-city fix; 47,506 in the batch suite). The workers on the same laptop could save 48,000–58,000.
- Several ingestors that each own some suppliers' feeds raise this limit with every process added. The same change also gives the ingestor redundancy.
- A single very large supplier is still read by one process, because its changes must stay in order. For that case, either parse its changes in several processes and publish them in order, or rewrite the ingestor's hot loop in Rust.
- More computers with workers do not raise this limit, because the ingestor runs on the main computer ([two-computer test](../tests/two_computers/Analysis.md)).

### On Kubernetes

Every service is already a container. Kubernetes would add three things:

- operators that run and heal Kafka (Strimzi) and PostgreSQL (CloudNativePG);
- Deployments for the workers, search and ingestors;
- a Lease for the ingestor's lock.

What changes in this repository:

- the compose files become Helm charts;
- the stage and models volumes become persistent volumes;
- the node agent and `remote.sh` are no longer needed, because Kubernetes places workers on its machines.

The workers already load model versions over HTTP from the trainer, which suits pods on different machines.

## What it costs

**Today, measured** during a 100,000-change batch at about 26,000 changes per second, with 4 workers:

| Service | Memory | CPU under load (cores) |
|---|---|---|
| Kafka | 620 MB | 1.8–2.1 |
| PostgreSQL | 100 MB | 1.6–1.7 |
| Ingestor | 60 MB | 0.8–0.9 |
| 4 workers | 4 × 60–90 MB | 4.4 |
| Search, Redis, console, trainer | about 220 MB | almost 0 |
| **Total** | **about 1.3 GB** | **about 9 of 16** |

**Added by high availability (estimates):**

| Addition | Memory | CPU under the same load |
|---|---|---|
| 2 more Kafka brokers, 3 copies of every message | about 1.2–1.6 GB | about 2–4 cores; disk writes ×3 |
| PostgreSQL standby | about 100–300 MB | about 0.4–0.7 core (replaying and sending changes) |
| Second ingestor | about 60 MB | about 0 if waiting; the same total if sharing feeds |
| Second search service | about 60 MB | the same work, split |
| Redis replica and sentinels | about 60–300 MB | small |
| Kubernetes itself and operators (only if used) | about 1–1.5 GB | about 0.1–0.3 core |

**Totals:**

| | Memory | CPU under load |
|---|---|---|
| Today | about 1.3 GB | about 9 cores |
| Highly available, on this laptop | about 3–3.7 GB (4.5–5 GB with Kubernetes) | about 11.5–14.5 cores |

## Laptop or servers

- **On one laptop**, high availability proves that the failover works, but every copy shares the same 16 threads. Under heavy load the same batch would probably clear **15–30% slower**, mostly because two more Kafka brokers copy every message. It also is not real redundancy: if the laptop stops, everything stops.
- **On production servers** each broker, the PostgreSQL standby and each ingestor get their own machine, so the copies cost almost no throughput. The one lasting cost is the standby's confirmation on each commit, perhaps 5–15% slower saves. That is the price of losing no data when PostgreSQL fails.
- So the limits measured here are the laptop's, not the design's. With more instances of Kafka and PostgreSQL, the ingestor change above, and separate machines, the system has no single point of failure, and its speed grows with the machines added, up to 16 workers (one per partition). Past that it needs more partitions.
