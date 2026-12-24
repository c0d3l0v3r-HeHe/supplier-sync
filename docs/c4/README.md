# C4 diagrams

The system, from the outside in, down to the code of the Rust worker. Read them in order.

| Level | Diagram | Shows |
|---|---|---|
| 1 · Context | [1-context.png](1-context.png) | Who uses the system, and the outside systems it talks to |
| 2 · Containers | [2-containers.png](2-containers.png) | Every service in `docker-compose.yml`, how they talk, and workers on another computer |
| 2 · Zoomed in | [2b-kafka-pipeline.png](2b-kafka-pipeline.png) | Supplier feeds → ingestor (router, read-ahead) → 3 topics × 16 partitions → the worker group |
| 3 · Components | [3-worker-components.png](3-worker-components.png) | The parts of the Rust worker (`worker/src`) |
| 4 · Code | [4a-worker-batch.png](4a-worker-batch.png) | One batch of messages through a worker, and what happens when something fails |
| 4 · Code | [4b-worker-matching.png](4b-worker-matching.png) | One hotel listing, from event to saved hotel, and the limits on candidates in a large city |
| Dependencies | [5-dependencies.png](5-dependencies.png) | Which service depends on which (HTTP, Kafka, SQL), start-up order, and what nothing depends on |
| Model versions | [6-model-loop.png](6-model-loop.png) | Review decisions → retrain → candidate → a person activates → workers switch between batches; roll back |
| Other computers | [7-remote-workers.png](7-remote-workers.png) | Workers on another computer: install the agent, it calls the main computer, pair with a code, it downloads the image, the owner's limits. Every connection starts on the other computer |
| Sightseeing and mediator | [8-sightseeing-mediator.png](8-sightseeing-mediator.png) | The sightseeing pipeline (tour suppliers P, Q, R → ingestor → `tour.*` topics → Rust tour workers → schema `sightseeing`, its trainer and console) and the mediator (asks hotel and tour suppliers live, Redis database 1, invalidated from Kafka), beside the hotel side |
| Your own database | [9-own-database.png](9-own-database.png) | The PostgreSQL URL from the console's Settings (`/config/database.url`) or `TBO_DATABASE_URL` in `.env`; tbo-init sets an empty database up; `with-db.sh` moves every service to it within seconds |

To change them, edit [`../make_c4.py`](../make_c4.py) and run `python3 docs/make_c4.py` (needs Chrome for the PNGs; without it, only the SVGs are written).
