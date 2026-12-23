# C4 diagrams

The system, from the outside in, down to the code of the Rust worker. Read them in order.

| Level | Diagram | Shows |
|---|---|---|
| 1 · Context | [1-context.png](1-context.png) | Who uses the system, and the outside systems it talks to |
| 2 · Containers | [2-containers.png](2-containers.png) | Every service in `docker-compose.yml`, and how they talk |
| 2 · Zoomed in | [2b-kafka-pipeline.png](2b-kafka-pipeline.png) | Supplier feeds → ingestor → 3 topics × 16 partitions → the worker group |
| 3 · Components | [3-worker-components.png](3-worker-components.png) | The parts of the Rust worker (`worker/src`) |
| 4 · Code | [4a-worker-batch.png](4a-worker-batch.png) | One batch of messages through a worker, and what happens when something fails |
| 4 · Code | [4b-worker-matching.png](4b-worker-matching.png) | One hotel listing, from event to saved hotel |
| Dependencies | [5-dependencies.png](5-dependencies.png) | Which service depends on which (HTTP, Kafka, SQL), start-up order, and what nothing depends on |

To change them, edit [`../make_c4.py`](../make_c4.py) and run `python3 docs/make_c4.py` (needs Chrome for the PNGs; without it, only the SVGs are written).
