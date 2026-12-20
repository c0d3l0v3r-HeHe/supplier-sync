# supplier-sync

Merging hotel data from several suppliers into one master database (TBO VoyageHack 4.0, Multi Supplier Optimization).

## Architecture diagrams

`docs/architecture/` — SVG (editable) and PNG (for slides), redrawn with `python docs/architecture/make_diagrams.py`.

| Diagram | Shows |
|---|---|
| [plan1](docs/architecture/plan1.png) | PostgreSQL + job workers: the database is also the work queue |
| [plan2](docs/architecture/plan2.png) | Kafka event log + Spark matcher (10 s micro-batches) |
| [plan3](docs/architecture/plan3.png) | Kafka event log + Rust matcher (continuous, 100 ms batches) |
| [matching](docs/architecture/matching.png) | The matching algorithm all three plans share: normalise → block → 12 features → random forest → two thresholds → resolve → rooms → offers → enrichment |
| [schema_mapping](docs/architecture/schema_mapping.png) | How the dashboard's Auto-map links supplier fields to TBO columns: sample real records → score name, context, type and values → link only when safe → flag conversions → a person reviews → `supplier.mapping` |

Scenarios: **A** bulk merge of a supplier's full dump · **B** batch of changes · **C** event stream · **D** queries from the UI.

## Services

| Folder | What | Start |
|---|---|---|
| [databases/](databases/README.md) | The three mock suppliers (`/db`, `/batch`, `/stream`) and TBO's database (PostgreSQL 16, schema `tbo`) | `cd databases && docker compose up -d --build` |
