# Design history

The three designs we compared before building, and two parts all of them share. The system in this repository is plan 3. Redrawn with `python3 docs/design-history/make_diagrams.py`.

| Diagram | Shows |
|---|---|
| [plan1](plan1.png) | PostgreSQL + job workers: the database is also the work queue |
| [plan2](plan2.png) | Kafka event log + Spark matcher (10 s micro-batches) |
| [plan3](plan3.png) | Kafka event log + Rust matcher (continuous, 100 ms batches): **built** |
| [matching](matching.png) | The matching algorithm all three plans share: normalise → block → 12 features → random forest → two thresholds → resolve → rooms → offers → enrichment |
| [schema_mapping](schema_mapping.png) | How the console's Auto-map links supplier fields to TBO columns: sample real records → score name, context, type and values → link only when safe → flag conversions → a person reviews → `supplier.mapping` |

Scenarios: **A** bulk merge of a supplier's full dump · **B** batch of changes · **C** event stream · **D** queries from the UI.
