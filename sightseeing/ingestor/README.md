# Sightseeing ingestor

A copy of `ingestor/`, changed for tours: the only producer of the topics `tour.db`, `tour.batch` and `tour.stream`. It reads the
sightseeing suppliers' feeds (registered in `suppliers.json` on the first start), sends every event keyed by its city, and saves
its routes and feed positions in the schema `sightseeing` only after Kafka has the messages. Rate plans and deletes carry no city:
they go where their tour went.

At start it creates the schema `sightseeing` (`../db/schema.sql`) and the topics. Its API (port 8822 on this computer):
`POST /merge/{code}`, `GET /status`, `GET /reviews`, `POST /reviews` (`{"listing_id", "product_id", "decision": "same" | "different"}`),
`POST /jobs/{id}/cancel`, `POST /jobs/{id}/confirm-removals`.

Unlike the hotel ingestor it has no schema mapping and keeps no before-and-after snapshot.
