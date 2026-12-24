# Schema sightseeing

`schema.sql` makes the schema `sightseeing` in TBO's database: suppliers, feeds and merge jobs, cities and places,
partitions, products, supplier tours, rate plans, unsure matches and model versions. It is safe to run again, and runs under one
advisory lock, so the services that run it at start (ingestor, trainer, console) do not get in each other's way. TBO's own setup
scripts in `databases/tbo/db/` are not changed; the places are copied from `tbo.attraction`.
