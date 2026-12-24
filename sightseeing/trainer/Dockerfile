# The sightseeing trainer: Python + scikit-learn, and the sightseeing worker binary for `tour-worker features` / `merge`, so models
# are trained and tested on exactly the features the live matcher computes. Built from the repository root; what it may read is
# listed in Dockerfile.dockerignore (see docker-compose.yml).
FROM rust:1-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make zlib1g-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY sightseeing/worker/Cargo.toml sightseeing/worker/Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo build --release && rm -rf src target/release/deps/tour_worker-*
COPY sightseeing/worker/src ./src
RUN touch src/main.rs && cargo build --release

FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends zlib1g && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY sightseeing/trainer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=build /src/target/release/tour-worker /usr/local/bin/tour-worker
COPY sightseeing/worker/model ./model
COPY databases/sightseeing_suppliers/data ./data/suppliers
COPY tests/sightseeing/truth/listings_truth.csv ./data/listings_truth.csv
COPY databases/tbo/catalogue/attractions.csv ./data/attractions.csv
COPY databases/real/osm_wikidata_attractions/*.json ./real/
COPY sightseeing/db/schema.sql ./schema.sql
COPY sightseeing/trainer/matchlib.py sightseeing/trainer/trainer.py sightseeing/trainer/build_model.py ./
ENV PYTHONUNBUFFERED=1 TRAIN_DATA=/app/data REAL_DATA=/app/real
CMD ["python", "trainer.py"]
