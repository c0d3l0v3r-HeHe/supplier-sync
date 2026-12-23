# The trainer: Python + scikit-learn, and the worker binary for `worker texts` / `worker features`, so models are trained on
# exactly the features the live matcher computes. Built from the repository root (see docker-compose.yml).
FROM rust:1-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make zlib1g-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY worker/Cargo.toml worker/Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo build --release && rm -rf src target/release/deps/worker-*
COPY worker/src ./src
RUN touch src/main.rs && cargo build --release

FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends zlib1g && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY trainer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=build /src/target/release/worker /usr/local/bin/worker
COPY worker/model ./model
COPY databases/real/osm_wikidata ./real/osm_wikidata
COPY databases/tbo/db/models.sql ./models.sql
COPY trainer/matchlib.py trainer/trainer.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "trainer.py"]
