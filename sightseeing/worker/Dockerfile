FROM rust:1-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make zlib1g-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
# build the dependencies on their own first, so a change in src/ does not rebuild Kafka's client
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo build --release && rm -rf src target/release/deps/tour_worker-*
COPY src ./src
RUN touch src/main.rs && cargo test --release && cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends zlib1g && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/tour-worker /app/tour-worker
COPY model/tour_model.json /app/tour_model.json
ENTRYPOINT ["/app/tour-worker"]
CMD ["match"]
