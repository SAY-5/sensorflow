# Stage 1 — build the Rust ingest daemon.
FROM rust:1.82-slim AS rust-build
WORKDIR /src
COPY Cargo.toml ./
COPY crates ./crates
RUN cargo build --release --bin sensord

# Stage 2 — Python analyzer image (the sensord binary lives next to it
# so a single container can run the smoke pipeline; production deploys
# split them into separate pods).
FROM python:3.11-slim AS final
WORKDIR /app
COPY --from=rust-build /src/target/release/sensord /usr/local/bin/sensord
COPY python/pyproject.toml python/README.md ./
COPY python/sensorflow ./sensorflow
RUN pip install --no-cache-dir -e . && \
    useradd -m -u 1001 sensor
USER sensor
ENTRYPOINT ["python", "-m", "sensorflow"]
