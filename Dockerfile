# Keep the server and its development files on the same Debian major.
FROM rust:1.97.1-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends \
        clang cmake libclang-dev postgresql-server-dev-15 \
    && rm -rf /var/lib/apt/lists/*

# Compile a smoke-test build without debug symbols to keep memory use low.
ENV CARGO_PROFILE_DEV_DEBUG=0 CARGO_BUILD_JOBS=2
RUN cargo install cargo-pgrx --version 0.19.2 --locked --debug \
    && cargo pgrx init --pg15 /usr/bin/pg_config

WORKDIR /build
COPY Cargo.toml Cargo.lock pg_zarr.control ./
COPY .cargo/config.toml .cargo/config.toml
COPY vendor/ vendor/
COPY src/ src/
RUN cargo fetch --locked \
    && CARGO_NET_OFFLINE=true cargo pgrx package --debug --pg-config /usr/bin/pg_config \
        --no-default-features --features pg15 --out-dir /package

FROM debian:bookworm-slim
# Disable the Debian default cluster. Both services initialize their own.
RUN apt-get update && apt-get install -y --no-install-recommends postgresql-common \
    && echo 'create_main_cluster = false' > /etc/postgresql-common/createcluster.conf \
    && apt-get install -y --no-install-recommends \
        ca-certificates libpq-dev postgresql-15 postgresql-15-postgis-3 postgresql-15-postgis-3-scripts python3 \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -m 0700 -o postgres -g postgres /var/lib/postgresql/pg-zarr \
    && test -x "$(pg_config --bindir)/initdb"
COPY --from=builder /package/ /
WORKDIR /demo
COPY LICENSE NOTICE ./
COPY examples/run.py examples/demo.sql examples/start-db.sh examples/
COPY examples/earth/remote.sql examples/earth/
COPY tests/fixtures/ tests/fixtures/
COPY tests/http_server.py tests/
COPY benchmarks/parcels.py benchmarks/
USER postgres
CMD ["python3", "examples/run.py", "--spatial"]
