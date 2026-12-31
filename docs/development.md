# Building and testing pg_zarr

Use a local development PostgreSQL installation that your account can write to. pgrx creates a test cluster but installs libraries and SQL files into the PostgreSQL installation selected by `pg_config`. The test build exposes test-only SQL functions. Reinstall the normal build after testing.

## Toolchain

- Rust 1.97.1 or newer with rustfmt, Clang and libclang, CMake, Make, and a C/C++ compiler.
- PostgreSQL with server headers. The crate has features for versions 14 through 18. Select one major version at a time.
- PostGIS for spatial integration tests, plus [uv](https://docs.astral.sh/uv/) for the isolated Python test environment.

```sh
pg_config --version
cargo install cargo-pgrx --version 0.19.2 --locked
# Replace 16 with your PostgreSQL major version throughout.
cargo pgrx init --pg16 "$(command -v pg_config)"
cargo fmt --all --check
cargo build --locked --no-default-features --features pg16
```

On macOS, older PostgreSQL installations sometimes reference a removed macOS SDK. If the pgrx build reports a missing sysroot or `stdio.h`, point both bindgen and the C compiler to the current Xcode SDK in your shell.

```sh
export SDKROOT="$(xcrun --sdk macosx --show-sdk-path)"
export BINDGEN_EXTRA_CLANG_ARGS="-isysroot $SDKROOT -I$SDKROOT/usr/include"
export CFLAGS="-isysroot $SDKROOT"
# For Homebrew LLVM
export LIBCLANG_PATH="$(brew --prefix llvm)/lib"
```

For CMake 4, set `CMAKE_POLICY_VERSION_MINIMUM=3.5` if a bundled native dependency requests legacy compatibility.

## Run tests

```sh
uv run tests/run.py pg16
cargo pgrx install --pg-config "$(command -v pg_config)"
```

The runner starts a temporary S3 emulator (Moto on 127.0.0.1:8000) and an anonymous HTTP server (127.0.0.1:8787). The tests historically named `minio` run against the S3 API. No Docker, real cloud credentials or external datasets are needed. The fixtures include deliberately absent and malformed chunks.

For a quick local check without either endpoint, run `cargo pgrx test pg16 zarr_local_ zarr_registered_`. To test the installed extension through psql, follow the [demo instructions](install.md).

## Source map

- [src/lib.rs](https://github.com/HamzaMPSY/pg_zarr/blob/main/src/lib.rs) registers the foreign data wrapper at installation.
- [src/zarr/zarr_fdw.rs](https://github.com/HamzaMPSY/pg_zarr/blob/main/src/zarr/zarr_fdw.rs) turns PostgreSQL scans into chunk selections and rows.
- [src/zarr/store.rs](https://github.com/HamzaMPSY/pg_zarr/blob/main/src/zarr/store.rs) handles storage, ownership checks and request bounds.
- [src/zarr/spatial/](https://github.com/HamzaMPSY/pg_zarr/tree/main/src/zarr/spatial/) handles CRS discovery, geometry transforms and spatial sampling.
- [vendor/](https://github.com/HamzaMPSY/pg_zarr/tree/main/vendor/) holds the FDW framework and procedural macro sources. See [NOTICE](https://github.com/HamzaMPSY/pg_zarr/blob/main/NOTICE) before refreshing these crates. The planner, executor and aggregate interfaces contain local changes.

## Check the container image

The [CI template](https://github.com/HamzaMPSY/pg_zarr/blob/main/ci/demo.yml) runs the following checks. Use `podman compose` with a running Podman engine if you prefer.

```sh
docker compose config --quiet
docker compose run --rm --build -T demo
docker compose run --rm -T demo python3 -B benchmarks/parcels.py --runs 0
docker compose run --rm -T demo python3 -B benchmarks/parcels.py --runs 0 --scattered
```

The last two commands compare results and request counts on generated data over the container's loopback interface. For public data, use the [HTTPS benchmark](earth.md#direct-https-benchmark).

## Build the documentation

From the checkout, use Python 3.12 and [uv](https://docs.astral.sh/uv/) to run the same strict build as Read the Docs.

```sh
uv run --python 3.12 --with-requirements docs/requirements.txt mkdocs build --strict
uv run --python 3.12 --with-requirements docs/requirements.txt mkdocs serve
```

Open the local URL printed by the server. The build writes to `.dev/docs/site/`. The separate interactive grid lives in `site/`. Add new pages to the navigation in `mkdocs.yml` and keep the checkout links on the same branch as the examples.
