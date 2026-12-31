# Run the PostGIS demo in Docker

From a checkout with Docker and the Compose plugin installed, run

```sh
docker compose run --rm --build demo
```

With a running Podman engine and a Compose provider, the equivalent command is
`podman compose run --rm --build -T demo`.

The first build downloads the images, Debian packages and Rust dependencies
and compiles the extension. Allow several minutes. The image uses PostgreSQL
15, PostGIS and a development build of pg_zarr without debug symbols. Use a
release build for performance measurements.

The container runs [the spatial demo](../examples/demo.sql) as the `postgres`
OS user. Look for a point value of **111** and a nine-cell mean of **122**.
The script checks the values, rolls back the SQL transaction and shuts down
the temporary database. A failed assertion returns a nonzero exit code.

The database listens on a private Unix socket. Compose disables external
network access at runtime and provides writable temporary space in memory. No host directory
is mounted, no database port is published and no credentials are needed.
`--rm` removes the container after the run. Docker retains the image and build
cache locally.

## Verification

The [CI workflow template](../ci/demo.yml) checks the Compose settings,
runs the demo without an interactive terminal, then checks parcel queries on
both nearby and widely scattered polygons. To enable it on GitHub, install it
as `.github/workflows/demo.yml` with a workflow-authorized account. Until then,
run the same checks locally.

```sh
docker compose config --quiet
docker compose run --rm --build -T demo
docker compose run --rm -T demo python3 -B benchmarks/parcels.py --runs 0
docker compose run --rm -T demo python3 -B benchmarks/parcels.py --runs 0 --scattered
```

The two [parcel checks](../benchmarks/parcels.py) serve generated fixtures on
the container's internal loopback interface. They verify matching results and
request counts. `--runs 0` skips repeated timing trials. Both checks reuse the
demo image from the preceding build.

If Compose is installed as a standalone executable, use `docker-compose`
in place of `docker compose`. With pg_zarr and PostGIS already installed
locally, `python3 examples/run.py --spatial` exercises the same SQL using the
PostgreSQL installation selected by `pg_config`.
