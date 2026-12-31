# Install with Docker or Podman

Both engines build the same PostgreSQL 15 image with PostGIS and pg_zarr. Choose **demo** to check the installation and exit. Choose **db** to save tables and query public stores. Neither service installs anything into your host PostgreSQL.

## Prepare the checkout

```sh
git clone --branch dev https://github.com/HamzaMPSY/pg_zarr.git
cd pg_zarr
```

Use [Docker with Compose](https://docs.docker.com/compose/install/) or [Podman](https://podman.io/docs/installation) with a Compose provider. Check the engine you plan to use.

### Docker

```sh
docker info
docker compose version
```

With standalone Compose, use `docker-compose` wherever this guide uses `docker compose`.

### Podman

On macOS or Windows, run `podman machine list`. Run `podman machine init` only if you have no machine, then `podman machine start` if it is stopped. Linux can run Podman directly.

```sh
podman info
podman compose version
```

The second command needs a provider such as `docker-compose` or `podman-compose`. If it fails, [check the provider](troubleshooting.md#compose-will-not-start).

## Run the demo

Choose one command. The first build downloads dependencies and compiles Rust code. It can take several minutes.

**Docker**

```sh
docker compose run --rm --build -T demo
```

**Podman**

```sh
podman compose run --rm --build -T demo
```

The demo runs [a SQL script](https://github.com/HamzaMPSY/pg_zarr/blob/dev/examples/demo.sql) on a 60-cell grid. Look for a point value of **111** and a mean of **122** across nine cells. An incorrect result stops the script with an error.

The service runs without external networking. It rolls back its work, stops PostgreSQL and removes the temporary database. The engine keeps the image and build cache.

If you only need the demo and have no Compose provider, use the engine directly. Replace `docker` with `podman` in both commands for Podman.

```sh
docker build -t pg-zarr-demo .
docker run --rm --network none --read-only --tmpfs /tmp:mode=1777 \
  --cap-drop ALL --security-opt no-new-privileges pg-zarr-demo
```

## Keep a database

The optional `db` service stores PostgreSQL files in a named volume called `pgdata` within your Compose project. It allows outbound requests for remote Zarr data. It accepts local connections from the matching OS user through a Unix socket inside the container. No TCP port is open.

Start the service and wait for `pg_isready` to report **accepting connections**. Repeat the second command if the first startup is still initializing the database.

**Docker**

```sh
docker compose --profile persistent up -d --build db
docker compose --profile persistent exec -T db pg_isready -U postgres -d postgres
docker compose --profile persistent exec db psql -X -d postgres
```

**Podman**

```sh
podman compose --profile persistent up -d --build db
podman compose --profile persistent exec -T db pg_isready -U postgres -d postgres
podman compose --profile persistent exec db psql -X -d postgres
```

At the `postgres=#` prompt, enable the extensions and check their versions.

```sql
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS pg_zarr;
SELECT extname, extversion FROM pg_extension
WHERE extname IN ('pg_zarr', 'postgis');
```

Try [a weather query over HTTPS](first-query.md#run-the-sql-yourself) or [a parcel average](parcels.md) in this session. You can also run the included scripts from the same prompt.

```text
\set fixtures /demo/tests/fixtures
\set spatial on
\i /demo/examples/demo.sql
\i /demo/examples/earth/remote.sql
```

Each script uses a transaction and rolls it back. Your previous extension installation remains. Type `\q` to return to the shell.

## Stop and restart

Use the same project directory each time. The commands below preserve the named volume. The `-v` option to `down` would delete it and all your database contents.

**Docker**

```sh
docker compose --profile persistent down
docker compose --profile persistent up -d db
```

**Podman**

```sh
podman compose --profile persistent down
podman compose --profile persistent up -d db
```

Reconnect with the `exec` command above. After changing the source, rebuild with `up -d --build db`. New SQL functions may require a fresh database because this development version has no upgrade script.

The image includes the SQL scripts and small fixtures. The full Python [Sentinel and ERA5 benchmarks](earth.md) use a local PostgreSQL installation. See [development](development.md) for running additional container checks.
