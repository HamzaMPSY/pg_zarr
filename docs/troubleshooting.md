# Troubleshooting

## PostgreSQL cannot find an extension

If `CREATE EXTENSION` reports a missing control file, compare the version of the running database with the installation target.

```sh
psql -X -d postgres -c 'SHOW server_version'
pg_config --version
pg_config --sharedir
pg_config --pkglibdir
```

Look for `pg_zarr.control` under `extension/` in the shared directory. Use [the local installer](install.md) with the `pg_config` belonging to the running server. PostGIS must also be installed for that server to run the spatial examples. A client-only PostgreSQL package lacks server headers and `initdb`.

If the extension loads but a new function is missing, check whether the database predates your build. Try a fresh database. Dropping an extension can remove dependent objects.

## Compose will not start

- **No configuration file**. Run from the repository root on `main`. Check that `compose.yaml` exists.
- **Cannot connect to the daemon**. Start Docker or the Podman machine, then check `docker info` or `podman info`.
- **Unknown compose command**. Install the Docker Compose plugin or use the standalone `docker-compose` command. Podman needs a Compose provider on the path.
- **Database unavailable**. The demo exits on completion. Start the [persistent service](docker.md#keep-a-database) and check `docker compose --profile persistent logs db` or `podman compose --profile persistent logs db`. Connect through `compose exec` inside the container.

## The local demo fails at initdb

Use a non-root operating-system account. The script needs the full PostgreSQL server installation and a writable temporary directory. The database superuser it creates belongs only to the temporary cluster.

## A remote query fails

- **Permission denied**. Check the PostgreSQL role, table grants and the database process's access to the store.
- **Cannot inspect an HTTPS server**. Get the exact path from the publisher and [declare the table directly](first-query.md#run-the-sql-yourself).
- **Unexpected status or missing metadata**. Check the object root and array path. A data portal URL may return HTML or redirect to a login page. Test a known public store from the same database to distinguish connectivity from dataset issues.
- **Certificate error**. Check the database host's trust store and the hostname. See [S3 on macOS](usage.md#enable-the-wrapper). The disposable container demo disables networking.
- **Connection refused on localhost**. The persistent container accepts Unix socket connections inside the container only.

## A result is empty or the average looks wrong

1. Check the time origin and units. A physical index starts at zero. A timestamp represents an instant.
2. Compare your bounds to the grid. Some longitude axes run from 0 to 360 degrees. Verify the geometry's SRID before transforming it.
3. Check `count` and `valid_count` separately. A small field can contain no grid centers. Each covered center contributes the same weight.
4. Inspect the variable's units and [missing-data attributes](usage.md#decode-packed-scientific-values). A raw fill number can count as a measurement until an applicable masking rule is enabled.

## A query downloads more than expected

Use `EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)` on a small selection. Compare chunk shape, selected chunks, data requests and coordinate requests. An entire spatial plane can share one chunk. Project only columns you need and try [batching nearby fields](performance.md). Plain `EXPLAIN` avoids network reads and cannot show actual counts.
