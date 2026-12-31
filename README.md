# pg_zarr

Query Zarr arrays from PostgreSQL and calculate point samples and polygon statistics with PostGIS. Keep the chunks in object storage or a local directory and join the results to tables you already have.

```sql
SELECT p.id, s.valid_count, s.avg
FROM parcels AS p
CROSS JOIN LATERAL zarr_zonal_stats(
    'public.temperature',
    ST_AsEWKB(p.geom),
    '{"time":{"index":1}}'
) AS s;
```

This query selects the second time step and averages the cells whose centers fall inside each parcel or on its boundary. PostGIS transforms the polygon into the array's coordinate reference system. Each function call scans its own selection.

**Status** · Early development · Read-only · Apache 2.0

## Try it locally

You need Rust 1.97.1 or newer, PostgreSQL server headers and `pg_config`, Clang with libclang, CMake, and a C/C++ build toolchain. Install PostGIS for the spatial examples. The PostgreSQL server must be able to read the fixture directory.

```sh
git clone https://github.com/HamzaMPSY/pg_zarr.git
cd pg_zarr
cargo install cargo-pgrx --version 0.19.2 --locked
# For PostgreSQL 16. Match the flag to the pg_config you intend to use.
cargo pgrx init --pg16 "$(command -v pg_config)"
cargo pgrx install --release --pg-config "$(command -v pg_config)"
```

After installation, run a self-check against the included fixtures. The Python 3 runner starts a temporary PostgreSQL cluster on a private Unix socket and shuts it down when finished. It uses the same `pg_config` that appears first on your path.

```sh
python3 examples/run.py
# Include point sampling and polygon statistics
python3 examples/run.py --spatial
```

The bundled v2 cube has 60 cells, including eight fill values. The spatial example samples **111** at the selected point and averages **122** across nine cells. The filtered query reads one of four chunks. See [the SQL](examples/demo.sql) for the queries and the `EXPLAIN ANALYZE` checks.

## Connect a dataset

```sql
CREATE EXTENSION pg_zarr;

CREATE SERVER climate FOREIGN DATA WRAPPER zarr_fdw
  OPTIONS (store_url 'file:///srv/zarr/climate.zarr');

SELECT path, dimensions, shape, chunks, dtype, units
FROM zarr_inspect('climate');

-- Adapt these columns and the array path to the inspection results.
CREATE FOREIGN TABLE temperature (
    time timestamptz, y double precision, x double precision, value real
) SERVER climate OPTIONS (array_group 'nested/raw', time_from_attrs 'true');

EXPLAIN (ANALYZE, COSTS OFF)
SELECT count(*), avg(value)
FROM temperature
WHERE x BETWEEN 110 AND 130 AND y = 20;
```

Only superusers can configure and own foreign servers. Grant readers access to trusted datasets. The [reference](docs/usage.md) covers S3 credentials, HTTPS restrictions, local directory permissions, SQL types and scientific decoding.

## What works

| Area | Supported |
| --- | --- |
| Storage | Local directories, S3-compatible stores, anonymous HTTPS object reads |
| Arrays | Zarr v2 and a subset of v3, including indexed shards, named dimensions and numeric coordinates |
| Codecs | Raw bytes, gzip, zlib, Blosc/LZ4, Zstandard and supported v3 pipelines with CRC32C |
| Execution | Coordinate filtering, chunk pruning, bounded prefetch, query-local caching and simple scalar aggregates |
| Scientific data | CF time and packed values, missing chunks, explicit OME-Zarr 0.5 multiscale levels |
| PostGIS | Point samples, covered cells, zonal statistics and time ranges on rectilinear grids |

Each foreign table reads one value array. Polygon coverage uses cell centers without area weighting. Curvilinear grids, interpolation and writes are outside the current scope. See the [function and format reference](docs/usage.md) for exact constraints.

## Development

The extension builds with pgrx. The two [vendored Rust crates](vendor/) contain the adapted FDW framework, including the planner and execution hooks used by Zarr. No separate `wrappers` extension, Supabase account or external checkout is required. See [NOTICE](NOTICE) for provenance.

[Build and test instructions](docs/development.md) · [Runnable SQL](examples/demo.sql) · [Report a problem](https://github.com/HamzaMPSY/pg_zarr/issues)
