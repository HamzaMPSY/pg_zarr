# pg_zarr

Query Zarr arrays from PostgreSQL and calculate point samples and polygon statistics with PostGIS. Keep the chunks in object storage or a local directory and join the results to tables you already have.

**Ten neighboring parcels took 27 HTTP requests in one batch, down from 262 separate requests.** A consolidated Zarr v2 snapshot brought that to 8. [Reproduce the measurements](docs/performance.md) on the included fixtures.

**A polygon with a hole covered 12.1 million Sentinel-1 pixel centers.** Median local Zarr writing and SQL time fell from 36.77 s to 5.31 s on a development build. [Run the benchmark](docs/earth.md#repeat-a-local-benchmark) and compare the results against Shapely.

**Try the interactive grid** by opening [site/index.html](site/index.html) in a local checkout. Draw a parcel, switch time steps and copy the PostGIS query. The offline example uses the same 60 values as the SQL demo. When served over HTTP or HTTPS, the grid also offers a link to your selection.

![PostGIS selection of nine Zarr cells across two chunks, with a mean of 122 and the matching SQL](site/preview.png)

## Query real Sentinel and weather data

[Run the direct HTTPS benchmark](docs/earth.md#direct-https-benchmark) to measure public Sentinel-1, Sentinel-2 and ERA5 reads **inside PostgreSQL**. It reports the request count, transferred object bytes and elapsed time, then checks every result against independently decoded remote chunks.

```sh
uv run --python 3.11 --script examples/earth/https.py --repeat 3 > remote-results.json
```

[Try the Earth observation guide](docs/earth.md) for a country and nine districts, 1,000 farm fields, hourly provincial temperature or your own GeoJSON polygons. With pg_zarr, PostGIS and uv installed, run the following from the checkout.

```sh
# Sentinel-1 VV and Sentinel-2 NDVI for San Marino and its districts
uv run --python 3.11 --script examples/earth/run.py --case san-marino --verify

# NDVI across two overlapping Sentinel-2 tiles near Amsterdam
uv run --python 3.11 --script examples/earth/run.py --case mosaic --verify

# ERA5 temperature for the Netherlands and all twelve provinces
uv run --python 3.11 --script examples/earth/run.py --case netherlands --hours 3 --verify
```

The FDW reads [the global ERA5 Zarr store](examples/earth/remote.sql) directly. The example converts bounded Sentinel GeoTIFF windows to local Zarr. Each polygon uses the original grid's cell centers. Run `--self-check` for an offline test after dependency installation.

## One scan for many parcels

For a table of parcels with unique IDs, send their polygons together. Each input gets a separate result, including overlaps. The batch reads each selected data chunk once and skips the chunks between distant parcels.

```sql
WITH input AS (
    SELECT array_agg(id ORDER BY id) AS ids,
           array_agg(ST_AsEWKB(geom) ORDER BY id) AS regions
    FROM parcels
)
SELECT input.ids[s.region_index] AS id, s.valid_count, s.avg
FROM input CROSS JOIN LATERAL zarr_zonal_stats_batch(
    'public.temperature', input.regions, '{"time":{"index":1}}'
) AS s
ORDER BY id;
```

This selects the second time step and averages cells whose centers fall inside each parcel or on its boundary. PostGIS transforms each polygon into the array's coordinate reference system. [Compare HTTP requests and execution times](docs/performance.md) for ten neighboring and ten scattered parcels.

**Status** · Early development · Read-only · Apache 2.0

## Try it locally

From a checkout, run the self-checking PostgreSQL 15 and PostGIS example with either command. The first build compiles the extension. The container uses a temporary database and exposes no port. See the [container guide](docs/docker.md).

```sh
docker compose run --rm --build demo
# Or use Podman with a running engine and a Compose provider
podman compose run --rm --build -T demo
```

### Build from source

You need Rust 1.97.1 or newer, PostgreSQL server headers and `pg_config`, Clang with libclang, CMake, and a C/C++ build toolchain. Install PostGIS for the spatial examples. The PostgreSQL server must be able to read the fixture directory.

```sh
git clone https://github.com/HamzaMPSY/pg_zarr.git
cd pg_zarr
cargo install cargo-pgrx --version 0.19.2 --locked
# For PostgreSQL 16. Match the flag to the pg_config you intend to use.
cargo pgrx init --pg16 "$(command -v pg_config)"
cargo pgrx install --release --pg-config "$(command -v pg_config)"
```

These additions target fresh extension installs. Replacing a shared library alone will not register the new SQL function in an existing database. The extension version is unchanged and there is no upgrade script yet.

After installation, run a self-check against the included fixtures. The Python 3 runner starts a temporary PostgreSQL cluster on a private Unix socket and shuts it down when finished. It uses the same `pg_config` that appears first on your path.

```sh
python3 examples/run.py
# Include point sampling and polygon statistics
python3 examples/run.py --spatial
```

The bundled v2 cube has 60 cells, including eight fill values. The spatial example samples **111** at the selected point and averages **122** across nine cells. The batch returns **−7.5**, **122** and **105.5** for three parcels. The filtered query reads one of four chunks. See [the SQL](examples/demo.sql) for the queries and the `EXPLAIN ANALYZE` checks.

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
| Arrays | Zarr v2 with optional consolidated metadata and a subset of v3, including indexed shards, named dimensions and numeric coordinates |
| Codecs | Raw bytes, gzip, zlib, Blosc/LZ4, Zstandard and supported v3 pipelines with CRC32C |
| Execution | Coordinate filtering, chunk pruning, bounded prefetch, query-local caching and simple scalar aggregates |
| Scientific data | CF time and packed values, missing chunks, explicit OME-Zarr 0.5 multiscale levels |
| PostGIS | Point samples, covered cells, individual and batched zonal statistics and time ranges on rectilinear grids |

Each foreign table reads one value array. Polygon coverage uses cell centers without area weighting. Curvilinear grids, interpolation and writes are outside the current scope. See the [function and format reference](docs/usage.md) for exact constraints.

## Development

The extension builds with pgrx. The two [vendored Rust crates](vendor/) contain the adapted FDW framework, including the planner and execution hooks used by Zarr. No separate `wrappers` extension, Supabase account or external checkout is required. See [NOTICE](NOTICE) for provenance.

[Build and test instructions](docs/development.md) · [Runnable SQL](examples/demo.sql) · [Report a problem](https://github.com/HamzaMPSY/pg_zarr/issues)
