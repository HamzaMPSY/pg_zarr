# Query a public Zarr cube with SQL

How warm was it at noon in the Netherlands and each of its twelve
provinces? If you already have the boundaries in PostGIS, you can answer
that question in one SQL call. PostgreSQL reads the weather data from
the public ERA5 store over HTTPS. You can leave the cube in its original
format and keep your boundaries in the database.

At 12:00 UTC on 12 August 2024, the Netherlands boundary contained **86
valid grid centers**. Their mean air temperature at two metres was
**27.24 °C**. This is an unweighted mean of the values at those centers.
A narrow polygon can contain no centers at all.

## Try it with two rectangles

Use a fresh development database with [PostGIS and pg_zarr installed](install.md).
For the version measured here, check out commit `6d4d647` after cloning
and before building the extension. The database server needs outbound HTTPS access.
Run the following command as a PostgreSQL superuser from the repository root.

```sh
psql -X -v ON_ERROR_STOP=1 -d postgres -f benchmarks/era5/query.sql
```

The [SQL file](https://github.com/HamzaMPSY/pg_zarr/blob/dev/benchmarks/era5/query.sql)
creates a server pointing to ERA5 and a foreign table for the
`2m_temperature` array. These definitions tell PostgreSQL where to read.
The script adds two example polygons, runs the query below and rolls
back its changes. It needs neither Python nor a cloud account.

| Area | Time (UTC) | Valid centers | Mean °C |
| --- | --- | ---: | ---: |
| East | 2024-08-12 12:00 | 9 | 28.75 |
| West | 2024-08-12 12:00 | 9 | 27.91 |

## Use your own boundaries

Replace the example `areas` table with a table or view containing a unique
`name` and a `geom` column of polygons or multipolygons in EPSG:4326.
For this example use areas east of Greenwich because ERA5 stores longitude
from 0 to 360 degrees. Grant readers `USAGE` on the foreign server and
`SELECT` on the tables they need.

```sql
WITH regions AS (
  SELECT array_agg(name ORDER BY name) AS names,
         array_agg(ST_AsEWKB(geom) ORDER BY name) AS shapes
  FROM areas
)
SELECT r.names[s.region_index] AS area, s.time, s.valid_count,
       round((s.avg - 273.15)::numeric, 2) AS mean_c
FROM regions r
CROSS JOIN LATERAL zarr_zonal_stats_batch_by_time(
  'air_temperature', r.shapes, 1092348, 1092349
) AS s
ORDER BY area;
```

Both arrays use the same order so each result keeps its name. The last two
arguments select the hour by index. The end index is exclusive. Replace
`1092349` with `1092372` for [24 hours in one call](earth.md#one-day-for-13-regions).
ERA5 stores temperature in kelvin. The query subtracts 273.15 after computing
the mean.

## How SQL compared with Python

We read that same hour over HTTPS for the Netherlands and twelve provinces
using [PDOK boundaries](https://api.pdok.nl/kadaster/brk-bestuurlijke-gebieden/ogc/v1/collections).
All five setups queried the original Zarr objects directly. All **650
regional results** matched, including counts, timestamps, minima, maxima,
sums and means. The table shows median seconds for five first queries and
five immediate repeats per setup.

| Reader | First | Repeat | GETs first / repeat |
| --- | ---: | ---: | ---: |
| PostgreSQL, default | 2.973 s | 2.946 s | 20 / 20 |
| PostgreSQL, consolidated metadata | 1.286 s | 1.342 s | 5 / 5 |
| PostgreSQL, consolidated with HTTPS reuse | 1.305 s | 1.166 s | 5 / 5 |
| xarray with Dask | 1.300 s | 0.931 s | 5 / 4 |
| Zarr-Python | 1.287 s | 0.891 s | 5 / 4 |

The largest difference was between default SQL and consolidated SQL.
The latter can negotiate HTTP/2 and read coordinates concurrently. It
replaced 16 metadata requests with one request for a manifest, which
added 130,712 bytes. Each query still fetched three
coordinate objects and the same **2,329,659 bytes** of compressed temperature
data. This store puts the entire global grid for one hour in one chunk.
Even the two small rectangles require that chunk.

[Reusing the HTTPS connection](usage.md#reuse-an-https-connection-between-polygon-queries)
reduced the SQL repeat median by **13.1%** against the same manifest mode.
It finished sooner in all five repeat pairs. This option also uses a
single-threaded network runtime, so the timing cannot isolate the cost of a
TLS handshake. Python was faster on repeats. Both Python clients kept the
dataset open and reused parsed metadata. SQL checked permissions and fetched
the manifest each time.

The example SQL uses the default settings. For a versioned dataset where
the manifest and chunks are published together, you can try these options
after creating the server and table, before running the query.

```sql
ALTER FOREIGN TABLE air_temperature OPTIONS (ADD consolidated_v2 'true');
ALTER SERVER era5_demo OPTIONS (ADD reuse_https_connections 'true');
```

The public ERA5 store can change. A [stale manifest](usage.md#use-a-consolidated-zarr-v2-snapshot)
can give incorrect answers. The benchmark checks the selected hour against
the original compressed object. It also checks the five object generations
before and after the run. This cannot establish that the whole store is an
immutable snapshot.

## Repeat the comparison

Only the comparison needs Python. Install [uv](https://docs.astral.sh/uv/)
and use the same checkout for the [comparison script](https://github.com/HamzaMPSY/pg_zarr/blob/dev/examples/earth/compare.py)
and the installed release build. Run as a non-root operating system user
with `pg_config` on your path. The script starts a disposable database on
a private Unix socket, fetches the boundaries once and checks the results
before printing JSON.

```sh
uv run --python 3.11 --script examples/earth/compare.py > comparison.json
python3 benchmarks/era5/report.py comparison.json --save my-run
```

Add `--rounds 1` after `compare.py` for a quick check. Use the default
five rounds for a balanced run. Choose a new output file and directory
for each run. The report saves all individual measurements in `trials.csv`
and one copy of the matching results, source identifiers, geometry hash and
software versions in `run.json`. Compare the hashes, generations and versions
before comparing timings from two runs.

### What the timer includes

- Every method runs in each position once. A pair starts with a new
  PostgreSQL connection or Python dataset handle. The repeat immediately
  reuses it. Each SQL pair has its own backend. Every query reads the four
  array chunks over the network.
- Timing includes fetching objects, decoding, testing cell centers and
  returning 13 summaries. It includes the SQL round trip on a local socket
  and opening the Python dataset. It excludes database startup, connection
  and table setup, imports, boundary download and preparation, independent
  checks and writing the report.
- PostgreSQL allows four simultaneous reads. The [Python readers](https://github.com/HamzaMPSY/pg_zarr/blob/dev/examples/earth/readers.py)
  share a four-worker HTTPS adapter and use NumPy and Shapely for the
  regional reductions. Python can request the known data chunk alongside
  its coordinates. PostgreSQL validates coordinates before deciding which
  chunks intersect the polygons.
- GETs count object requests. Bytes count encoded response bodies. The
  figures exclude HTTP headers, TLS traffic and verification downloads.
  We left provider and operating system caches alone.

The [timings](https://github.com/HamzaMPSY/pg_zarr/blob/dev/benchmarks/era5/2026-12-31/trials.csv)
and [inputs and results](https://github.com/HamzaMPSY/pg_zarr/blob/dev/benchmarks/era5/2026-12-31/run.json)
are from [revision 6d4d647](https://github.com/HamzaMPSY/pg_zarr/commit/6d4d647cc577c1ea48faf6e83031bec7ddf379c7)
on one ARM64 Mac with PostgreSQL 14.13 and PostGIS 3.5.3. Five rounds
on this layout cannot predict tail latency, concurrent traffic or
[performance on satellite tiles](earth.md#sentinel-2-results-with-concurrent-reads).
