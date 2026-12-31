# Country, administrative region and field statistics from Earth observation data

Use the [direct HTTPS benchmark](#direct-https-benchmark) to measure PostgreSQL queries against remote Zarr objects. The [calibrated imagery examples](#local-window-examples) calculate NDVI and terrain-corrected radar statistics using temporary local windows. Both workflows use public read access without a cloud account.

## Prerequisites

Use a non-root account with [pg_zarr and PostGIS installed](install.md) for the PostgreSQL selected by `pg_config`. Install [uv](https://docs.astral.sh/uv/) for the pinned Python dependencies. Start from the repository root. Each run starts a disposable database on a private Unix socket and removes it on exit. The script writes JSON to stdout and progress to stderr. Choose new output filenames to avoid overwriting results with shell redirection.

## Direct HTTPS benchmark

For a short SQL example and a timed comparison with Python, see
[SQL and Python on the same Zarr cube](direct-sql.md).

Rebuild and install the extension from this revision before running the [benchmark](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/earth/https.py). By default, the Zarr servers point directly to public HTTPS roots. PostgreSQL fetches the metadata, coordinates and selected chunks. Each repetition issues fresh queries. There is no local Zarr copy, loopback proxy or fallback. The temporary PostgreSQL instance holds catalog entries and query results.

```sh
uv run --python 3.11 --script examples/earth/https.py --repeat 3 > remote-results.json

# Select a smaller workload
uv run --python 3.11 --script examples/earth/https.py --cases fields weather --fields 100 --hours 1
```

By default the script runs `radar`, `fields`, `areas` and `weather` with 1,000 fields, three hours and one pass. Choose 1–5 repetitions. Add [`series`](#one-day-for-13-regions) to compare hourly calls with a single time range. The timer includes SQL execution, network reads and fetching and merging results. It excludes starting PostgreSQL, obtaining boundaries, preparing EWKB and independent verification. Provider or operating-system caches can affect repeated timings. The report shows each SQL scan, including the total number of FDW object GETs, the subset for data chunks and the encoded object bytes. These exclude transport overhead. The [reference checks](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/earth/https_reference.py) fetch additional objects outside the timer.

- **radar** reads [Sentinel-1 VV GRD](https://stac.browser.user.eopf.eodc.eu/collections/sentinel-1-l1-grd/items/S1C_IW_GRDH_1SDV_20260831T054908_20260831T054933_009235_012594_EF8F) in sensor coordinates. The 2,048 × 2,048 window uses half-open index ranges [8192, 10240) on azimuth time and [12288, 14336) on ground range. The query captures the aggregate and `EXPLAIN ANALYZE` counters in one scan. Geographic polygon statistics require a geocoded radar product.
- **fields** and **areas** query the [Sentinel-2 L2A red band](https://stac.browser.user.eopf.eodc.eu/collections/sentinel-2-l2a/items/S2C_MSIL2A_20260625T103621_N0512_R008_T31UFU_20260625T140409) at 10 m. The STAC item declares EPSG:32631. The verifier checks both coordinate vectors against that grid. The large polygon and multipart fixture are split at easting 681,920 m, a chunk edge between centers, to respect the ten-million-candidate limit per batch. The output merges counts and sums across the split.
- Both satellite tests measure raw unsigned digital numbers (DN), including zeros. They do not apply cloud masks or radiometric calibration. These values cannot be interpreted as NDVI or terrain-corrected VV. The [EOPF sample service](https://zarr.eopf.copernicus.eu/services.html) hosts the native Zarr products. The pinned objects may change or expire.
- **weather** queries [ERA5](https://github.com/google-research/arco-era5) hourly 2 m air temperature in kelvin directly on the geographic grid for the Netherlands and twelve provinces. The start is August 12, 2024 at noon UTC. Select 1–24 hours. These outlines lie east of Greenwich within the source's 0–360° longitude domain.

### Read ERA5 through the S3 client

Use `--weather-backend s3` to read the same public weather objects with
the anonymous S3 client. The server sends path-style requests over HTTPS
to Google Cloud Storage. You do not need an AWS account or access keys.
This switch applies to `series` and `weather`. Sentinel data and the
independent reference checks always use HTTPS directly.

```sh
uv run --python 3.11 --script examples/earth/https.py --cases series --hours 24 > https-day.json
uv run --python 3.11 --script examples/earth/https.py --cases series --hours 24 --weather-backend s3 > s3-day.json
```

The two reports should agree on all 312 hourly results. Check the
reported backend and the data requests as well.

```sh
python3 - <<'PYTHON'
import json

with open("https-day.json") as direct, open("s3-day.json") as anonymous:
    a, b = [json.load(f)["layers"][0] for f in (direct, anonymous)]
if a["regions"] != b["regions"] or len(a["regions"]) != 312:
    raise SystemExit("Expected 312 matching results")
for layer in (a, b):
    scan = layer["runs"][0]["scans"][0]
    print(scan["backend"], scan["data_gets"], "data GETs", scan["data_bytes"], "bytes")
PYTHON
```

For a separate rectangular check in a development database, use the [SQL script](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/earth/remote.sql). Both commands access the same public Google Cloud Storage objects. The second uses the S3 client with anonymous path-style requests over HTTPS.

```sh
psql -X -f examples/earth/remote.sql
psql -X -v use_s3=true -f examples/earth/remote.sql
```

### Compare read limits

Try the same 1,000 fields with one download at a time and then with up to
four. The second command uses the default limit.

```sh
uv run --python 3.11 --script examples/earth/https.py --cases fields --max-concurrent-reads 1 --repeat 3 > serial.json
uv run --python 3.11 --script examples/earth/https.py --cases fields --max-concurrent-reads 4 --repeat 3 > four.json
```

Check that the field IDs and results match before comparing times.
The script below prints the median time and the data requests and bytes
for the first pass.

```sh
python3 - <<'PYTHON'
import json

with open("serial.json") as one, open("four.json") as four:
    reports = [json.load(one), json.load(four)]
a, b = [report["layers"][0] for report in reports]
if a["regions"] != b["regions"]:
    raise SystemExit("The fields or their results differ")
for report, layer in zip(reports, (a, b)):
    scan = layer["runs"][0]["scans"][0]
    print("Read limit", report["max_concurrent_reads"], layer["median_seconds"],
          "seconds", scan["data_gets"], "data GETs", scan["data_bytes"], "bytes")
PYTHON
```

When the fields span several chunks, overlapping downloads can save
waiting time. The number of chunks and bytes should stay the same.
A field inside one chunk needs only one data request.

The report records the requested `max_concurrent_reads` value. Choose
1–32. This setting also affects metadata and coordinate reads. The
[server byte limit](usage.md#limit-concurrent-reads) can reduce concurrency.

### Sentinel-2 results with concurrent reads

We kept the read limit at four on both release builds and used the
same fields and larger shapes. The earlier build fetched
one map chunk at a time for these batches. Both builds returned the same
1,002 results and transferred the same number of bytes. Run the command
below once per build and keep each report under a different filename.

```sh
uv run --python 3.11 --script examples/earth/https.py --cases fields areas --repeat 3 > sentinel.json
```

| B04 query | Earlier build (`605e2fc`) | Overlapping reads | Data GETs | Data bytes |
| --- | ---: | ---: | ---: | ---: |
| 1,000 fields | 25.76 s | 12.12 s | 4 | 20,124,763 |
| Polygon and multipolygon | 36.12 s | 18.34 s | 7 | 26,035,082 |

The table shows median SQL times for three passes per build on PostgreSQL
14.13 and PostGIS 3.5.3 on ARM64 macOS. Each row counts only image chunks
in the last two columns. The field query used seven requests in total.
The two batches for the larger shapes used 13. We ran the earlier build
first. Network conditions and provider caches can affect the timings.

Overlapping reads can keep more compressed data in memory. For the
field query, the highest memory reading for the PostgreSQL backend
rose from 198 to 210 MiB. We sampled resident memory about every 100 ms during the
three passes. This includes the whole database process and can miss
brief peaks.

### One day for 13 regions

Suppose you need the average temperature each hour for a country and each
of its provinces. If you run a separate query for every hour, PostgreSQL
has to find the same grid and check the same boundaries 24 times.
[A time series batch](usage.md#calculate-a-time-series-for-many-polygons)
does that work once.

Use a fresh development database with PostGIS and pg_zarr built from this
checkout. An earlier installation has no SQL upgrade script for the new
function. The example starts at noon UTC on 12 August 2024 and stops just
before noon the next day. It uses two rectangles so you can try it without
downloading a boundary file. The database server needs HTTPS access.

```sql
BEGIN;
SET LOCAL TIME ZONE 'UTC';
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS pg_zarr;
CREATE SERVER daily_weather FOREIGN DATA WRAPPER zarr_fdw
OPTIONS (store_url 'https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3');
CREATE FOREIGN TABLE air_day (
  time timestamptz, latitude float8, longitude float8, value real
) SERVER daily_weather OPTIONS (
  array_group '2m_temperature', time_from_attrs 'true', spatial_srid '4326'
);

SELECT time, region_index, valid_count, round((avg - 273.15)::numeric, 2) AS mean_c
FROM zarr_zonal_stats_batch_by_time(
  'air_day',
  ARRAY[ST_AsEWKB(ST_MakeEnvelope(3, 50, 8, 54, 4326)),
        ST_AsEWKB(ST_MakeEnvelope(4, 51, 6, 53, 4326))],
  1092348, 1092372
)
ORDER BY time_index, region_index;
ROLLBACK;
```

Expect 48 rows. At noon the first rectangle has 357 valid centers and a
mean of 26.63 °C. Each center has equal weight. The two areas overlap,
so a center can count in both. Use the [ordered parcel arrays](usage.md#calculate-statistics-for-many-polygons)
to map each result back to your own region ID.

To repeat the comparison with the Netherlands and all twelve provinces,
run both methods against the public ERA5 store. Each command checks all
312 results against a separate decode of the source data.

```sh
uv run --python 3.11 --script examples/earth/https.py --cases weather --hours 24 > hourly.json
uv run --python 3.11 --script examples/earth/https.py --cases series --hours 24 --repeat 3 > series.json
```

The 24 hours in this example share one chunk of timestamps. ERA5 stores each
hour of temperature data in a separate global chunk. The query reads one
time chunk, one latitude chunk, one longitude chunk and all 24 temperature
chunks. The remaining 16 requests read metadata.

| Day query | Median SQL time | Metadata GETs | Coordinate GETs | Data GETs | Total GETs | Encoded bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Full time axis (`b6faa95`) | 31.78 s | 16 | 22 | 24 | 62 | 56,020,058 |
| Only the requested time chunks | 29.94 s | 16 | 3 | 24 | 43 | 55,952,537 |

Both builds returned the same 312 results. Reading just the time chunks
needed for this day saved **19 requests**. It saved 67,521 encoded bytes,
a small fraction of the 55,944,452 bytes of temperature data. A day that
crosses a time chunk boundary needs an extra coordinate request.

To reproduce the table, install each build in turn and run the second
command with a different output filename for each build. The table shows
the median time of three runs. GETs and bytes are per run. We used PostgreSQL
14.13, PostGIS 3.5.3 and development builds on ARM64 macOS. Network
conditions and provider caches can affect SQL time.

For comparison, 24 separate hourly calls took 141.18 seconds and 480 GETs
in an earlier single run. Each call read the same metadata and coordinates
again. All counts, minima, maxima, sums and means matched the day query.

### Measured HTTPS queries

These measurements are a baseline from an earlier development build. They used PostgreSQL 14.13 and PostGIS 3.5.3 on ARM64 macOS, development build. The values below are medians of three passes per input. GETs and encoded bytes are per pass. All 1,042 region or window results matched independent source decodes.

| Remote workload | Median | All GETs | Data GETs | Encoded bytes |
| --- | ---: | ---: | ---: | ---: |
| Sentinel-1 VV, 4,194,304 native samples | 8.12 s | 2 | 1 | 5,197,380 |
| Sentinel-2 B04, 1,000 Dutch fields | 15.82 s | 7 | 4 | 20,495,201 |
| Sentinel-2 B04, polygon with hole and multipart area | 26.60 s | 13 | 7 | 26,775,958 |
| ERA5, Netherlands and 12 provinces, 12 UTC | 4.78 s | 39 | 1 | 2,405,265 |
| Same regions, 13 UTC | 4.60 s | 39 | 1 | 2,407,121 |
| Same regions, 14 UTC | 4.73 s | 39 | 1 | 2,407,336 |

The polygon with a hole covered 12,106,038 centers and the multipart area covered 379. The three combined times were 25.8142, 27.5831 and 26.5968 seconds. Splitting at a column boundary tightened the two envelopes enough to skip two of the nine data chunks intersecting the original envelope. Each ERA5 hour spent 38 of its 39 GETs on metadata and coordinates, including the time axis. The first 12 UTC run took 10.23 seconds. Network latency can vary substantially.

These direct reads and the local examples below use different products, masks and timing boundaries. Compare runs with matching stores, variables, regions and selectors.

### One hour with concurrent coordinate lookups

A one-hour query for the Netherlands and all twelve provinces needs one
global temperature chunk. Finding the right grid can cost more requests
than reading it.

Run the first command to check each metadata object separately. The
second reads a single manifest called `.zmetadata`. The example checks
both results against an independent decode of the original temperature
chunk. Add `--weather-backend s3` to either command to use anonymous S3.

```sh
uv run --python 3.11 --script examples/earth/https.py --cases series --hours 1 --repeat 5 > direct.json
uv run --python 3.11 --script examples/earth/https.py --cases series --hours 1 --repeat 5 --weather-consolidated > manifest.json
```

The public store can change. A successful check covers only the hour
and regions you requested. For production, use [consolidated metadata](usage.md#use-a-consolidated-zarr-v2-snapshot)
only when you know the manifest and chunks belong to the same version.

| One hour, 13 regions | Metadata GETs | Coordinate GETs | Temperature GETs | Encoded bytes |
| --- | ---: | ---: | ---: | ---: |
| Default | 16 | 3 | 1 | 2,337,744 |
| With the manifest | 1 | 3 | 1 | 2,468,456 |

The manifest saved 15 requests but transferred 130,712 extra bytes.
It describes other arrays too. Both queries read the same 2,329,659
bytes of temperature data and returned the same 13 results.

At the [default read limit](usage.md#limit-concurrent-reads), the manifest
query can download time, latitude and longitude together. To see how
your connection affects the result, repeat the second command with
`--max-concurrent-reads 1` and compare `median_seconds` under `layers`.

In an earlier test of the default mode, checking metadata for two axes
together reduced median query time from 4.05 seconds on `0d59579` to
3.73 seconds. It was faster in five of eight alternating pairs over
HTTPS. Both builds used PostgreSQL 14.13 and PostGIS 3.5.3 on ARM64
macOS. Network conditions and provider caches can affect the timings.

### How much does one time selection cost?

An ERA5 hour is a single global data chunk. On this store, reading the entire
time axis took another 20 requests. For a zonal query that selects one hour by
index, pg_zarr now reads just the time chunk containing that hour. It also checks
independent format markers concurrently within the server's limits.

To repeat the comparison, install each build in turn and run this command on
the same machine. Give the output files different names.

```sh
uv run --python 3.11 --script examples/earth/https.py --cases weather --hours 3 --repeat 3 > weather.json
```

We reran the earlier code and the optimized code against the same HTTPS
objects. Each query covered the Netherlands and all twelve provinces. The
table shows the median of three runs per hour on the same PostgreSQL 14
development setup as above.

| 12 August 2024 | Earlier build | Optimized build | Earlier GETs | Optimized GETs |
| --- | ---: | ---: | ---: | ---: |
| 12 UTC | 3.4522 s | 3.8361 s | 39 | 20 |
| 13 UTC | 4.8077 s | 3.7440 s | 39 | 20 |
| 14 UTC | 4.8165 s | 3.7118 s | 39 | 20 |

All 39 region and hour results matched across builds and passed the independent
check. The median across nine runs fell from **4.8077 s to 3.7448 s**. Noon
was slower in this run. Network timing varies. Each query used 16 metadata
requests, three coordinate requests and one data request, saving 19 requests
and 67,521 encoded bytes. The data chunk itself stayed the same size.

The [rectangular SQL example](first-query.md) already skipped the time values.
Its request count is separate from this polygon comparison.

## Local window examples

```sh
# Verify tile boundaries, holes, missing data and input validation without downloading any geodata.
uv run --python 3.11 --script examples/earth/run.py --self-check

# Three hourly temperatures for the Netherlands and twelve provinces.
uv run --python 3.11 --script examples/earth/run.py \
  --case netherlands --start 2024-08-12T12:00:00Z --hours 3 --verify > weather.json

# One country and nine districts, independently for radar and optical imagery.
uv run --python 3.11 --script examples/earth/run.py \
  --case san-marino --verify > san-marino.json

# Dutch crop and grassland parcels. Try 100 first.
uv run --python 3.11 --script examples/earth/run.py \
  --case fields --fields 1000 --verify > fields.json
```

The first invocation downloads the Python environment. Live cases require internet access and the public services can change. The machine running PostgreSQL needs HTTPS access to Google Cloud Storage for ERA5. The satellite adapter requests a short-lived read token from Microsoft Planetary Computer. It reads ranges of source GeoTIFFs and writes no signed links to the report.

### Bring your own areas

Pass a local RFC 7946 GeoJSON Polygon, MultiPolygon, Feature or FeatureCollection in longitude, latitude order. Use unique feature IDs. Missing IDs default to one-based file position. Include holes in polygon interiors. Use up to 4,096 non-empty, valid 2D polygons within 16 MiB of GeoJSON. Split antimeridian crossings first. This example computes statistics for areas. Lines and points require different sampling rules.

```sh
# The included file has a large area with a hole and a disjoint two-part area.
uv run --python 3.11 --script examples/earth/run.py \
  --case custom --geojson examples/earth/areas.geojson --products s1 \
  --s1-item S1A_IW_GRDH_1SDV_20240831T172528_20240831T172553_055460_06C3E8_rtc \
  --tile-size 2048 --verify > areas.json

# For weather alone, supply your own file and the first UTC hour.
uv run --python 3.11 --script examples/earth/run.py \
  --case custom --geojson regions.geojson --products weather \
  --start 2024-08-12T12:00:00Z --hours 2 --verify > regions.json
```

For optical data use `--products s2 --s2-item ITEM_ID`. To request all sources, use `--products s1 s2 weather` with both item IDs. Choose items covering your area from the [Planetary Computer catalog](https://planetarycomputer.microsoft.com/explore). The [presets](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/earth/run.py) include working IDs. With `--case custom` the combined feature envelope determines the satellite window. Adding `--geojson` to a built-in satellite preset appends regions but keeps the preset window. Split distant groups into separate runs. Use one radar scene per run. For optical mosaics, supply multiple item IDs as shown below.

The geometries stay on the machine. Which remote objects and byte ranges are fetched may reveal the area of interest. Use `--keep-zarr NEW_DIRECTORY` to retain the temporary v2 grids. Each report layer then supplies its store directory. Inside a store, e.g. `r0_c0/value` is the first tile's value array with sibling `x` and `y` coordinates. Use [the table definition](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/earth/zonal.py) to read a retained tile. An interrupted run may leave an incomplete retained directory. Use a fresh directory on retry.

### Calculate NDVI across a tile boundary

The [seam example](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/earth/seam.geojson) has four polygons near Amsterdam. One crosses both tiles, one lies inside their overlap and the others lie on opposite sides. The first command uses the pinned pair. The second runs the same case with explicit item IDs, so you can substitute your own areas and tiles.

```sh
uv run --python 3.11 --script examples/earth/run.py \
  --case mosaic --verify > mosaic.json

uv run --python 3.11 --script examples/earth/run.py \
  --case custom --geojson examples/earth/seam.geojson --products s2 \
  --s2-item S2B_MSIL2A_20240812T104629_R051_T31UEU_20240812T134520 \
  --s2-item S2B_MSIL2A_20240812T104629_R051_T31UFU_20240812T134520 \
  --verify > explicit.json
```

**Order matters.** At each center the first finite NDVI wins after each scene's calibration and mask. Later scenes can fill a masked pixel. If every sample there is invalid the center contributes to `count` only. Each center occurs once in the mosaic. The report records the scene order, offsets, valid pixels and contributed pixels under `source.scenes`. The field `source.overlap_pixels` counts positions covered by two or more windows before masking.

Use 2–8 distinct Sentinel-2 L2A items from one datatake and timestamp. With `--case mosaic`, omit `--s2-item` to use the pinned pair or supply the complete replacement list. Adding `--geojson FILE` replaces the four example polygons.

Each scene must intersect the requested envelope. All inputs must share a UTM CRS and north-up 10 m grid, with whole-pixel offsets. The joined rectangle must have no gaps. The combined input windows and output grid are each limited to 25 million pixels. The adapter checks the layout before reading pixel arrays. It reads one scene at a time and holds the combined result in memory. Areas extending outside the mosaic can still have partial coverage.

## Interpret the measurements

- **[Sentinel-1 RTC](https://planetarycomputer.microsoft.com/api/stac/v1/collections/sentinel-1-rtc)** uses VV gamma naught in linear power. The result averages linear values. Nodata and nonfinite samples are excluded.
- **[Sentinel-2 L2A](https://planetarycomputer.microsoft.com/dataset/sentinel-2-l2a)** uses same-grid 10 m red B04 and near-infrared B08. The adapter reads [BOA offsets and quantification](https://sentiwiki.copernicus.eu/web/s2-products) from the product metadata and calculates NDVI per pixel. It retains valid DN, nonnegative reflectance and a positive denominator. Each native 20 m scene classification label covers four 10 m cells. The example keeps classes 4, 5 and 6 (vegetation, bare or nonvegetated surfaces, and water). This policy affects the average. It does not isolate cropland or guarantee cloud-free pixels.
- **[Google ARCO ERA5](https://github.com/google-research/arco-era5)** supplies hourly 2 m air temperature in kelvin. Subtract 273.15 for Celsius. The FDW reads the original global v2 array directly over HTTPS with an indexed time selection. The adapter checks returned timestamps, maps east-positive longitude to the conventional signed range and preserves the quarter-degree cell centers. It writes only the selected regional window to local Zarr with an explicit geographic CRS for the common zonal query. The remote object layout requires a global data chunk per hour even for tiny regions. Select 1–24 finalized hours, up to 2 million returned cells in total.
- **Boundaries** come from [Dutch Kadaster administrative areas](https://www.pdok.nl/ogc-apis/-/article/bestuurlijke-gebieden) and the [RVO BRP parcel service](https://www.pdok.nl/ogc-apis/-/article/basisregistratie-gewaspercelen-brp-). The fields case takes the first complete arable or grassland polygons in the window, up to 1,000 across eight pages. These live sources change. The test used 2025 field boundaries on 2024 imagery, so the result describes samples inside those outlines and makes no claim about crops that season.
- **San Marino** uses [geoBoundaries ADM0](https://www.geoboundaries.org/api/current/gbOpen/SMR/ADM0/) derived from Istat 2026 (CC BY 4.0) and [ADM1](https://www.geoboundaries.org/api/current/gbOpen/SMR/ADM1/) from [OpenStreetMap contributors](https://www.openstreetmap.org/copyright) and Wambacher, 2017 (ODbL 1.0). The code pins both snapshot URLs. The country and district outlines differ slightly. Calculate the country independently. Adding district counts can also double-count centers on shared boundaries.

The satellite data are derived from modified Copernicus Sentinel data (2024). ERA5 is produced by ECMWF for the Copernicus Climate Change Service. See the source catalogs for attribution and use conditions. The repository contains code and illustrative custom geometry. Live datasets are fetched at runtime.

## How the query scales

The batch reducer decodes runs directly from each chunk. For large sets of centers, PostGIS checks the bounding rectangles of up to 64 groups. A rectangle that is entirely covered or disjoint settles every center in that group. The query checks individual centers in mixed or degenerate groups, including groups touching holes. Small sets use the point test directly.

Each native raster window is partitioned by disjoint pixel indexes, preserving the original center coordinates across tile edges. The adapter writes up to 256 × 256 pixels per Zarr chunk. Each tile uses the existing [batch function](usage.md#calculate-statistics-for-many-polygons) with CF decoding. `ST_Covers` includes boundary centers. All reductions are unweighted by surface area. For a regional average, the runner divides the sum of valid pixel values across tiles by the sum of their valid counts.

`count` includes masked centers, `valid_count` excludes them. With zero valid values the sum, mean and extrema are null. A field can contain no center. `coverage` describes the polygon relative to the rectangular grid footprint (`full`, `partial` or `outside`). It is independent of cloud, radar or other masks. A partial result only describes the part inside that window.

The satellite adapter bounds each native window at 25 million pixels. Source windows and masks must fit in client memory. Tiling bounds SQL work and does not make the source read unlimited. Choose `--tile-size` between 64 and 3072, default 1024. The script limits each grid to 4,096 tiles and splits batches by candidate cells, region count, EWKB size and possible chunk memberships. The extension's 10-million-cell limit remains in effect per batch.

### Repeat a local benchmark

Add `--repeat 3` to the custom Sentinel-1 command above. The runner downloads one input grid, writes a fresh Zarr store for each repetition and checks that every region summary is identical. It reports the individual times in `zarr_and_sql_runs` and their median in `zarr_and_sql_seconds`. Use 1–20 repetitions. Only the first store is retained with `--keep-zarr`. Use `--verify` to additionally compare the summaries to the unsplit grid.

## Measured examples

### Same input, three runs per build

On PostgreSQL 14.13 and PostGIS 3.5.3 (ARM64 macOS, unoptimized development builds), the custom Sentinel-1 case used the same 3,368 × 3,927 float32 grid, polygons and 2,048-pixel tiles for every run. Timings include writing the local stores, projection, SQL and merging. They exclude downloads, database startup and independent verification.

| Build | Local Zarr + SQL runs | Median |
| --- | --- | ---: |
| Previous build at `c787131` | 36.770, 38.144, 36.711 s | 36.770 s |
| Direct decoding and block coverage | 5.067, 5.309, 5.582 s | 5.309 s |

The median speedup was **6.9×** for this workload. The polygon with a hole covered 12,106,038 centers with mean VV 0.16621549486. The multipart area covered 379 centers. All output statistics matched exactly across builds. The little-endian float32 input SHA-256 was `7ed42f98a2c17458272236591bb5e0a1d885c596708138868ca868b4a775dd21`. To compare versions, use the current runner with each extension installed in turn and confirm matching input hashes. The number of mixed blocks depends on the polygon and grid. Small or intricate polygons can require point checks for most centers.

The two-tile Sentinel-2 example took **0.472 s** median for the same local stages (0.510, 0.468 and 0.472 s). The 362 × 1,808 output grid has 354,036 positions shared by both tiles. The west tile supplied 496,524 valid values and the east tile supplied 154,079, including 368 masked in the western overlap. The crossing polygon contained 580,708 centers and 577,508 valid samples with mean NDVI −0.09367837. Changing priority can change that mean.

The same build also processed 1,000 Dutch fields in 1.355 s for VV and 1.433 s for NDVI. Each product had 973 fields with valid centers. Three Netherlands ERA5 layers took 0.199–0.266 s per hour for the country and its twelve provinces. These are single runs of the local stages. The global ERA5 retrieval and direct source checks are outside the timer.

### Earlier single-run measurements

Local PostgreSQL 14.13, PostGIS 3.5.3, ARM64 macOS, development build. `--verify` independently tested every region against the unsplit grid using Shapely and NumPy. For ERA5 it also compared the returned samples with an independent Blosc decode of the global source chunk. These are single runs with variable machine load. Timings include local tile writing, projection, PostgreSQL scans and result merging. They exclude remote downloads, database startup and independent checks.

| Case | Input | Result | Zarr + SQL |
| --- | --- | --- | ---: |
| San Marino and 9 districts | Sentinel-1, July 28 2024 | Country mean VV 0.203936 across 610,709 centers | 13.35 s |
| Same outlines | Sentinel-2, July 28 2024 | Country mean NDVI 0.473320 across 610,616 valid centers | 14.92 s |
| 100 Dutch fields | VV on Aug 31 and NDVI on Aug 12 2024 | 99 fields with samples per product | 3.95 s / 3.52 s |
| 1,000 Dutch fields | Same two scenes | 973 fields with samples per product | 10.86 s / 11.85 s |
| Custom polygon with a hole and a MultiPolygon | Sentinel-1, Aug 31 2024 | 12,106,038 and 379 covered centers respectively | 77.24 s |
| Netherlands and 12 provinces | ERA5, Aug 12 2024 at 12, 13 and 14 UTC | Country means 300.3945, 301.3860 and 302.1195 K across 86 centers each | 0.46–0.80 s per hour |

For a standalone FDW check run [remote.sql](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/earth/remote.sql) with psql in a development database as a role allowed to define HTTPS servers. It rolls back its catalog changes. The rectangular filter is wider than the Netherlands. It selected one data chunk out of 1,323,648 and returned 357 centers, with 15 metadata reads, two coordinate reads and one 2,329,659-byte temperature read per scan. The plan and result query each perform a scan. Projecting timestamps in the Python workflow also reads time coordinates.
