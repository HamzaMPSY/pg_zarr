# Read weather over HTTPS or S3

What was the average air temperature across a rectangle in western Europe at noon UTC on 12 August 2024? Use the public [ARCO ERA5 store](https://github.com/google-research/arco-era5) to answer in SQL. The server reads the data directly. You need outbound HTTPS access from PostgreSQL and no cloud account.

Use a fresh development database as a PostgreSQL superuser. Install [locally](install.md) or [start the persistent container](docker.md#keep-a-database). The offline demo cannot reach the store.

## Run the complete example

Choose a command for your installation. Run it from the checkout in a shell.

**Local PostgreSQL**

```sh
psql -X -d zarr_lab -f examples/earth/remote.sql
```

**Docker**

```sh
docker compose --profile persistent exec -T db psql -X -d postgres -f examples/earth/remote.sql
```

**Podman**

```sh
podman compose --profile persistent exec -T db psql -X -d postgres -f examples/earth/remote.sql
```

The [script](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/earth/remote.sql) prints an execution plan followed by the result in kelvin. Expect **357** cells and a mean near **299.78 K**. It runs the query twice because `EXPLAIN ANALYZE` executes it once. The script rolls back the definitions at the end.

For the S3 client, add `-v use_s3=true` before `-f` in the same command. This uses anonymous S3 requests against Google Cloud Storage's HTTPS endpoint. Both paths access the same objects.

## Run the SQL yourself

In `psql`, connect to the same database. Start a transaction so you can clean up when you finish.

```sql
BEGIN;
CREATE EXTENSION IF NOT EXISTS pg_zarr;

CREATE SERVER era5 FOREIGN DATA WRAPPER zarr_fdw
OPTIONS (
  store_url 'https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3'
);
```

We know the path of the temperature array from the dataset description. HTTPS stores do not offer a directory listing to pg_zarr. The table below names the array and selects a single hour.

```sql
CREATE FOREIGN TABLE air_temperature (
    time timestamptz,
    latitude double precision,
    longitude double precision,
    value real
) SERVER era5 OPTIONS (
    array_group '2m_temperature',
    time_from_attrs 'true',
    dimension_selectors '{"time":{"index":1092348}}'
);
```

`time_from_attrs` reads the time unit and origin from the dataset. The selector uses a zero-based position. Here, hour zero is 1 January 1900 at midnight UTC. Position 1,092,348 is noon UTC on 12 August 2024. These numbers are specific to this store.

```sql
SELECT count(value) AS readings,
       round((avg(value) - 273.15)::numeric, 2) AS mean_c
FROM air_temperature
WHERE latitude BETWEEN 50 AND 54
  AND longitude BETWEEN 3 AND 8;
```

| readings | mean_c |
| ---: | ---: |
| 357 | 26.63 |

The grid is spaced at 0.25 degrees. Inclusive bounds give 17 latitudes and 21 longitudes. The mean gives each grid point equal weight. The rectangle includes parts of several countries. For national or provincial boundaries, use the [polygon benchmark](earth.md#direct-https-benchmark).

## See what PostgreSQL fetched

```sql
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT count(*), min(value), max(value), avg(value)
FROM air_temperature
WHERE latitude BETWEEN 50 AND 54
  AND longitude BETWEEN 3 AND 8;
```

Look for `Zarr Chunks Selected` and `Zarr Data GET Calls`. This layout stores each global hour in one chunk, so both should be **1**. `Zarr Remote GET Calls` also counts metadata and coordinates.

Finish the example in the same session.

```sql
ROLLBACK;
```

Next, [calculate a mean for each parcel](parcels.md) or [connect your own data](connect.md).
