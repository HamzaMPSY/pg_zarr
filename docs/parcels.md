# Calculate parcel averages with PostGIS

A farmer has three parcels. Two overlap. How do you get a separate mean for each parcel without reading the same chunk for every field?

This example uses a small grid with known answers, so you can check exactly which cells were counted. For a public satellite dataset, see [Sentinel-2 field measurements](earth.md#direct-https-benchmark).

## Open the sample array

Use `psql` as an administrator in a fresh database with pg_zarr and PostGIS enabled. The SQL below assumes that both extensions are in the default schema.

In the [persistent container](docker.md#keep-a-database), enter this at the `psql` prompt.

```text
\set fixtures /demo/tests/fixtures
```

For a [local installation](install.md), start `psql` from the checkout instead. The PostgreSQL process needs read access to the fixture directory and permission to traverse its parent directories.

```sh
psql -X -d zarr_lab -v fixtures="$PWD/tests/fixtures"
```

Run each block in the same session. The `\set` line joins the directory and store name. The foreign table exposes one row per cell.

```sql
BEGIN;
\set root 'file://' :fixtures '/e2e.zarr'
CREATE SERVER fields_demo FOREIGN DATA WRAPPER zarr_fdw
  OPTIONS (store_url :'root');

SELECT path, dimensions, shape, chunks, dtype
FROM zarr_inspect('fields_demo')
WHERE path = 'nested/raw';

CREATE FOREIGN TABLE temperature (
    time timestamptz, y double precision, x double precision, value real
) SERVER fields_demo OPTIONS (
    array_group 'nested/raw', time_from_attrs 'true'
);
```

## Check one parcel by hand

Our grid uses EPSG:3857. The four numbers in `ST_MakeEnvelope` are the left, bottom, right and top edges in that coordinate system. The last argument identifies the coordinate system. The time index starts at zero, so index 1 selects the second time step.

```sql
SELECT count, valid_count, min, max, avg
FROM zarr_zonal_stats(
    'public.temperature',
    ST_AsEWKB(ST_MakeEnvelope(110, 20, 130, 40, 3857)),
    '{"time":{"index":1}}'
);
```

Centers on the boundary count. There are three columns and three rows.

| y / x | 110 | 120 | 130 |
| ---: | ---: | ---: | ---: |
| 40 | 131 | 132 | 133 |
| 30 | 121 | 122 | 123 |
| 20 | 111 | 112 | 113 |

Their sum is 1,098. Dividing by nine gives **122**. `count` counts covered centers. `valid_count` counts those with non-NULL values. A region with no valid cells has a NULL mean.

## Send three parcels in one call

Replace this temporary table with your own parcels when you have a matching grid. Use unique IDs and geometries with the correct SRID.

```sql
CREATE TEMP TABLE parcels AS
SELECT * FROM (VALUES
    ('east',  ST_MakeEnvelope(140, 40, 150, 50, 3857)),
    ('north', ST_MakeEnvelope(110, 20, 130, 40, 3857)),
    ('west',  ST_MakeEnvelope(100, 10, 110, 20, 3857))
) AS p(id, geom);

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

| id | valid_count | avg |
| --- | ---: | ---: |
| east | 4 | -7.5 |
| north | 9 | 122 |
| west | 4 | 105.5 |

Both arrays use the same ordering. `region_index` starts at 1, matching the SQL array of IDs. The center at (110, 20) contributes to both north and west. The east parcel includes fill values of −7.5 because this table returns raw values. [Configure missing values](usage.md#decode-packed-scientific-values) before interpreting scientific measurements.

```sql
ROLLBACK;
```

For larger sets of parcels, see [how to compare batch and individual queries](performance.md) and the [batch limits](usage.md#calculate-statistics-for-many-polygons).
