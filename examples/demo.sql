-- From the checkout, use psql -X -v fixtures="$PWD/tests/fixtures" -f examples/demo.sql
-- Add -v spatial=on for PostGIS sampling and zonal statistics.
\set ON_ERROR_STOP on
\if :{?fixtures}
\else
    \echo 'Pass -v fixtures=/absolute/path/to/pg_zarr/tests/fixtures'
    \quit
\endif
\if :{?spatial}
\else
    \set spatial off
\endif

BEGIN;
SET LOCAL TIME ZONE 'UTC';
CREATE EXTENSION IF NOT EXISTS pg_zarr;

\set v2 'file://' :fixtures '/e2e.zarr'
\set v3 'file://' :fixtures '/e2e-v3.zarr'
CREATE SERVER demo_v2 FOREIGN DATA WRAPPER zarr_fdw OPTIONS (store_url :'v2');
CREATE SERVER demo_v3 FOREIGN DATA WRAPPER zarr_fdw OPTIONS (store_url :'v3');

SELECT path, dimensions, shape, chunks, dtype
FROM zarr_inspect('demo_v2')
WHERE path = 'nested/raw';

CREATE FOREIGN TABLE demo_temperature (
    time timestamptz, y double precision, x double precision, value real
) SERVER demo_v2 OPTIONS (array_group 'nested/raw', time_from_attrs 'true');

CREATE FOREIGN TABLE demo_sharded (
    time timestamptz, y double precision, x double precision, value real
) SERVER demo_v3 OPTIONS (array_group 'nested/shard_end', time_from_attrs 'true');

SELECT count(*) AS cells, sum(value) AS total FROM demo_temperature;

SELECT x, value FROM demo_sharded
WHERE time = '1970-01-01 00:00:00+00' AND y = 20 AND x BETWEEN 110 AND 130
ORDER BY x;

DO $check$
BEGIN
    IF (SELECT count(*) = 60 AND sum(value) = 3574 FROM demo_temperature) IS NOT TRUE THEN
        RAISE EXCEPTION 'unexpected v2 result';
    END IF;
    IF (SELECT array_agg(value ORDER BY x) FROM demo_sharded
        WHERE time = '1970-01-01 00:00:00+00' AND y = 20 AND x BETWEEN 110 AND 130)
        IS DISTINCT FROM ARRAY[11,12,13]::real[] THEN
        RAISE EXCEPTION 'unexpected v3 result';
    END IF;
END
$check$;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT count(*), sum(value) FROM demo_temperature WHERE x = 110 AND y = 20;

\if :spatial
    CREATE EXTENSION IF NOT EXISTS postgis;
    SELECT value, x, y, srid
    FROM zarr_sample(
        'demo_temperature', ST_AsEWKB(ST_SetSRID(ST_Point(110, 20), 3857)),
        'exact', '{"time":{"index":1}}'
    );

    SELECT count, min, max, avg
    FROM zarr_zonal_stats(
        'demo_temperature', ST_AsEWKB(ST_MakeEnvelope(110, 20, 130, 40, 3857)),
        '{"time":{"index":1}}'
    );

    -- The last two parcels overlap. Input order determines region_index.
    CREATE TEMP TABLE demo_parcels AS
    SELECT * FROM (VALUES
        ('east', ST_MakeEnvelope(140, 40, 150, 50, 3857)),
        ('north', ST_MakeEnvelope(110, 20, 130, 40, 3857)),
        ('west', ST_MakeEnvelope(100, 10, 110, 20, 3857))
    ) AS p(id, geom);

    CREATE TEMP TABLE demo_results AS
    WITH input AS (
        SELECT array_agg(id ORDER BY id) AS ids,
               array_agg(ST_AsEWKB(geom) ORDER BY id) AS regions
        FROM demo_parcels
    )
    SELECT input.ids[s.region_index] AS id, s.count, s.valid_count, s.avg
    FROM input CROSS JOIN LATERAL zarr_zonal_stats_batch(
        'demo_temperature', input.regions, '{"time":{"index":1}}'
    ) AS s;

    SELECT * FROM demo_results ORDER BY id;

    DO $check$
    BEGIN
        IF (SELECT value FROM zarr_sample(
            'demo_temperature', ST_AsEWKB(ST_SetSRID(ST_Point(110, 20), 3857)),
            'exact', '{"time":{"index":1}}'
        )) IS DISTINCT FROM 111 THEN
            RAISE EXCEPTION 'unexpected point sample';
        END IF;
        IF (SELECT count = 9 AND avg = 122 FROM zarr_zonal_stats(
            'demo_temperature', ST_AsEWKB(ST_MakeEnvelope(110, 20, 130, 40, 3857)),
            '{"time":{"index":1}}'
        )) IS NOT TRUE THEN
            RAISE EXCEPTION 'unexpected zonal statistics';
        END IF;
        IF (SELECT array_agg(avg ORDER BY id) FROM demo_results)
            IS DISTINCT FROM ARRAY[-7.5,122,105.5]::double precision[] THEN
            RAISE EXCEPTION 'unexpected batch results';
        END IF;
    END
    $check$;
\endif
ROLLBACK;
