-- Use a fresh development database with pg_zarr installed. One global hour.
-- The ARCO time axis starts at 1900-01-01 00:00 UTC. Hour 1092348 is
-- 2024-08-12 12:00 UTC. Longitude is east-positive in [0,360).
\set ON_ERROR_STOP on
BEGIN;
CREATE EXTENSION IF NOT EXISTS pg_zarr;
CREATE SERVER era5 FOREIGN DATA WRAPPER zarr_fdw
OPTIONS (store_url 'https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3');
CREATE FOREIGN TABLE air_temperature (
  time timestamptz, latitude double precision, longitude double precision, value real
) SERVER era5 OPTIONS (array_group '2m_temperature', time_from_attrs 'true',
 dimension_selectors '{"time":{"index":1092348}}');
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT count(*), min(value),max(value),avg(value)
FROM air_temperature WHERE latitude BETWEEN 50 AND 54 AND longitude BETWEEN 3 AND 8;
SELECT count(*),min(value),max(value),avg(value) FROM air_temperature WHERE latitude BETWEEN 50 AND 54 AND longitude BETWEEN 3 AND 8;
ROLLBACK;
