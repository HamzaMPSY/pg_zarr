-- Run in a development database with pg_zarr and PostGIS installed.
-- Roll back the example objects when the results arrive.
BEGIN;
SET LOCAL TIME ZONE 'UTC';
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS pg_zarr;

CREATE SERVER era5_demo FOREIGN DATA WRAPPER zarr_fdw
OPTIONS (store_url 'https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3');

CREATE FOREIGN TABLE air_temperature (
  time timestamptz, latitude float8, longitude float8, value real
) SERVER era5_demo OPTIONS (
  array_group '2m_temperature', time_from_attrs 'true', spatial_srid '4326'
);

-- Substitute your own polygons in longitude and latitude (EPSG:4326).
CREATE TEMP TABLE areas (name text PRIMARY KEY, geom geometry(Polygon, 4326));
INSERT INTO areas VALUES
  ('West', ST_MakeEnvelope(4.1, 51.6, 4.9, 52.4, 4326)),
  ('East', ST_MakeEnvelope(5.6, 51.6, 6.4, 52.4, 4326));

-- 12 August 2024 at 12:00 UTC. The upper index is exclusive.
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
ROLLBACK;
