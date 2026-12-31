# pg_zarr

[![Documentation](https://img.shields.io/badge/docs-GitHub%20Pages-00695c)](https://hamzampsy.github.io/pg_zarr/)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

Read a Zarr array as a PostgreSQL table. Use SQL to select a time and place, or use PostGIS to calculate an average for every field in a parcel table. The data stays in S3, on an HTTPS server or in a local directory.

[Start here](docs/index.md) · [Local installation](docs/install.md) · [Docker and Podman](docs/docker.md) · [SQL reference](docs/usage.md)

## Try it

Clone the repository, then choose the command for your container engine.

```sh
git clone https://github.com/HamzaMPSY/pg_zarr.git
cd pg_zarr
```

```sh
docker compose run --rm --build -T demo
```

```sh
podman compose run --rm --build -T demo
```

The first build compiles the extension. The demo starts PostgreSQL 15 with PostGIS, checks the answers and removes its temporary database. Look for **111** at one point and **122** as the mean of nine cells. To keep a database and run your own SQL, [start the db service](docs/docker.md#keep-a-database).

![Nine selected cell centers with a mean of 122 in the interactive grid](site/preview.png)

[Draw a parcel on the interactive grid](https://hamzampsy.github.io/pg_zarr/explore/), change the time and copy the SQL. It runs in your browser without a database. For offline use, open [site/index.html](site/index.html) from a checkout.

## Read real data

- [Run a SQL query against a public Zarr cube](benchmarks/era5/query.sql) and [compare the same regional calculation with xarray, Dask and Zarr-Python](docs/direct-sql.md). No raster import or conversion is needed.
- [Query an hour of ERA5 weather](docs/first-query.md) from a public store over HTTPS or S3. The example checks a rectangle with 357 grid points.
- [Calculate 24 hourly averages for the Netherlands and its 12 provinces](docs/earth.md#one-day-for-13-regions) in one SQL call. The HTTPS test used 43 requests for 312 results, down from 480 requests in separate hourly calls.
- [Calculate parcel averages](docs/parcels.md) and match each result to a field ID. Ten neighboring parcels needed 27 HTTP requests in a batch, down from 262 in separate calls on the [test dataset](docs/performance.md).
- [Run the Sentinel and ERA5 examples](docs/earth.md) with independent checks for satellite samples, farm fields, countries, administrative regions and custom polygons.
- [Connect your own array](docs/connect.md) and use `EXPLAIN ANALYZE` to see which chunks PostgreSQL reads.

## Scope

pg_zarr is a read-only PostgreSQL extension in early development. Each foreign table maps one value array. It supports Zarr v2 and [part of v3](docs/usage.md#zarr-v3-subset). Spatial queries use cell centers on rectilinear grids. They give each valid center the same weight. The extension does not interpolate or write data.

[Build and test](docs/development.md) · [Report a problem](https://github.com/HamzaMPSY/pg_zarr/issues) · [Apache 2.0](LICENSE) · [Vendored code](NOTICE)
