# Query Zarr from PostgreSQL

Suppose you have field boundaries in PostGIS and hourly temperatures in a large Zarr store. You want one average per field for noon yesterday. Importing every hour into PostgreSQL would copy a lot of data you will never use.

pg_zarr lets you query the original array from SQL. You can join the results to the field IDs you already use. The extension is read-only.

## Choose a starting point

| What you want to do | Start here |
| --- | --- |
| Explore a parcel average without installing PostgreSQL | [Draw a parcel on the interactive grid](https://hamzampsy.github.io/pg_zarr/explore/) |
| Try a small, self-checking example | [Run the Docker or Podman demo](docker.md) |
| Keep a database for your own queries | [Start a container with a data volume](docker.md#keep-a-database) |
| Add the extension to PostgreSQL on your machine | [Install from source](install.md) |
| Query public data without an account | [Read an hour of ERA5 over HTTPS or S3](first-query.md) |
| Calculate a mean for each polygon | [Work through three overlapping parcels](parcels.md) |
| Use a dataset you already have | [Map an array to SQL columns](connect.md) |

## How a query works

A **Zarr array** stores values along dimensions such as time, latitude and longitude. A **chunk** is a block of those values that can be fetched and decoded together.

1. A PostgreSQL administrator creates a **foreign server**. This stores the address of the dataset.
2. A **foreign table** names one array in that store and describes its columns. Each cell looks like a row in SQL.
3. When a query runs, pg_zarr reads the array description and the coordinates it needs. It uses compatible filters to skip chunks outside the selection.
4. PostgreSQL returns rows or a summary. With PostGIS, you can also pass a polygon and get the statistics for cells whose centers it covers.

For example, after [connecting the temperature array](first-query.md#run-the-sql-yourself), this query averages the selected cells in degrees Celsius.

```sql
SELECT count(value) AS readings, round((avg(value) - 273.15)::numeric, 2) AS mean_c
FROM air_temperature
WHERE latitude BETWEEN 50 AND 54
  AND longitude BETWEEN 3 AND 8;
```

The example selects one hour and returns **357 readings** with a mean near **26.63 °C**. ERA5 stores that hour in a single global chunk. A smaller rectangle reduces the number of cells in the calculation, but the download still includes that whole chunk. [Measure what was read](performance.md).

## When the grid matters

A parcel can be smaller than the distance between weather grid points. If no center falls in the parcel, its mean is NULL. Satellite data may have a finer grid, but the values can be raw sensor measurements. Check the units, missing values and coordinate system before interpreting a result.

See [real Sentinel and ERA5 examples](earth.md) for the differences between radar samples, optical pixels and weather observations. The [SQL reference](usage.md) lists supported formats and limits.
