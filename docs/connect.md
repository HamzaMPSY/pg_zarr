# Connect your own array

Start with one variable and a small time or location range. A foreign server records where a Zarr store lives. A foreign table describes one variable in it. You can add several tables to the same server.

## Choose the store

Create the server as a PostgreSQL superuser. Pick **one** of the following templates and replace the example address with your dataset root. The PostgreSQL process makes the requests, so check access from the machine or container running PostgreSQL.

### Public HTTPS

```sql
CREATE SERVER observations FOREIGN DATA WRAPPER zarr_fdw
OPTIONS (store_url 'https://data.example.org/observations.zarr');
```

Use a direct object root. The server must provide individual Zarr objects without redirects, query parameters or authentication. Get the array path, dimension names and types from the publisher. Directory inspection is unavailable over HTTPS. See the [working ERA5 example](first-query.md).

### S3

```sql
CREATE SERVER observations FOREIGN DATA WRAPPER zarr_fdw
OPTIONS (store_url 's3://example-bucket/observations.zarr',
         aws_region 'us-east-1', anonymous 'true');
```

For private data, remove `anonymous` and configure a read-only identity for the database process. Avoid writing keys in SQL. See [authentication and custom endpoints](usage.md#enable-the-wrapper).

### Local directory

```sql
CREATE SERVER observations FOREIGN DATA WRAPPER zarr_fdw
OPTIONS (store_url 'file:///srv/zarr/observations.zarr');
```

Use an absolute path on the database server. For a container, mount the directory read-only and use its path inside the container. For example, add a second entry under `services.db.volumes` in your local Compose configuration and recreate the service.

```yaml
- /absolute/host/path/observations.zarr:/srv/zarr/observations.zarr:ro
```

Use a trusted directory. The PostgreSQL OS account needs permission to read files and traverse their parent directories.

## Look up the schema

On S3 or local storage, run the following query. Inspection reads metadata. S3 inspection additionally requires permission to list objects.

```sql
SELECT path, dimensions, shape, chunks, dtype, units
FROM zarr_inspect('observations')
WHERE kind = 'array'
ORDER BY path;
```

Suppose the path is `weather/temperature`, dimensions are `time, y, x`, and the dtype is `<f4`. If the time coordinate has units such as `hours since 2000-01-01`, the table can look like this.

```sql
CREATE FOREIGN TABLE readings (
    time timestamptz, y double precision, x double precision, value real
) SERVER observations OPTIONS (
    array_group 'weather/temperature',
    time_from_attrs 'true'
);
```

Use the exact dimension names from your data. The value column here is `real` because the array stores 32-bit floats. Check the [type mappings and selectors](usage.md#query-an-array) for other types, extra dimensions or a time coordinate without units.

## Check a small selection

Choose coordinates and a time range inside your dataset. This example uses a half-open interval to avoid counting midnight twice in consecutive days.

```sql
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT count(*), count(value), avg(value)
FROM readings
WHERE time >= '2024-08-12 00:00:00+00'
  AND time <  '2024-08-13 00:00:00+00'
  AND x BETWEEN 110 AND 130 AND y = 20;
```

Remove `EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)` to see the answer. Check units and missing values before using the average. The default returns raw numbers. [Scientific decoding](usage.md#decode-packed-scientific-values) can mask missing readings and apply a scale and offset.

## Share a table

Keep server ownership with the administrator. For an existing role that only needs ordinary table queries, grant access to the schema and this table.

```sql
GRANT USAGE ON SCHEMA public TO analyst;
GRANT SELECT ON public.readings TO analyst;
```

Grant `USAGE` on the foreign server only when the role should also have access to the underlying store, including inspection or defining other tables. See the [permissions and storage reference](usage.md#enable-the-wrapper).
