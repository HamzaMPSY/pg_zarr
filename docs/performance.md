# How many reads does a PostGIS parcel query need?

A query that calls `zarr_zonal_stats` once per parcel repeats coordinate and metadata work. The [batch query](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/demo.sql) shares those reads. It groups the polygons by native chunk, so an empty stretch of grid between two parcels does not trigger a data request. PostGIS still tests each polygon separately.

## Reproduce the comparison

With pg_zarr and PostGIS installed for the first `pg_config` on the path, run the following from the checkout as a non-root user. Python 3.10 or newer is sufficient. For a container run, see [the Compose checks](docker.md).

```sh
python3 benchmarks/parcels.py --delay-ms 5 --runs 5
python3 benchmarks/parcels.py --delay-ms 5 --runs 5 --scattered
```

The [benchmark](https://github.com/HamzaMPSY/pg_zarr/blob/main/benchmarks/parcels.py) runs an isolated PostgreSQL cluster on a Unix socket and a loopback HTTP server. It copies or generates all input in a temporary directory. Each case uses ten rectangles at time index 1, each covering four cell centers including its boundary. The compressed cache is disabled. One untimed run per query checks request paths, parcel order, valid counts and means against the individual calls. The script fails on repeated batch reads, unexpected chunk sets or a mismatch. It also removes a required coordinate entry from the temporary manifest and checks that the scan fails even though the individual metadata file exists.

The four SQL shapes use the same data. The envelope query materializes cells in a single bounding rectangle and joins them back to each polygon with `ST_Covers`. The last two use `zarr_zonal_stats_batch` with ordinary metadata or a consolidated v2 snapshot.

## Filtered aggregate

The [demo](https://github.com/HamzaMPSY/pg_zarr/blob/main/examples/demo.sql) runs `SELECT count(*), sum(value) FROM demo_temperature WHERE x = 110 AND y = 20`. Before these changes (596a932), the plan reported 36 metadata reads, four coordinate reads and one value read. Checking shared parent groups once brings that to 18 + 4 + 1. A complete snapshot brings it to 1 + 4 + 1.

| Metadata path | Metadata GETs | Total GETs |
| --- | ---: | ---: |
| 596a932 | 36 | 41 |
| Default | 18 | 23 |
| Opt-in consolidated v2 | 1 | 6 |

Only use [consolidated metadata](usage.md#use-a-consolidated-zarr-v2-snapshot) on a matching immutable snapshot. It may transfer more bytes than the default for a store with many unrelated arrays.

## Parcel measurements

These are local measurements on macOS ARM64, PostgreSQL 14.13, PostGIS 3.5.3 and a development build with debug symbols disabled. The first series ran during a Podman build. We repeated it after the build completed. Request counts and payload sizes were identical across both series. The server waited 5 ms for every GET. Each median uses five PostgreSQL `EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)` execution times with rotating query order. Planning, client startup and cluster initialization are excluded. The server counts all object GETs including misses. Body bytes sum the successful object payloads and exclude headers and error responses.

### Neighboring parcels

| SQL shape | Total GETs | Data GETs | Body bytes | Median during build | Median after build |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ten separate calls | 262 | 12 | 17,242 | 3,562.3 ms | 2,686.9 ms |
| One envelope | 27 | 2 | 1,801 | 365.0 ms | 260.9 ms |
| Batch | 27 | 2 | 1,801 | 472.9 ms | 308.5 ms |
| Batch with snapshot | 8 | 2 | 5,140 | 306.0 ms | 143.6 ms |

The nearby fixture has shape 2 × 5 × 6 and chunks of 2 × 3 × 4. All ten parcels fit in two chunks. The envelope and batch methods request exactly the same objects. The envelope was faster in this compact case in both trials. The snapshot includes unrelated arrays, which explains the extra bytes.

### Scattered parcels

| SQL shape | Total GETs | Data GETs | Body bytes | Median during build | Median after build |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ten separate calls | 240 | 10 | 77,070 | 3,630.9 ms | 2,529.3 ms |
| One envelope | 279 | 256 | 529,947 | 2,298.1 ms | 1,626.2 ms |
| Batch | 33 | 10 | 26,139 | 779.7 ms | 404.9 ms |
| Batch with snapshot | 14 | 10 | 26,640 | 399.8 ms | 251.1 ms |

The scattered fixture has shape 2 × 256 × 256 and chunks of 2 × 16 × 16. The envelope spans all 256 data chunks. The batch reads only the ten needed, the same set as the separate calls. Each parcel benefits from sharing the coordinate and metadata work.

### Choosing a query

- For a single region, start with `zarr_zonal_stats`.
- Use the batch for many regions when you need statistics. For one compact area where you also need the individual cells, materializing an envelope can make sense.
- With high per-request latency and a small, trustworthy snapshot, try `consolidated_v2`. Check the byte count as well as the number of requests.
- Run `--runs 0` for matching and request checks alone. Set `--delay-ms 0` for a local comparison without added latency. Use a release build and a representative deployment to estimate production performance.

The fixtures isolate request overhead. Data compression, shard layout, geometry complexity, bandwidth, caching and object-store latency will change the result. These measurements do not predict a cloud speedup.
