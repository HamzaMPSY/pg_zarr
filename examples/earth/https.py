"""Benchmark public Zarr stores over HTTPS or anonymous S3 with independent checks."""
# /// script
# requires-python = ">=3.11,<3.13"
# dependencies = [
#   "affine==2.4.0", "numpy==1.26.4", "numcodecs==0.15.1",
#   "psycopg[binary]==3.3.4", "pyproj==3.7.0", "rasterio==1.4.3",
#   "requests==2.32.3", "shapely==2.1.1"
# ]
# ///

import argparse
from datetime import timedelta
import json
from pathlib import Path
from statistics import median
import sys
import tempfile
from time import perf_counter

from affine import Affine
from psycopg import sql
from shapely import wkb
from shapely.geometry import box

from grid import Grid
from https_reference import VV, verify_s1, verify_s2
from reference import verify_results
from run import database
from weather import EPOCH, STORE, original_hour
from zonal import _merge, _project
from zones import load

S1 = (
    "https://data.eodc.eu/collections/EOPF_ZARR/products/cpm_v270/S01SIWGRH/2026/08/31/"
    "S1C_IW_GRDH_1SDV_20260831T054908_20260831T054933_009235_012594_EF8F.zarr"
)
S2 = (
    "https://objects.eodc.eu:443/e05ab01a9d56408d82ac32d69a5aae2a:202606-s02msil2a-eu/"
    "25/products/cpm_v270/S2C_MSIL2A_20260625T103621_N0512_R008_T31UFU_20260625T140409.zarr"
)
ERA5_S3 = STORE.replace("https://storage.googleapis.com/", "s3://", 1)
B04 = "measurements/reflectance/r10m/b04"
GRD = VV + "/measurements/grd"
START = 1092348  # 2024-08-12T12:00:00Z
BATCH = """
    SELECT region_index, count, valid_count, min, max, sum
    FROM zarr_zonal_stats_batch(%s, %s::bytea[], %s)
    ORDER BY region_index
"""
SERIES = """
    SELECT time_index, time, region_index, count, valid_count, min, max, sum, avg, srid
    FROM zarr_zonal_stats_batch_by_time(%s, %s::bytea[], %s, %s)
    ORDER BY time_index, region_index
"""


def register(db, name, url, columns, group, *, max_concurrent_reads, **options):
    """Keep the S3 client on the same public ERA5 endpoint as the reference."""
    extra = sql.SQL("")
    if url == ERA5_S3 and url.startswith("s3://"):
        extra = sql.SQL(
            ", endpoint_url 'https://storage.googleapis.com', path_style_url 'true', "
            "aws_region 'us-east-1', anonymous 'true'"
        )
    elif not url.startswith("https://"):
        raise ValueError("Expected an HTTPS store or the public ERA5 S3 path")
    db.execute(
        sql.SQL(
            "CREATE SERVER {} FOREIGN DATA WRAPPER zarr_fdw "
            "OPTIONS (store_url {}, max_concurrent_reads {}{})"
        ).format(
            sql.Identifier(name),
            sql.Literal(url),
            sql.Literal(str(max_concurrent_reads)),
            extra,
        )
    )
    args = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(k), sql.Literal(v))
        for k, v in dict(array_group=group, **options).items()
    )
    db.execute(
        sql.SQL("CREATE FOREIGN TABLE {0} ({1}) SERVER {0} OPTIONS ({2})").format(
            sql.Identifier(name), sql.SQL(columns), args
        )
    )


def radar(db):
    # Materialize only the single aggregate row so the plan and result
    # describe the very same scan, including all network traffic.
    plan = db.execute("""
        EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON)
        CREATE TEMP TABLE vv_result ON COMMIT DROP AS
        SELECT count(*), min(value), max(value), sum(value), avg(value)
        FROM vv
    """).fetchone()[0][0]["Plan"]
    n, lo, hi, total, avg = db.execute("SELECT * FROM vv_result").fetchone()
    row = dict(
        id="4.6", count=n, valid_count=n, min=lo, max=hi, sum=total, avg=float(avg)
    )

    def metric(key):
        return int(str(plan["Zarr " + key]).split()[0])

    io = dict(
        backend=plan["Zarr Storage Backend"],
        gets=metric("Remote GET Calls"),
        metadata_gets=metric("Metadata GET Calls"),
        coordinate_gets=metric("Coordinate GET Calls"),
        data_gets=metric("Data GET Calls"),
        encoded_bytes=metric("Remote Encoded Bytes"),
        data_bytes=metric("Data Encoded Bytes"),
        chunks_present=metric("Chunks Present"),
        chunks_missing=metric("Chunks Missing"),
        cells_examined=metric("Logical Cells Examined"),
    )
    return [row], [io]


def regions(db, zones, srid, split):
    """For the large fixture, split on a native chunk edge between columns."""
    projected = [_project(db, z, srid) for z in zones]
    if not split:
        return [[(i, raw) for i, (_, raw) in enumerate(projected)]]
    # The tile spans [600000,709800]. Column 8192 begins at 681920 m.
    # Neither clip shares a pixel center with the other.
    batches = []
    for left, right in [(600000, 681920), (681920, 709800)]:
        bounds = box(left, 5790240, right, 5900040)
        group = []
        for i, (geom, _) in enumerate(projected):
            part = geom.intersection(bounds)
            if not part.is_empty and part.area:
                group.append((i, wkb.dumps(part, srid=srid)))
        if group:
            batches.append(group)
    return batches


def polygons(db, table, zones, batches, selector, notices):
    rows = [
        dict(
            id=z.id,
            kind=z.kind,
            count=0,
            valid_count=0,
            min=None,
            max=None,
            sum=None,
            avg=None,
        )
        for z in zones
    ]
    notices.clear()
    for batch in batches:
        values = db.execute(
            BATCH, (table, [raw for _, raw in batch], json.dumps(selector))
        ).fetchall()
        for pos, ((i, _), row) in enumerate(zip(batch, values, strict=True), 1):
            if row[0] != pos:
                raise RuntimeError("Unexpected batch order")
            _merge(rows[i], *row[1:])
    if len(notices) != len(batches):
        raise RuntimeError("Expected one pg_zarr I/O report per polygon batch")
    for row in rows:
        if row["valid_count"]:
            row["avg"] = row["sum"] / row["valid_count"]
    return rows, notices.copy()


def weather_series(db, zones, batch, hours, notices):
    """Read every region and hour in one PostgreSQL call, including empty regions."""
    notices.clear()
    values = db.execute(
        SERIES, ("air", [raw for _, raw in batch], START, START + hours)
    ).fetchall()
    if len(notices) != 1 or len(values) != hours * len(zones):
        raise RuntimeError("Expected one I/O report and one row per region and hour")
    rows = []
    for pos, row in enumerate(values):
        hour, region = divmod(pos, len(zones))
        index, stamp, number, count, valid, low, high, total, avg, srid = row
        if (index, number, srid) != (
            START + hour,
            region + 1,
            4326,
        ) or stamp != EPOCH + timedelta(hours=index):
            raise AssertionError("Unexpected ERA5 index, time, region order or SRID")
        zone = zones[region]
        rows.append(
            dict(
                id=zone.id,
                kind=zone.kind,
                index=index,
                observed_at=stamp.isoformat(),
                count=count,
                valid_count=valid,
                min=low,
                max=high,
                sum=total,
                avg=avg,
            )
        )
    return rows, notices.copy()


def verify_weather(index, zones, rows):
    # The Netherlands lies wholly east of Greenwich on this [0,360) axis.
    stamp = (EPOCH + timedelta(hours=index)).isoformat()
    reference = Grid(
        "t2m",
        original_hour(index),
        Affine(0.25, 0, -0.125, 0, -0.25, 90.125),
        4326,
        "K",
        stamp,
        {},
    )
    verify_results(reference, zones, rows)
    return stamp


def measure(db, repeat, query, *, backend="http"):
    runs = []
    first = None
    for _ in range(repeat):
        with db.transaction(force_rollback=True):
            started = perf_counter()
            rows, scans = query()
            elapsed = perf_counter() - started
        if not scans or any(
            s["backend"] != backend
            or not s["data_gets"]
            or not s["data_bytes"]
            or s["chunks_missing"]
            or s["gets"] != s["metadata_gets"] + s["coordinate_gets"] + s["data_gets"]
            for s in scans
        ):
            raise RuntimeError(f"Expected successful direct {backend} reads: {scans}")
        if first is None:
            first = rows
        elif rows != first:
            raise AssertionError("Repeated remote results differ")
        runs.append(dict(seconds=round(elapsed, 4), scans=scans))
    return dict(
        regions=first, runs=runs, median_seconds=median(r["seconds"] for r in runs)
    )


def run(db, args):
    notices = []

    def capture(diag):
        prefix = "pg_zarr batch "
        if diag.message_primary.startswith(prefix):
            notices.append(json.loads(diag.message_primary[len(prefix) :]))

    db.add_notice_handler(capture)
    db.execute("SET client_min_messages = debug1")
    if "radar" in args.cases:
        indexes = {
            "azimuth_time": {"index_range": {"start": 8192, "stop": 10240}},
            "ground_range": {"index_range": {"start": 12288, "stop": 14336}},
        }
        register(
            db,
            "vv",
            S1,
            "azimuth_time timestamptz, ground_range float8, value integer",
            GRD,
            max_concurrent_reads=args.max_concurrent_reads,
            consolidated_v2="true",
            time_from_attrs="true",
            dimension_selectors=json.dumps(indexes),
        )
        result = measure(db, args.repeat, lambda: radar(db))
        check = verify_s1(S1, GRD, result["regions"][0])
        yield dict(
            case="radar",
            store=S1,
            array=GRD,
            units="raw DN",
            indexes=indexes,
            reference=check,
            **result,
        )

    if any(c in args.cases for c in ("fields", "areas")):
        register(
            db,
            "red",
            S2,
            "y float8, x float8, value integer",
            B04,
            max_concurrent_reads=args.max_concurrent_reads,
            consolidated_v2="true",
            spatial_srid="32631",
        )
        for case in ("fields", "areas"):
            if case not in args.cases:
                continue
            split = case == "areas"
            areas = Path(__file__).with_name("areas.geojson") if split else None
            zones, sources = load("custom" if split else case, args.fields, areas)
            batches = regions(db, zones, 32631, split)
            result = measure(
                db,
                args.repeat,
                lambda: polygons(db, "red", zones, batches, {}, notices),
            )
            check = verify_s2(S2, zones, result["regions"])
            yield dict(
                case=case,
                store=S2,
                array=B04,
                units="raw DN",
                epsg=32631,
                boundaries=sources,
                reference=check,
                **result,
            )

    if "weather" in args.cases or "series" in args.cases:
        store = ERA5_S3 if args.weather_backend == "s3" else STORE
        backend = "s3" if args.weather_backend == "s3" else "http"
        register(
            db,
            "air",
            store,
            "time timestamptz, latitude float8, longitude float8, value real",
            "2m_temperature",
            max_concurrent_reads=args.max_concurrent_reads,
            consolidated_v2="true" if args.weather_consolidated else "false",
            spatial_srid="4326",
            time_from_attrs="true",
        )
        zones, sources = load("netherlands", 1, None)
        batches = regions(db, zones, 4326, False)
        if "series" in args.cases:
            (batch,) = batches
            result = measure(
                db,
                args.repeat,
                lambda: weather_series(db, zones, batch, args.hours, notices),
                backend=backend,
            )
            for hour in range(args.hours):
                start = hour * len(zones)
                verify_weather(
                    START + hour, zones, result["regions"][start : start + len(zones)]
                )
            yield dict(
                case="series",
                store=store,
                array="2m_temperature",
                units="K",
                epsg=4326,
                start_index=START,
                hours=args.hours,
                boundaries=sources,
                reference=dict(verified=True, chunks=args.hours, regions=len(zones)),
                **result,
            )
        if "weather" not in args.cases:
            return
        for index in range(START, START + args.hours):
            selector = {"time": {"index": index}}
            result = measure(
                db,
                args.repeat,
                lambda: polygons(db, "air", zones, batches, selector, notices),
                backend=backend,
            )
            stamp = verify_weather(index, zones, result["regions"])
            yield dict(
                case="weather",
                store=store,
                array="2m_temperature",
                units="K",
                epsg=4326,
                observed_at=stamp,
                index=index,
                boundaries=sources,
                reference=dict(verified=True, chunks=1, regions=len(zones)),
                **result,
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    cases = ["radar", "fields", "areas", "weather"]
    parser.add_argument("--cases", nargs="+", choices=[*cases, "series"], default=cases)
    parser.add_argument(
        "--weather-backend",
        choices=("https", "s3"),
        default="https",
        help="Read ERA5 with HTTPS (default) or anonymous S3 over TLS. Satellite reads always use HTTPS.",
    )
    parser.add_argument(
        "--weather-consolidated",
        action="store_true",
        help="Test the ERA5 .zmetadata manifest. It can be stale. Results are checked against the original data.",
    )
    parser.add_argument("--fields", type=int, default=1000)
    parser.add_argument("--hours", type=int, default=3)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument(
        "--max-concurrent-reads",
        type=int,
        choices=range(1, 33),
        metavar="1..32",
        default=4,
        help="Maximum simultaneous object reads per scan (default 4). Use 1 for serial reads.",
    )
    args = parser.parse_args()
    if not {"weather", "series"}.intersection(args.cases):
        if args.weather_backend == "s3":
            parser.error("--weather-backend s3 requires the weather or series case")
        if args.weather_consolidated:
            parser.error("--weather-consolidated requires the weather or series case")
    if not (
        1 <= args.fields <= 1000 and 1 <= args.hours <= 24 and 1 <= args.repeat <= 5
    ):
        parser.error("Choose 1–1000 fields, 1–24 hours and 1–5 repetitions")
    with tempfile.TemporaryDirectory(prefix="remote_", dir="/tmp") as root:
        with database(Path(root)) as db:
            pg, gis = db.execute(
                "SELECT current_setting('server_version'), postgis_lib_version()"
            ).fetchone()
            layers = []
            for layer in run(db, args):
                if layer["case"] in ("weather", "series"):
                    layer["consolidated_v2"] = args.weather_consolidated
                layers.append(layer)
                print(
                    layer["case"],
                    layer["median_seconds"],
                    "seconds, verified",
                    file=sys.stderr,
                    flush=True,
                )
            print(
                json.dumps(
                    dict(
                        postgresql=pg,
                        postgis=gis,
                        max_concurrent_reads=args.max_concurrent_reads,
                        layers=layers,
                    ),
                    allow_nan=False,
                    indent=2,
                )
            )
