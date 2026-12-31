"""Compare one ERA5 hour on public HTTPS with SQL, xarray/Dask and Zarr-Python."""
# /// script
# requires-python = ">=3.11,<3.12"
# dependencies = [
#   "affine==2.4.0", "numpy==1.26.4", "numcodecs==0.15.1",
#   "requests==2.32.3", "shapely==2.1.1", "xarray==2025.12.0",
#   "dask[array]==2025.11.0", "pandas==2.2.3", "zarr==2.18.7",
#   "urllib3==2.8.1", "certifi==2026.11.20",
#   "psycopg[binary]==3.3.4", "pyproj==3.7.0", "rasterio==1.4.3"
# ]
# ///

import argparse
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import platform
import sys
import tempfile
from time import perf_counter

from numcodecs import blosc
import numpy as np
import psycopg

from https import (
    START,
    STORE,
    database,
    load,
    regions,
    register,
    verify_weather,
    weather_series,
)
from readers import DATA, FIELD, WORKERS, aggregate, python_pair, snapshot
from weather import original_hour

ENGINES = ("pg_default", "xarray", "pg_manifest", "zarr", "pg_reuse")


def sql_pair(engine, dsn, zones, batch, objects):
    """Start a separate backend per pair, then execute two autocommit statements."""
    notices = []

    def capture(diag):
        prefix = "pg_zarr batch "
        if diag.message_primary.startswith(prefix):
            notices.append(json.loads(diag.message_primary[len(prefix) :]))

    manifest = engine != "pg_default"
    results = []
    with psycopg.connect(dsn, autocommit=True, prepare_threshold=None) as db:
        db.execute("SET TIME ZONE 'UTC'")
        db.execute("SET statement_timeout = '10min'")
        db.execute("SET client_min_messages = debug1")
        db.add_notice_handler(capture)
        register(
            db,
            "air",
            STORE,
            "time timestamptz, latitude float8, longitude float8, value real",
            FIELD,
            max_concurrent_reads=WORKERS,
            spatial_srid="4326",
            time_from_attrs="true",
            consolidated_v2=str(manifest).lower(),
        )
        if engine == "pg_reuse":
            db.execute("ALTER SERVER air OPTIONS (ADD reuse_https_connections 'true')")
        for _ in range(2):
            start = perf_counter()
            rows, (io,) = weather_series(db, zones, batch, 1, notices)
            seconds = perf_counter() - start
            metadata = 1 if manifest else 16
            if (
                io["backend"] != "http"
                or io["chunks_missing"]
                or io["metadata_gets"] != metadata
                or io["coordinate_gets"] != 3
                or io["data_gets"] != 1
                or io["gets"] != metadata + 4
                or io["data_bytes"] != objects[DATA][1]
                or (
                    manifest
                    and io["encoded_bytes"] != sum(size for _, size in objects.values())
                )
            ):
                raise RuntimeError(f"Unexpected direct ERA5 reads for {engine}")
            results.append((seconds, io, rows))
        db.execute("DROP SERVER air CASCADE")
    return results


def versions(db):
    names = (
        "xarray",
        "dask",
        "zarr",
        "numpy",
        "pandas",
        "shapely",
        "numcodecs",
        "urllib3",
        "psycopg",
    )
    extensions = db.execute(
        "SELECT extname, extversion FROM pg_extension WHERE extname IN ('pg_zarr', 'postgis')"
    )
    return dict(
        python=platform.python_version(),
        postgresql=db.execute("SHOW server_version").fetchone()[0],
        **dict(extensions),
        **{name: version(name) for name in names},
    )


def run(rounds):
    started = datetime.now(timezone.utc).isoformat()
    blosc.set_nthreads(1)
    zones, boundaries = load("netherlands", 1, None)
    if len(zones) != 13 or any(zone.geom.bounds[0] < 0 for zone in zones):
        raise ValueError("Expected 13 regions east of Greenwich")
    objects = snapshot()
    trials = []
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, database(Path(tmp)) as db:
        environment = versions(db)
        (batch,) = regions(db, zones, 4326, False)
        # Direct Blosc decode and known quarter-degree centers, outside all timers.
        reference = aggregate(
            zones,
            batch,
            (
                np.array([START]),
                90 - np.arange(721) / 4,
                np.arange(1440) / 4,
                original_hour(START)[None, :, :],
            ),
        )
        for i in range(rounds):
            for engine in ENGINES[i:] + ENGINES[:i]:
                if engine.startswith("pg_"):
                    pair = sql_pair(engine, db.info.dsn, zones, batch, objects)
                else:
                    pair = python_pair(engine, zones, batch, objects)
                for state, (seconds, io, rows) in zip(
                    ("first", "repeat"), pair, strict=True
                ):
                    if rows != reference:
                        raise ValueError(
                            f"Round {i + 1} {engine} {state} differs from the ERA5 reference"
                        )
                    trials.append(
                        dict(
                            round=i + 1,
                            engine=engine,
                            state=state,
                            seconds=seconds,
                            io=io,
                            regions=rows,
                            verified=True,
                        )
                    )
                print(f"Round {i + 1}/{rounds} {engine} verified", file=sys.stderr)
    # Cross-check with the existing independent grid implementation and a new fetch.
    verify_weather(START, zones, reference)
    if objects != snapshot():
        raise RuntimeError("ERA5 object generations changed during the comparison")
    return dict(
        started=started,
        rounds=rounds,
        workers=WORKERS,
        store=STORE,
        array=FIELD,
        index=START,
        units="K",
        boundaries=boundaries,
        versions=environment,
        platform=f"{platform.system()} {platform.release()} {platform.machine()}",
        polygons_sha256=hashlib.sha256(b"".join(raw for _, raw in batch)).hexdigest(),
        generations={k: g for k, (g, _) in objects.items()},
        reference=reference,
        trials=trials,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rounds",
        type=int,
        choices=(1, 5),
        default=5,
        help="Five balanced rotations (default) or one smoke round",
    )
    args = parser.parse_args()
    print(json.dumps(run(args.rounds), allow_nan=False))
