"""Run live country, district, field or custom polygon statistics with pg_zarr."""
# /// script
# requires-python = ">=3.11,<3.13"
# dependencies = [
#   "affine==2.4.0", "numpy==1.26.4", "numcodecs==0.15.1",
#   "psycopg[binary]==3.3.4", "pyproj==3.7.0", "rasterio==1.4.3",
#   "requests==2.32.3", "shapely==2.1.1"
# ]
# ///

import argparse
from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from time import perf_counter

import numpy as np
import psycopg

from reference import verify_results
from satellite import satellite
from weather import weather
from zonal import summarize
from zones import FIELDS, SMR, extent, load

SCENES = {
    "fields": {
        "s1": "S1A_IW_GRDH_1SDV_20240831T172528_20240831T172553_055460_06C3E8_rtc",
        "s2": "S2B_MSIL2A_20240812T104629_R051_T31UFU_20240812T134520",
    },
    "san-marino": {
        "s1": "S1A_IW_GRDH_1SDV_20240728T170631_20240728T170656_054964_06B20A_rtc",
        "s2": "S2B_MSIL2A_20240728T095549_R122_T32TQP_20240728T114034",
    },
}


@contextmanager
def database(tmp):
    """Use a private socket and a disposable cluster, never a user's database."""
    bin_dir = Path(
        subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
    )
    data = tmp / "pg"
    ctl = [bin_dir / "pg_ctl", "-D", data, "-w"]
    subprocess.run(
        [
            bin_dir / "initdb",
            "-D",
            data,
            "-U",
            "demo",
            "-A",
            "trust",
            "--locale=C",
            "--encoding=UTF8",
            "--no-sync",
        ],
        stdout=subprocess.DEVNULL,
        check=True,
    )
    try:
        subprocess.run(
            [
                *ctl,
                "-l",
                tmp / "postgres.log",
                "-o",
                f"-k {tmp} -p 57415 -c listen_addresses=''",
                "start",
            ],
            stdout=subprocess.DEVNULL,
            check=True,
        )
        with psycopg.connect(
            host=str(tmp), port=57415, user="demo", dbname="postgres", autocommit=True
        ) as conn:
            conn.execute("CREATE EXTENSION pg_zarr")
            conn.execute("CREATE EXTENSION postgis")
            conn.execute("SET TIME ZONE 'UTC'")
            conn.execute("SET statement_timeout = '10min'")
            yield conn
    finally:
        if (data / "postmaster.pid").exists():
            subprocess.run(
                [*ctl, "-m", "fast", "stop"], stdout=subprocess.DEVNULL, check=True
            )


def products(conn, args, zones):
    bounds = extent(zones)
    for p in args.products:
        if p == "weather":
            yield from weather(conn, bounds, args.start, args.hours, args.verify)
        else:
            bbox = {"san-marino": SMR, "fields": FIELDS}.get(args.case, bounds)
            yield satellite(p, args.items[p], bbox)


def run(args):
    if args.self_check:
        from check import check

        with tempfile.TemporaryDirectory(prefix="check_", dir="/tmp") as directory:
            with database(Path(directory)) as conn:
                return check(conn, Path(directory))
    zones, sources = load(args.case, args.fields, args.geojson)
    report = {
        "case": args.case,
        "boundaries": sources,
        "tile_size": args.tile_size,
        "verified": args.verify,
        "layers": [],
    }
    with tempfile.TemporaryDirectory(prefix="earth_", dir="/tmp") as root:
        tmp = Path(root)
        dest = args.keep_zarr or tmp / "stores"
        dest.mkdir(parents=True, exist_ok=False)
        with database(tmp) as db:
            report["postgresql"], report["postgis"] = db.execute(
                "SELECT current_setting('server_version'), postgis_lib_version()"
            ).fetchone()
            for i, grid in enumerate(products(db, args, zones)):
                store = f"{i:02d}_{grid.name}"
                started = perf_counter()
                results = summarize(db, dest / store, grid, zones, args.tile_size)
                elapsed = perf_counter() - started
                if args.verify:
                    verify_results(grid, zones, results)
                report["layers"].append(
                    dict(
                        name=grid.name,
                        units=grid.units,
                        observed_at=grid.observed_at,
                        epsg=grid.epsg,
                        transform=list(grid.transform)[:6],
                        shape=list(grid.values.shape),
                        valid_pixels=int(np.isfinite(grid.values).sum()),
                        sha256_f32le=hashlib.sha256(
                            grid.values.astype("<f4", copy=False).tobytes()
                        ).hexdigest(),
                        source=grid.source,
                        store=store if args.keep_zarr else None,
                        zarr_and_sql_seconds=round(elapsed, 3),
                        regions=results,
                    )
                )
                print(
                    f"{grid.name} {grid.observed_at} {grid.values.shape} {len(zones)} zones, "
                    f"Zarr + SQL {elapsed:.3f}s" + (" verified" if args.verify else ""),
                    file=sys.stderr,
                    flush=True,
                )
    return report


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--case",
        choices=["netherlands", "san-marino", "fields", "custom"],
        default="netherlands",
    )
    parser.add_argument("--products", nargs="+", choices=["s1", "s2", "weather"])
    parser.add_argument(
        "--geojson", type=Path, help="Local WGS84 Polygon or MultiPolygon features"
    )
    parser.add_argument(
        "--fields",
        type=int,
        default=100,
        help="Number of complete parcels for --case fields",
    )
    parser.add_argument("--s1-item", help="Planetary Computer sentinel-1-rtc item ID")
    parser.add_argument("--s2-item", help="Planetary Computer sentinel-2-l2a item ID")
    parser.add_argument(
        "--start",
        type=datetime.fromisoformat,
        default="2024-08-12T12:00:00Z",
        help="First UTC hour of ERA5 data",
    )
    parser.add_argument("--hours", type=int, default=1)
    parser.add_argument("--tile-size", type=int, default=1024)
    parser.add_argument(
        "--keep-zarr", type=Path, help="Keep the generated stores under a new directory"
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Check every region against unsplit source values",
    )
    parser.add_argument(
        "--self-check",
        action="store_true",
        help="Run offline checks instead of fetching data",
    )
    args = parser.parse_args()
    if not 64 <= args.tile_size <= 3072:
        parser.error("Tile size must be between 64 and 3072")
    if args.case == "custom" and not args.geojson:
        parser.error("--case custom requires --geojson")
    args.items = {
        p: getattr(args, p + "_item") or SCENES.get(args.case, {}).get(p)
        for p in ("s1", "s2")
    }
    args.products = args.products or (
        ["s1", "s2"] if args.case in SCENES else ["weather"]
    )
    if len(set(args.products)) != len(args.products):
        parser.error("Specify each product once")
    for p in args.products:
        if p != "weather" and not args.items[p]:
            parser.error(f"Specify --{p}-item for this case")
    return args


if __name__ == "__main__":
    print(json.dumps(run(arguments()), allow_nan=False, ensure_ascii=False, indent=2))
