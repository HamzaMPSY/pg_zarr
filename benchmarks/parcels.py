"""Measure HTTP requests for the pg_zarr demo and four equivalent parcel queries.

From this checkout, run python3 benchmarks/parcels.py --delay-ms 5 --runs 5
with pg_zarr and PostGIS already installed in the pg_config installation.
Add --scattered to put parcels far apart on a larger synthetic grid.
Uses only a private temporary cluster and the repository's loopback HTTP fixture.
"""

from pathlib import Path
import argparse
import json
import math
import shutil
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import http_server as fixture  # noqa: E402

# The fixture's second time is 3600 milliseconds since the Unix epoch.
# Each of these ten adjacent polygons covers four cell centers, including boundaries.
SETUP = """
CREATE EXTENSION pg_zarr;
CREATE EXTENSION postgis;
CREATE SERVER test_http FOREIGN DATA WRAPPER zarr_fdw
  OPTIONS (store_url :'url', allow_insecure_http 'true', compressed_cache_bytes '0');
CREATE FOREIGN TABLE temperature (
    time timestamptz, y double precision, x double precision, value real
) SERVER test_http OPTIONS (array_group 'nested/raw', time_from_attrs 'true');
CREATE FOREIGN TABLE snapshot (
    time timestamptz, y double precision, x double precision, value real
) SERVER test_http
  OPTIONS (array_group 'nested/raw', time_from_attrs 'true', consolidated_v2 'true');
CREATE TABLE parcels AS
SELECT 1 + a + 5*b AS id, ST_MakeEnvelope(100+10*a, 10+10*b, 110+10*a, 20+10*b, 3857) AS geom
FROM generate_series(0,4) a, generate_series(0,1) b;
ANALYZE parcels;
"""
SCATTERED = """
TRUNCATE parcels;
INSERT INTO parcels
SELECT id, ST_MakeEnvelope(100+10*i, 10+10*i, 110+10*i, 20+10*i, 3857)
FROM unnest(ARRAY[0,24,56,80,112,136,168,192,224,248]) WITH ORDINALITY p(i,id);
ANALYZE parcels;
"""


def make_grid(temp):
    # Keep the time, CRS and attributes of the fixture, with a larger x/y grid.
    root = Path(temp) / "fixtures"
    base = root / "e2e.zarr" / "nested"
    source = ROOT / "tests" / "fixtures" / "e2e.zarr" / "nested"
    base.mkdir(parents=True)
    for group in (source.parent, source):
        dest = base if group == source else base.parent
        for name in (".zgroup", ".zattrs"):
            shutil.copyfile(group / name, dest / name)
    for axis in ("time", "spatial_ref"):
        shutil.copytree(source / axis, base / axis)
    for axis in ("x", "y", "raw"):
        out = base / axis
        out.mkdir()
        shutil.copyfile(source / axis / ".zattrs", out / ".zattrs")
        meta = json.loads((source / axis / ".zarray").read_text())
        if axis == "raw":
            meta.update(shape=[2, 256, 256], chunks=[2, 16, 16])
            for y in range(16):
                for x in range(16):
                    values = [
                        t * 65536 + (y * 16 + j) * 256 + x * 16 + i
                        for t in range(2)
                        for j in range(16)
                        for i in range(16)
                    ]
                    (out / f"0.{y}.{x}").write_bytes(struct.pack("<512f", *values))
        else:
            meta.update(shape=[256], chunks=[256])
            low = 100 if axis == "x" else 10
            (out / "0").write_bytes(
                struct.pack("<256d", *(low + i * 10 for i in range(256)))
            )
        (out / ".zarray").write_text(json.dumps(meta))
    return root


DEMO = "SELECT count(*), sum(value) FROM temperature WHERE x=110 AND y=20"
SEPARATE = """
SELECT p.id, s.valid_count, s.avg
FROM parcels p
CROSS JOIN LATERAL zarr_zonal_stats(
    'public.temperature', ST_AsEWKB(p.geom), '{"time":{"index":1}}'
) s
ORDER BY p.id
"""
SHARED = """
WITH cells AS MATERIALIZED (
    SELECT ST_SetSRID(ST_MakePoint(x,y), srid) AS center, value
    FROM zarr_cells_by_time(
        'public.temperature',
        (SELECT ST_AsEWKB(ST_Envelope(ST_Collect(geom))) FROM parcels),
        '1970-01-01 00:00:03+00', '1970-01-01 00:00:04+00'
    )
)
SELECT p.id, count(c.value), avg(c.value)
FROM parcels p LEFT JOIN cells c ON ST_Covers(p.geom,c.center)
GROUP BY p.id ORDER BY p.id
"""

BATCH = """
SELECT region_index, valid_count, avg
FROM zarr_zonal_stats_batch(
    'public.temperature',
    (SELECT array_agg(ST_AsEWKB(geom) ORDER BY id) FROM parcels),
    '{"time":{"index":1}}'
)
ORDER BY region_index
"""

QUERIES = {
    "per_polygon": SEPARATE,
    "envelope": SHARED,
    "batch": BATCH,
    "snapshot_batch": BATCH.replace("public.temperature", "public.snapshot"),
}


def write_snapshot(root, *, omit=None):
    base = root / "e2e.zarr"
    metadata = {
        path.relative_to(base).as_posix(): json.loads(path.read_bytes())
        for path in base.rglob("*")
        if path.name in (".zgroup", ".zarray", ".zattrs")
    }
    if omit is not None:
        del metadata[omit]
    (base / ".zmetadata").write_text(
        json.dumps(
            {"zarr_consolidated_format": 1, "metadata": metadata}, separators=(",", ":")
        )
    )


def check_snapshot(counts):
    metadata = {
        key: n
        for key, n in counts.items()
        if key.endswith((".zgroup", ".zarray", ".zattrs", "zarr.json", ".zmetadata"))
    }
    if metadata != {".zmetadata": 1}:
        raise RuntimeError(f"Expected one metadata GET, got {metadata}")


def profile(sql, query):
    with fixture.STATS_LOCK:
        fixture.STATS.clear()
    rows = sql(query).splitlines()
    with fixture.STATS_LOCK:
        counts = fixture.STATS["probe"].paths.copy()
    chunks = {k: n for k, n in counts.items() if k.startswith("nested/raw/0.")}
    root = fixture.FIXTURE_ROOT / "e2e.zarr"
    size = sum(
        (root / k).stat().st_size * n for k, n in counts.items() if (root / k).is_file()
    )
    return rows, counts, chunks, size


def compare(sql, runs, scattered):
    rows, counts, chunks, size = profile(sql, DEMO)
    print("Filtered aggregate GETs", sum(counts.values()), "body bytes", size)
    if any(n != 1 for n in counts.values()) or sum(counts.values()) != (
        21 if scattered else 23
    ):
        raise RuntimeError(f"Unexpected keys in single scan: {counts}")
    snapshot_query = DEMO.replace("FROM temperature", "FROM snapshot")
    result, reads, data, size = profile(sql, snapshot_query)
    check_snapshot(reads)
    if (
        result != rows
        or data != chunks
        or sum(reads.values()) != sum(counts.values()) - 17
    ):
        raise RuntimeError(f"Snapshot aggregate mismatch: {result}, {reads}")
    print("Snapshot aggregate GETs", sum(reads.values()), "body bytes", size)
    expected = 10 if scattered else 2
    baseline = None
    for label, query in QUERIES.items():
        rows, counts, chunks, size = profile(sql, query)
        if len(rows) != 10 or any(row.split("|")[1] != "4" for row in rows):
            raise RuntimeError(
                f"Expected four covered centers in each of ten parcels: {rows}"
            )
        if label == "per_polygon":
            baseline = (rows, set(chunks))
        if rows != baseline[0]:
            raise RuntimeError(
                f"{label} disagrees with per_polygon: {rows} vs {baseline[0]}"
            )
        if label == "snapshot_batch":
            check_snapshot(counts)
        if label.endswith("batch") and (
            len(chunks) != expected
            or set(chunks) != baseline[1]
            or any(n != 1 for n in counts.values())
        ):
            raise RuntimeError(
                f"Expected one read per key and {expected} touched chunks: {counts}"
            )
        print(
            f"{label:12} {sum(counts.values()):4} GETs  {sum(chunks.values()):3} data GETs  {size:8} body bytes",
            flush=True,
        )
    print("Matched all ten rows. Each touched batch chunk was read once.", flush=True)
    times = {name: [] for name in QUERIES}
    names = list(QUERIES)
    for i in range(runs):
        # Rotate which query gets the first sample of each round.
        for name in names:
            plan = json.loads(
                sql("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + QUERIES[name])
            )
            times[name].append(plan[0]["Execution Time"])
        names = names[1:] + names[:1]
    for label, values in times.items():
        if values:
            print(
                f"{label:14} median {statistics.median(values):.3f} ms  samples {values}"
            )
    # Fault injection in the temporary copy only. Loose x metadata still exists.
    write_snapshot(fixture.FIXTURE_ROOT, omit="nested/x/.zarray")
    try:
        sql(snapshot_query, expect_failure=True)
    except subprocess.CalledProcessError as error:
        if "nested/x" not in error.stderr:
            raise
        print("Missing coordinate metadata rejected without fallback.")
    else:
        raise RuntimeError("Incomplete snapshot failed to stop the query")


def measure(server, temp, runs, scattered):
    bindir = Path(subprocess.check_output(["pg_config", "--bindir"], text=True).strip())
    data = Path(temp) / "data"
    log = Path(temp) / "postgres.log"
    ctl = [bindir / "pg_ctl", "-D", data, "-w"]
    url = f"http://127.0.0.1:{server.server_port}/stores/probe/plain/e2e.zarr"

    def sql(stmt, *, expect_failure=False):
        result = subprocess.run(
            [
                bindir / "psql",
                "-X",
                "-qAt",
                "-h",
                temp,
                "-p",
                "57415",
                "-U",
                "demo",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-v",
                "url=" + url,
            ],
            input=stmt + ";\n",
            text=True,
            capture_output=True,
        )
        if result.returncode and not expect_failure:
            print(result.stderr, file=sys.stderr)
        result.check_returncode()
        return result.stdout.strip()

    subprocess.run(
        [
            bindir / "initdb",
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
        check=True,
        stdout=subprocess.DEVNULL,
    )
    try:
        subprocess.run(
            [
                *ctl,
                "-l",
                log,
                "-o",
                f"-k {temp} -p 57415 -c listen_addresses=''",
                "start",
            ],
            check=True,
        )
        sql(SETUP + (SCATTERED if scattered else ""))
        print(sql("SELECT version()"))
        print(sql("SELECT extname, extversion FROM pg_extension ORDER BY 1"))
        compare(sql, runs, scattered)
    finally:
        if (data / "postmaster.pid").exists():
            subprocess.run([*ctl, "-m", "fast", "stop"], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--delay-ms", type=float, default=0)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--scattered", action="store_true")
    args = parser.parse_args()
    if not math.isfinite(args.delay_ms) or args.delay_ms < 0 or args.runs < 0:
        parser.error("--delay-ms and --runs must be finite and nonnegative")

    class Handler(fixture.Handler):
        disable_nagle_algorithm = True

        def do_GET(self):
            if args.delay_ms:
                time.sleep(args.delay_ms / 1000)
            super().do_GET()

    print("Server delay per GET (ms)", args.delay_ms, flush=True)
    with fixture.ZarrHttpServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with tempfile.TemporaryDirectory(prefix="parcel_", dir="/tmp") as temp:
                if args.scattered:
                    fixture.FIXTURE_ROOT = make_grid(temp)
                else:
                    fixture.FIXTURE_ROOT = Path(temp) / "fixtures"
                    shutil.copytree(
                        ROOT / "tests" / "fixtures" / "e2e.zarr",
                        fixture.FIXTURE_ROOT / "e2e.zarr",
                    )
                write_snapshot(fixture.FIXTURE_ROOT)
                measure(server, temp, args.runs, args.scattered)
        finally:
            server.shutdown()
            thread.join()
