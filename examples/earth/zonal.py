"""Compute cell-center summaries over disjoint native pixels using pg_zarr."""

from __future__ import annotations

import json
import math
from pathlib import Path
from uuid import uuid4

import numpy as np
from psycopg import sql
from shapely import wkb
from shapely.geometry import box

from grid import Grid, Zone

CHUNK = 256
MAX_CELLS = 10_000_000
MAX_EWKB = 8 * 1024 * 1024

BATCH_SQL = """
    SELECT region_index, count, valid_count, min, max, sum
    FROM zarr_zonal_stats_batch(%s, %s::bytea[])
    ORDER BY region_index
"""


def _metadata(path, value):
    path.write_text(json.dumps(value, allow_nan=False), encoding="utf-8")


def _array(path, data, dimensions, attrs):
    """Write uncompressed C-order v2 chunks, including physical edge padding."""
    path.mkdir()
    chunks = tuple(min(CHUNK, n) for n in data.shape)
    coord = data.ndim == 1
    fill = 0 if coord else np.nan
    _metadata(
        path / ".zarray",
        {
            "zarr_format": 2,
            "shape": data.shape,
            "chunks": chunks,
            "dtype": "<f8" if coord else "<f4",
            "order": "C",
            "compressor": None,
            "filters": None,
            "fill_value": 0 if coord else "NaN",
        },
    )
    _metadata(path / ".zattrs", {"_ARRAY_DIMENSIONS": dimensions, **attrs})
    for key in np.ndindex(*(math.ceil(n / c) for n, c in zip(data.shape, chunks))):
        source = data[tuple(slice(i * c, (i + 1) * c) for i, c in zip(key, chunks))]
        dest = np.full(chunks, fill, dtype="<f8" if coord else "<f4")
        dest[tuple(slice(n) for n in source.shape)] = source
        dest.tofile(path / ".".join(map(str, key)))


def _tile(path, grid, pixels, xs, ys):
    path.mkdir()
    _metadata(path / ".zgroup", {"zarr_format": 2})
    _array(path / "x", xs, ["x"], {"axis": "X"})
    _array(path / "y", ys, ["y"], {"axis": "Y"})
    _array(
        path / "value",
        pixels,
        ["y", "x"],
        {
            "_FillValue": "NaN",
            "epsg_code": int(grid.epsg),
            "units": grid.units,
            "observed_at": grid.observed_at,
        },
    )


def _project(conn, zone, epsg):
    geom = zone.geom
    if (
        geom.geom_type not in ("Polygon", "MultiPolygon")
        or geom.is_empty
        or not geom.is_valid
        or geom.has_z
        or getattr(geom, "has_m", False)
    ):
        raise ValueError(f"Expected a valid nonempty 2D polygon for {zone.id!r}")
    raw = geom.wkb
    if len(raw) + 4 > MAX_EWKB:
        raise ValueError(f"Region {zone.id!r} exceeds 8 MiB EWKB")
    # Let the same PostGIS installation resolve the native CRS for the
    # footprint, tile pruning and final per-cell coverage tests.
    (ewkb,) = conn.execute(
        "SELECT ST_AsEWKB(ST_Transform(ST_GeomFromWKB(%s, 4326), %s::int))",
        (raw, int(epsg)),
    ).fetchone()
    projected = wkb.loads(ewkb)
    if projected.is_empty or not projected.is_valid or len(ewkb) > MAX_EWKB:
        raise ValueError(f"Invalid projected region for {zone.id!r}")
    return projected, ewkb


def _batches(regions, xs, ys):
    # Ascending lookup vectors give inclusive envelope counts even when Y
    # descends. Every merged per-chunk window still fits inside the tile.
    batch = []
    candidates = size = 0
    chunks = math.ceil(len(xs) / CHUNK) * math.ceil(len(ys) / CHUNK)
    limit = min(4096, 262144 // chunks)
    for index, bounds, ewkb in regions:
        left, bottom, right, top = bounds
        nx = xs.searchsorted(right, "right") - xs.searchsorted(left)
        ny = ys[::-1].searchsorted(top, "right") - ys[::-1].searchsorted(bottom)
        cells = int(nx) * int(ny)
        if not cells:
            continue
        if (
            len(batch) == limit
            or candidates + cells > MAX_CELLS
            or size + len(ewkb) > 2 * MAX_EWKB
        ):
            yield batch
            batch = []
            candidates = size = 0
        batch.append((index, ewkb))
        candidates += cells
        size += len(ewkb)
    if batch:
        yield batch


def _merge(result, count, valid, low, high, total):
    result["count"] += count
    if valid:
        result["valid_count"] += valid
        result["min"] = low if result["min"] is None else min(result["min"], low)
        result["max"] = high if result["max"] is None else max(result["max"], high)
        result["sum"] = (result["sum"] or 0.0) + total


def summarize(
    conn, directory: Path, grid: Grid, zones: list[Zone], tile_size: int = 1024
) -> list[dict]:
    """Use a new local store and rollback-only catalog objects on each call."""
    a = grid.transform
    if type(tile_size) is not int or not 1 <= tile_size <= 3072:
        raise ValueError("tile_size must be between 1 and 3072")
    if (
        grid.values.ndim != 2
        or not grid.values.size
        or grid.values.dtype != np.float32
        or not np.isfinite(a).all()
        or a.a <= 0
        or a.e >= 0
        or a.b
        or a.d
    ):
        raise ValueError("Expected a nonempty north-up float32 grid")
    height, width = grid.values.shape
    if math.ceil(height / tile_size) * math.ceil(width / tile_size) > 4096:
        raise ValueError(
            "More than 4096 tile directories requested, increase tile_size"
        )
    footprint = box(a.c, a.f, a.c + width * a.a, a.f + height * a.e)
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        raise ValueError("Expected an empty Zarr directory")
    _metadata(directory / ".zgroup", {"zarr_format": 2})
    results = []
    regions = []
    name = "earth_" + uuid4().hex
    identifier = sql.Identifier(name)
    with conn.transaction(force_rollback=True):
        for i, zone in enumerate(zones):
            geom, ewkb = _project(conn, zone, grid.epsg)
            coverage = "outside"
            if footprint.intersects(geom):
                coverage = "full" if footprint.covers(geom) else "partial"
                regions.append((i, geom.bounds, ewkb))
            results.append(
                dict(
                    id=zone.id,
                    kind=zone.kind,
                    coverage=coverage,
                    count=0,
                    valid_count=0,
                    min=None,
                    max=None,
                    sum=None,
                    avg=None,
                )
            )

        conn.execute(
            sql.SQL(
                "CREATE SERVER {} FOREIGN DATA WRAPPER zarr_fdw OPTIONS (store_url {})"
            ).format(identifier, sql.Literal(directory.resolve().as_uri()))
        )
        conn.execute(
            sql.SQL("""
            CREATE FOREIGN TABLE {} (y float8, x float8, value float8)
            SERVER {} OPTIONS (array_group 'value', decode_cf 'true')
        """).format(identifier, identifier)
        )
        for r in range(0, height, tile_size):
            for c in range(0, width, tile_size):
                pixels = grid.values[r : r + tile_size, c : c + tile_size]
                if np.isinf(pixels).any():
                    raise ValueError("Infinite samples must be masked as NaN")
                # Global indices avoid coordinate drift at tile boundaries.
                xs = a.c + (np.arange(c, c + pixels.shape[1]) + 0.5) * a.a
                ys = a.f + (np.arange(r, r + pixels.shape[0]) + 0.5) * a.e
                path = directory / f"r{r}_c{c}"
                _tile(path, grid, pixels, xs, ys)
                conn.execute(
                    sql.SQL(
                        "ALTER FOREIGN TABLE {} OPTIONS (SET array_group {})"
                    ).format(identifier, sql.Literal(path.name + "/value"))
                )
                for batch in _batches(regions, xs, ys):
                    rows = conn.execute(
                        BATCH_SQL, (name, [b for _, b in batch])
                    ).fetchall()
                    for pos, ((i, _), row) in enumerate(
                        zip(batch, rows, strict=True), 1
                    ):
                        if row[0] != pos:
                            raise RuntimeError("Unexpected batch region order")
                        _merge(results[i], *row[1:])

    for result in results:
        if result["valid_count"]:
            result["avg"] = result["sum"] / result["valid_count"]
    return results
