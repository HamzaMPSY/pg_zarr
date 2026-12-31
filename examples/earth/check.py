"""Offline regression checks for tiling, coverage, NULLs and input validation."""

import json

import numpy as np
from affine import Affine
from psycopg import sql
from shapely.geometry import Polygon, box

from check_mosaic import check_mosaic
from grid import Grid, Zone
from reference import verify_results
from zonal import _array, _metadata, summarize
from zones import load


def check_axes(conn, tmp):
    """Test a fast Y axis and a trailing auxiliary axis on unordered X."""
    xs = np.array([5, 1, 3, 4, 2], dtype=float)
    ys = np.array([40, 39, 38], dtype=float)
    values = xs[:, None] * 100 + ys[None, :]
    values[2, 1] = np.nan
    bands = np.stack([np.zeros_like(values), values], axis=0)
    # The clip 2 <= x <= 4, 38 <= y <= 39 includes six centers, one masked.
    expected = (6, 5, 238.0, 439.0, 1692.0)
    for axis in (0, 2):
        path = tmp / f"band_{axis}"
        path.mkdir()
        _metadata(path / ".zgroup", {"zarr_format": 2})
        _array(path / "x", xs, ["x"], {"axis": "X"})
        _array(path / "y", ys, ["y"], {"axis": "Y"})
        _array(path / "band", np.array([1, 2]), ["band"], {})
        dims = ["x", "y"]
        dims.insert(axis, "band")
        _array(
            path / "value",
            np.moveaxis(bands, 0, axis),
            dims,
            {"epsg_code": 4326, "_FillValue": "NaN"},
        )
        with conn.transaction(force_rollback=True):
            conn.execute(
                sql.SQL(
                    "CREATE SERVER axes FOREIGN DATA WRAPPER zarr_fdw OPTIONS (store_url {})"
                ).format(sql.Literal(path.as_uri()))
            )
            conn.execute("""
                CREATE FOREIGN TABLE cube (x float8, y float8, band float8, value float8)
                SERVER axes OPTIONS (array_group 'value', decode_cf 'true')
            """)
            actual = conn.execute("""
                SELECT count, valid_count, min, max, sum
                FROM zarr_zonal_stats_batch('cube',
                    ARRAY[ST_AsEWKB(ST_MakeEnvelope(2, 38, 4, 39, 4326))],
                    '{"band":{"index":1}}')
            """).fetchone()
            if actual != expected:
                raise AssertionError(f"Incorrect reduction for {dims}: {actual}")


def check(conn, tmp):
    check_axes(conn, tmp)
    # A descending Y axis and a partially filled final chunk in both directions.
    values = np.arange(259 * 258, dtype=np.float32).reshape(259, 258)
    values[:80, :75] = np.nan
    grid = Grid(
        "test",
        values,
        Affine(0.001, 0, 5, 0, -0.001, 53),
        4326,
        "1",
        "2024-01-01T00:00:00Z",
        {},
    )
    full = box(5, 52.741, 5.258, 53)
    hole = box(5.12, 52.85, 5.135, 52.9)
    zones = [
        Zone("all", "test", full),
        Zone("hole", "test", Polygon(full.exterior, [hole.exterior])),
        Zone("duplicate", "test", full),
        Zone("masked", "test", box(5.01, 52.95, 5.02, 52.96)),
        Zone("partial", "test", box(5.1, 52.73, 5.2, 52.8)),
        Zone("outside", "test", box(8, 40, 9, 41)),
        Zone("tiny", "test", box(5.1, 52.8, 5.10001, 52.80001)),
    ]
    split = summarize(conn, tmp / "split", grid, zones, 128)
    whole = summarize(conn, tmp / "whole", grid, zones, 512)
    verify_results(grid, zones, split)
    if (
        split != whole
        or split[0]["count"] != values.size
        or split[0]["valid_count"] != values.size - 6000
        or split[3]["count"] == 0
        or split[3]["sum"] is not None
        or [r["coverage"] for r in split[-3:]] != ["partial", "outside", "full"]
        or split[-1]["avg"] is not None
    ):
        raise AssertionError("Tile summaries or coverage labels differ")
    path = tmp / "invalid.geojson"
    for doc in [
        {"type": "LineString", "coordinates": [[0, 0], [1, 1]]},
        {"type": "Polygon", "coordinates": [[[0, 0], [1, 1], [0, 1], [1, 0], [0, 0]]]},
        {
            "type": "FeatureCollection",
            "features": [
                {"type": "Feature", "id": "same", "geometry": full.__geo_interface__}
                for _ in range(2)
            ],
        },
    ]:
        path.write_text(json.dumps(doc))
        try:
            load("custom", 1, path)
        except ValueError:
            continue
        raise AssertionError("Invalid GeoJSON accepted")
    return {
        "verified": True,
        "regions": len(zones),
        "logical_cells": values.size,
        "invalid_inputs_rejected": 3,
        "mosaic": check_mosaic(),
    }
