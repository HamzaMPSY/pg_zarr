"""Offline tests of ordered NDVI overlap, window bounds and alignment."""

from dataclasses import replace
import json
from unittest.mock import patch

import numpy as np
from affine import Affine

from grid import Grid
from mosaic import _combine, mosaic
from satellite import Scene


def _scene(item, left, values):
    grid = Grid(
        "s2_ndvi",
        np.array(values, dtype=np.float32),
        Affine(10, 0, left, 0, -10, 5800000),
        32631,
        "1",
        "2024-08-12T10:46:29Z",
        {"item_id": item},
    )
    return Scene(
        grid.values.shape,
        grid.transform,
        grid.epsg,
        grid.observed_at,
        "pass",
        lambda: grid,
    )


def _unexpected_read():
    raise AssertionError("Read pixels before validating input headers")


def check_mosaic():
    west = _scene("west", 600000, [[0.1, np.nan, 0.2], [0.3, np.inf, np.nan]])
    east = _scene("east", 600010, [[0.7, 0.8, 0.9], [np.nan, 0.5, 0.4]])
    grid = _combine([west, east])
    expected = np.array(
        [[0.1, 0.7, 0.2, 0.9], [0.3, np.nan, 0.5, 0.4]], dtype=np.float32
    )
    np.testing.assert_array_equal(grid.values, expected)
    if (
        grid.transform != west.transform
        or grid.source["source_pixels"] != 12
        or grid.source["overlap_pixels"] != 4
        or [s["contributed_pixels"] for s in grid.source["scenes"]] != [3, 4]
    ):
        raise AssertionError("Incorrect overlap or provenance")

    # Only a conflict between two valid cells can change with priority.
    expected[0, 2] = 0.8
    reverse = _combine([east, west])
    np.testing.assert_array_equal(reverse.values, expected)
    if reverse.transform != west.transform:
        raise AssertionError("Changing priority changed pixel coordinates")

    # Three coincident windows have six overlapping centers, even when masked.
    empty = np.full((2, 3), np.nan)
    triple = _combine([_scene("a", 600000, empty), _scene("b", 600000, empty), west])
    if triple.source["overlap_pixels"] != 6 or np.isfinite(triple.values).sum() != 3:
        raise AssertionError("Triple overlap or invalid samples were counted twice")

    invalid = [
        (replace(east, datatake=None), "datatake"),
        (replace(east, datatake="other"), "datatake"),
        (replace(east, observed_at="2024-08-13T10:46:29Z"), "time"),
        (replace(east, epsg=32632), "CRS"),
        (
            replace(east, transform=west.transform * Affine.translation(0.5, 0)),
            "aligned",
        ),
        (replace(east, transform=west.transform * Affine.scale(2)), "aligned"),
        (replace(east, transform=west.transform * Affine.translation(4, 0)), "gaps"),
        (replace(west, shape=(5000, 5000)), "limit"),
        (
            replace(east, transform=west.transform * Affine.translation(0, 9_000_000)),
            "limit",
        ),
    ]
    for scene, reason in invalid:
        try:
            _combine([replace(west, read=_unexpected_read), scene])
        except ValueError as exc:
            if reason in str(exc):
                continue
            raise
        raise AssertionError(f"Accepted incompatible scene ({reason})")
    invalid_ids = [["x"], ["x", "x"], list("abcdefghi")]
    with patch("mosaic.open_scene", side_effect=AssertionError("Unexpected I/O")):
        for ids in invalid_ids:
            try:
                mosaic(ids, (4.4, 52.4, 4.7, 52.5))
            except ValueError:
                continue
            raise AssertionError("Accepted duplicate or out-of-bounds item count")
    return {
        "verified": True,
        "overlap_pixels": grid.source["overlap_pixels"],
        "invalid_inputs_rejected": len(invalid) + len(invalid_ids),
    }


if __name__ == "__main__":
    print(json.dumps(check_mosaic()))
