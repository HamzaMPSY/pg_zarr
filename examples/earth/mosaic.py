"""Build a single native-grid NDVI layer from aligned tiles of one Sentinel-2 pass."""

from contextlib import ExitStack

import numpy as np
from affine import Affine

from grid import Grid
from satellite import MAX_PIXELS, open_scene

SEAM_ITEMS = (
    "S2B_MSIL2A_20240812T104629_R051_T31UEU_20240812T134520",
    "S2B_MSIL2A_20240812T104629_R051_T31UFU_20240812T134520",
)


def _layout(scenes):
    first = scenes[0]
    left = min(s.transform.c for s in scenes)
    top = max(s.transform.f for s in scenes)
    transform = Affine(10, 0, left, 0, -10, top)
    height = width = source_pixels = 0
    windows = []
    for s in scenes:
        if (
            not first.datatake
            or not first.observed_at
            or (s.datatake != first.datatake or s.observed_at != first.observed_at)
        ):
            raise ValueError("Mosaic requires the same Sentinel-2 datatake and time")
        if s.epsg != first.epsg or not (
            32601 <= s.epsg <= 32660 or 32701 <= s.epsg <= 32760
        ):
            raise ValueError("Mosaic requires one native UTM CRS")
        col = round((s.transform.c - left) / 10)
        row = round((top - s.transform.f) / 10)
        if s.transform != transform * Affine.translation(col, row):
            raise ValueError("Mosaic requires aligned north-up 10 m pixels")
        h, w = s.shape
        height, width = max(height, row + h), max(width, col + w)
        source_pixels += h * w
        windows.append((slice(row, row + h), slice(col, col + w)))

    if source_pixels > MAX_PIXELS or height * width > MAX_PIXELS:
        raise ValueError(
            f"Mosaic inputs and output each have a {MAX_PIXELS:,} pixel limit"
        )
    # Geometric coverage is independent of clouds and other invalid observations.
    coverage = np.zeros((height, width), dtype=np.uint8)
    for window in windows:
        coverage[window] += 1
    if not coverage.all():
        raise ValueError("Mosaic has gaps in its rectangular window coverage")
    source = dict(
        collection="sentinel-2-l2a",
        datatake=first.datatake,
        policy="First finite NDVI in item order after per-scene masking",
        source_pixels=source_pixels,
        overlap_pixels=int(np.count_nonzero(coverage > 1)),
        scenes=[],
    )
    return transform, (height, width), windows, source


def _combine(scenes):
    transform, shape, windows, source = _layout(scenes)
    values = np.full(shape, np.nan, dtype=np.float32)
    for scene, window in zip(scenes, windows, strict=True):
        grid = scene.read()
        if grid.name != "s2_ndvi" or grid.values.shape != scene.shape:
            raise ValueError("Expected Sentinel-2 NDVI covering the planned window")
        target = values[window]
        valid = np.isfinite(grid.values)
        take = valid & np.isnan(target)
        np.copyto(target, grid.values, where=take)
        source["scenes"].append(
            dict(
                grid.source,
                row=window[0].start,
                column=window[1].start,
                shape=list(scene.shape),
                valid_pixels=int(np.count_nonzero(valid)),
                contributed_pixels=int(np.count_nonzero(take)),
            )
        )
        del grid, valid, take
    return Grid(
        "s2_ndvi", values, transform, scenes[0].epsg, "1", scenes[0].observed_at, source
    )


def mosaic(item_ids, bbox) -> Grid:
    """Read 2–8 distinct Sentinel-2 items in priority order, without reprojection."""
    if (
        isinstance(item_ids, str)
        or not 2 <= len(item_ids) <= 8
        or len(set(item_ids)) != len(item_ids)
    ):
        raise ValueError("Specify 2–8 distinct Sentinel-2 items for a mosaic")
    with ExitStack() as stack:
        scenes = [
            stack.enter_context(open_scene("s2", item, bbox)) for item in item_ids
        ]
        return _combine(scenes)
