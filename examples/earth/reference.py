"""Independent center tests on the unsplit source grid, without Zarr or PostGIS."""

import math

import numpy as np
import shapely
from pyproj import Transformer
from shapely.ops import transform


def verify_results(grid, zones, results):
    to_native = Transformer.from_crs(4326, grid.epsg, always_xy=True)
    height, width = grid.values.shape
    a = grid.transform
    x = a.c + (np.arange(width) + 0.5) * a.a
    y = a.f + (np.arange(height) + 0.5) * a.e
    for region, result in zip(zones, results, strict=True):
        g = transform(to_native.transform, region.geom)
        shapely.prepare(g)
        w, s, e, n = g.bounds
        ix = np.flatnonzero((x >= w) & (x <= e))
        iy = np.flatnonzero((y >= s) & (y <= n))
        if result["id"] != region.id:
            raise AssertionError("Region order mismatch")
        cells = valid = 0
        low, high, total = math.inf, -math.inf, 0.0
        # Bound temporary masks even for a large region.
        for offset in range(0, len(iy), 128):
            rows = iy[offset : offset + 128]
            inside = shapely.intersects_xy(g, x[ix][None, :], y[rows, None])
            values = grid.values[np.ix_(rows, ix)][inside]
            cells += values.size
            values = values[np.isfinite(values)]
            if values.size:
                valid += values.size
                low = min(low, float(values.min()))
                high = max(high, float(values.max()))
                total += float(values.sum(dtype=np.float64))
        expected = dict(
            count=cells,
            valid_count=valid,
            min=low,
            max=high,
            sum=total,
            avg=total / valid if valid else None,
        )
        for key, value in expected.items():
            if not valid and key not in ("count", "valid_count"):
                value = None
            actual = result[key]
            if key in ("avg", "sum") and value is not None and actual is not None:
                if math.isclose(actual, value, rel_tol=1e-9, abs_tol=1e-8):
                    continue
            if actual != value:
                raise AssertionError(
                    f"{grid.name} {region.id} {key} {actual} != {value}"
                )
