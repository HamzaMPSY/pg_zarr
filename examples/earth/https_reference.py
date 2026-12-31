"""Independent raw-DN checks for the pinned EOPF v2 products."""

from collections import defaultdict
import math
from urllib.parse import urlsplit

from numcodecs import Blosc
import numpy as np
from pyproj import Transformer
import requests
import shapely
from shapely.ops import transform

SIDE = 2048
VV = "S01SIWGRD_20260831T054908_0025_C053_EF8F_012594_VV"


def _root(store, host):
    url = urlsplit(store.rstrip("/"))
    if (
        url.scheme != "https"
        or url.netloc not in (host, host + ":443")
        or url.query
        or url.fragment
        or not url.path.endswith(".zarr")
    ):
        raise ValueError("Expected a public EOPF HTTPS store")
    return url.geturl()


def _read(session, url, dtype="<u2", shape=(SIDE, SIDE)):
    """Bound encoded and decoded bytes using the known native chunk shape."""
    out = np.empty(shape, dtype=dtype)
    with session.get(url, stream=True, allow_redirects=False, timeout=(10, 60)) as r:
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code} fetching reference chunk")
        # A Blosc v1 uncompressed frame adds a 16-byte header.
        data = r.raw.read(out.nbytes + 17)
    if (
        len(data) > out.nbytes + 16
        or int.from_bytes(data[4:8], "little") != out.nbytes
        or int.from_bytes(data[12:16], "little") != len(data)
    ):
        raise ValueError("Unexpected Blosc reference chunk size")
    Blosc().decode(data, out=out)
    return out


def _stats(values):
    return values.size, int(values.min()), int(values.max()), int(values.sum())


def _compare(label, row, parts):
    count = sum(p[0] for p in parts)
    total = sum(p[3] for p in parts)
    expected = dict(
        count=count,
        valid_count=count,
        min=min((p[1] for p in parts), default=None),
        max=max((p[2] for p in parts), default=None),
        sum=total if count else None,
        avg=total / count if count else None,
    )
    for key, value in expected.items():
        actual = row[key]
        if key == "avg" and value is not None and actual is not None:
            if math.isclose(actual, value, rel_tol=1e-12):
                continue
        if actual != value:
            raise AssertionError(f"{label} {key}: SQL {actual}, reference {value}")


def verify_s1(store, array_group, row):
    """Check the VV GRD sensor-index window, without assigning a map CRS."""
    if array_group.strip("/") not in (
        VV,
        VV + "/measurements",
        VV + "/measurements/grd",
    ):
        raise ValueError("Expected the pinned VV array group")
    base = _root(store, "data.eodc.eu") + f"/{VV}/measurements"
    with requests.Session() as session:
        session.trust_env = False
        values = _read(session, base + "/grd/4.6")
    _compare("VV 4.6", row, [_stats(values)])
    return dict(verified=True, chunks=1, regions=1)


def _segments(axis, low, high):
    """Return matching center indexes in each native chunk."""
    indexes = np.flatnonzero((axis >= low) & (axis <= high))
    return {k: indexes[indexes // SIDE == k] for k in np.unique(indexes // SIDE)}


def verify_s2(store, zones, rows):
    """Compare raw B04 integer summaries, including DN zero, in region order."""
    base = _root(store, "objects.eodc.eu") + "/measurements/reflectance/r10m"
    to_utm = Transformer.from_crs(4326, 32631, always_xy=True)
    jobs = defaultdict(list)
    parts = [[] for _ in zones]
    with requests.Session() as session:
        session.trust_env = False
        x = _read(session, base + "/x/0", "<f4", (10980,))
        y = _read(session, base + "/y/0", "<f4", (10980,))
        np.testing.assert_array_equal(x, 600005 + 10 * np.arange(10980))
        np.testing.assert_array_equal(y, 5900035 - 10 * np.arange(10980))
        for i, zone in enumerate(zones):
            geom = transform(to_utm.transform, zone.geom)
            shapely.prepare(geom)
            west, south, east, north = geom.bounds
            cols = _segments(x, west, east)
            for j, iy in _segments(y, south, north).items():
                for k, ix in cols.items():
                    jobs[j, k].append((i, geom, iy, ix))
        if len(jobs) > 9:
            raise ValueError("Reference region exceeds nine B04 chunks")
        for (j, k), regions in jobs.items():
            block = _read(session, f"{base}/b04/{j}.{k}")
            for i, geom, iy, ix in regions:
                inside = shapely.intersects_xy(geom, x[ix][None, :], y[iy, None])
                samples = block[np.ix_(iy % SIDE, ix % SIDE)][inside]
                if samples.size:
                    parts[i].append(_stats(samples))
    for zone, row, pieces in zip(zones, rows, parts, strict=True):
        _compare(zone.id, row, pieces)
    return dict(verified=True, chunks=len(jobs), regions=len(zones))
