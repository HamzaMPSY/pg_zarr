"""Select hourly data from the global ARCO ERA5 store using the installed FDW."""

import json
import math
from datetime import datetime, timedelta, timezone

import numpy as np
from affine import Affine
from psycopg import sql

from grid import Grid
from zones import fetch

STORE = "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3"
EPOCH = datetime(1900, 1, 1, tzinfo=timezone.utc)


def original_hour(index):
    """Independently decode the original global Blosc chunk, outside PostgreSQL."""
    from numcodecs import blosc

    raw = fetch(f"{STORE}/2m_temperature/{index}.0.0", 5 * 1024**2)
    original = np.empty((721, 1440), dtype="<f4")
    if int.from_bytes(raw[4:8], "little") != original.nbytes:
        raise ValueError("Unexpected ERA5 decoded chunk length")
    blosc.decompress(raw, original)
    return original


def _check_hour(index, values, xs, ys):
    original = original_hour(index)
    subset = original[np.ix_(360 - ys, xs % 1440)]
    np.testing.assert_array_equal(values, subset)


def weather(conn, bounds, start, hours, verify):
    """Select a dense window of centers in quarter-degree integer coordinates."""
    if (
        not 1 <= hours <= 24
        or start.tzinfo is None
        or start.utcoffset() != timedelta(0)
    ):
        raise ValueError("Choose a UTC hour and 1–24 hourly samples")
    if start.minute or start.second or start.microsecond:
        raise ValueError("ERA5 samples are hourly")
    first = (start - EPOCH) // timedelta(hours=1)
    stop = start + timedelta(hours=hours - 1)
    attrs = json.loads(fetch(STORE + "/.zattrs", 65536))
    if (
        not attrs["valid_time_start"]
        <= start.date().isoformat()
        <= stop.date().isoformat()
        <= attrs["valid_time_stop"]
    ):
        raise ValueError("Time is outside the provider's finalized ERA5 interval")

    # Include a center beyond each bound. A small polygon can still cover zero centers.
    west, south, east, north = bounds
    xs = np.arange(max(-720, math.floor(4 * west)), min(719, math.ceil(4 * east)) + 1)
    ys = np.arange(math.ceil(4 * north), math.floor(4 * south) - 1, -1)
    if not len(xs) or not len(ys) or len(xs) * len(ys) * hours > 2_000_000:
        raise ValueError(
            "Select a smaller weather window or fewer hours (2M result cells)"
        )
    # ERA5 longitudes run eastward from 0. Restrict both sides of Greenwich.
    a, b = int(xs[0] % 1440) / 4, int(xs[-1] % 1440) / 4
    lon = (
        sql.SQL("longitude BETWEEN {} AND {}")
        if a <= b
        else sql.SQL("(longitude >= {} OR longitude <= {})")
    ).format(sql.Literal(a), sql.Literal(b))
    selector = {"time": {"index_range": {"start": first, "stop": first + hours}}}
    values = np.full((hours, len(ys), len(xs)), np.nan, np.float32)
    seen = np.zeros(values.shape, dtype=bool)
    with conn.transaction(force_rollback=True):
        conn.execute(
            sql.SQL(
                "CREATE SERVER era5 FOREIGN DATA WRAPPER zarr_fdw OPTIONS (store_url {})"
            ).format(sql.Literal(STORE))
        )
        conn.execute(
            sql.SQL("""
            CREATE FOREIGN TABLE t2m (time timestamptz, latitude float8, longitude float8, value real)
            SERVER era5 OPTIONS (array_group '2m_temperature', time_from_attrs 'true', dimension_selectors {})
        """).format(sql.Literal(json.dumps(selector)))
        )
        query = sql.SQL("""
            SELECT time, latitude, longitude, value FROM t2m
            WHERE latitude BETWEEN {} AND {} AND {}
        """).format(sql.Literal(float(ys[-1] / 4)), sql.Literal(float(ys[0] / 4)), lon)
        with conn.cursor(name="temperature") as cursor:
            cursor.execute(query)
            for t, lat, lng, value in cursor:
                h, rem = divmod(t - start, timedelta(hours=1))
                y = int(ys[0]) - round(lat * 4)
                x = (round(lng * 4) + 720) % 1440 - 720 - int(xs[0])
                if (
                    rem
                    or not 0 <= h < hours
                    or not 0 <= x < len(xs)
                    or not 0 <= y < len(ys)
                    or lng != (xs[x] % 1440) / 4
                    or lat != ys[y] / 4
                    or seen[h, y, x]
                ):
                    raise ValueError("Unexpected time or location on the ERA5 grid")
                seen[h, y, x] = True
                values[h, y, x] = value
    if not seen.all() or not np.isfinite(values).all():
        raise ValueError("Incomplete or nonfinite ERA5 window")
    for h, layer in enumerate(values):
        if verify:
            _check_hour(first + h, layer, xs, ys)
        yield Grid(
            "era5_t2m",
            layer,
            Affine(
                0.25, 0, float(xs[0]) / 4 - 0.125, 0, -0.25, float(ys[0]) / 4 + 0.125
            ),
            4326,
            "K",
            (start + timedelta(hours=h)).isoformat(),
            {
                "store": STORE,
                "variable": "2m_temperature",
                "index": first + h,
                "native_chunk": [1, 721, 1440],
            },
        )
