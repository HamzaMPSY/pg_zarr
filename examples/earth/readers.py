"""Direct, uncached ERA5 object reads for the two Python comparison clients."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import timedelta
from threading import Lock
from time import perf_counter

import certifi
import dask.array as da
import numpy as np
import shapely
import urllib3
import xarray as xr
import zarr

from https import EPOCH, START, STORE

WORKERS = 4
FIELD = "2m_temperature"
DIMS = ("time", "latitude", "longitude")
NAMES = (*DIMS, FIELD)
DATA = f"{FIELD}/{START}.0.0"
CHUNKS = (DATA, "time/16", "latitude/0", "longitude/0")
MANIFEST = ".zmetadata"


class HTTPS(zarr.storage.Store):
    """Allow only the five objects needed for this hour. Never list or retry."""

    _writeable = _erasable = _listable = False

    def __init__(self):
        self.pool = urllib3.PoolManager(
            num_pools=1,
            maxsize=WORKERS,
            block=True,
            cert_reqs="CERT_REQUIRED",
            ca_certs=certifi.where(),
        )
        self.lock = Lock()
        self.calls = {}

    def __getitem__(self, key):
        if key not in (*CHUNKS, MANIFEST):
            raise RuntimeError(f"Unexpected ERA5 key {key!r}")
        with self.pool.request(
            "GET",
            f"{STORE}/{key}",
            headers={"Accept-Encoding": "identity"},
            timeout=urllib3.Timeout(connect=10, read=60),
            retries=False,
            redirect=False,
            preload_content=False,
            decode_content=False,
        ) as response:
            headers = response.headers
            generation = headers.get("x-goog-generation", "")
            size = int(headers.get("Content-Length", 0))
            if (
                response.status != 200
                or headers.get("Content-Encoding", "identity") != "identity"
                or not generation.isdecimal()
                or not 0 < size <= 8 * 1024**2
            ):
                raise RuntimeError(f"Unexpected ERA5 response for {key}")
            body = response.read()
            if len(body) != size:
                raise RuntimeError(f"Incomplete ERA5 object {key}")
            with self.lock:
                if key in self.calls:
                    raise RuntimeError(f"Duplicate GET for {key}")
                self.calls[key] = (generation, size)
            return body

    def getitems(self, keys, *, contexts):
        # Avoid existence probes. Missing objects must abort the comparison.
        return {key: self[key] for key in keys}

    def __iter__(self):
        raise NotImplementedError

    def __len__(self):
        raise NotImplementedError

    def __setitem__(self, key, value):
        raise PermissionError

    def __delitem__(self, key):
        raise PermissionError

    def __dask_tokenize__(self):
        return (STORE, id(self))

    def close(self):
        self.pool.clear()


def snapshot():
    """Bracket all trials with untimed generation and size checks."""
    with closing(HTTPS()) as store:
        for key in (*CHUNKS, MANIFEST):
            store[key]
        return store.calls


def aggregate(zones, batch, arrays):
    times, lat, lon, temperature = arrays
    index = int(times.item())
    stamp = (EPOCH + timedelta(hours=index)).isoformat()
    rows = []
    for zone, (_, raw) in zip(zones, batch, strict=True):
        geom = shapely.from_wkb(raw)
        w, s, e, n = geom.bounds
        x = np.flatnonzero((w <= lon) & (lon <= e))
        y = np.flatnonzero((s <= lat) & (lat <= n))
        mask = shapely.intersects_xy(geom, lon[x][None, :], lat[y][:, None])
        cells = temperature[0][np.ix_(y, x)][mask]
        valid = cells[np.isfinite(cells)]
        total = float(valid.sum(dtype=np.float64)) if valid.size else None
        rows.append(
            dict(
                id=zone.id,
                kind=zone.kind,
                index=index,
                observed_at=stamp,
                count=cells.size,
                valid_count=valid.size,
                sum=total,
                min=float(valid.min()) if valid.size else None,
                max=float(valid.max()) if valid.size else None,
                avg=total / valid.size if valid.size else None,
            )
        )
    return rows


def fetch(handle, pool, engine):
    hour = slice(START, START + 1)
    if engine == "xarray":
        # Slice before building the Dask graph for this very long time axis.
        view = handle[list(NAMES)].isel(time=hour).chunk(dict.fromkeys(DIMS, -1))
        if not all(isinstance(view[k].data, da.Array) for k in NAMES):
            raise RuntimeError("Expected all four variables to use Dask")
        loaded = view.compute(scheduler="threads", pool=pool, num_workers=WORKERS)
        return [loaded[k].values for k in NAMES]

    def read(key):
        return handle[key][hour if key in ("time", FIELD) else slice(None)]

    return list(pool.map(read, NAMES))


def python_pair(engine, zones, batch, objects):
    """Keep the open dataset and workers for exactly one immediate repeat."""
    results = []
    first = perf_counter()
    with closing(HTTPS()) as store, ThreadPoolExecutor(WORKERS) as pool:
        if engine == "xarray":
            handle = xr.open_dataset(
                store,
                engine="zarr",
                consolidated=True,
                chunks=None,
                decode_cf=False,
                create_default_indexes=False,
                cache=False,
            )
        else:
            handle = zarr.open_consolidated(store, mode="r")
        try:
            for fresh in (True, False):
                if not fresh:
                    store.calls.clear()
                start = first if fresh else perf_counter()
                arrays = fetch(handle, pool, engine)
                rows = aggregate(zones, batch, arrays)
                seconds = perf_counter() - start
                keys = (*CHUNKS, MANIFEST) if fresh else CHUNKS
                if store.calls != {k: objects[k] for k in keys}:
                    raise RuntimeError(f"{engine} read changed or incomplete objects")
                time, lat, lon, data = arrays
                attrs = handle["time"].attrs
                dims = (
                    handle[FIELD].dims
                    if engine == "xarray"
                    else handle[FIELD].attrs["_ARRAY_DIMENSIONS"]
                )
                if (
                    tuple(dims) != DIMS
                    or time.item() != START
                    or data.shape != (1, 721, 1440)
                    or attrs["units"] != "hours since 1900-01-01 00:00:00"
                    or attrs["calendar"] != "proleptic_gregorian"
                    or handle[FIELD].attrs["units"] != "K"
                ):
                    raise ValueError("Unexpected ERA5 time, grid or units")
                np.testing.assert_array_equal(lat, 90 - np.arange(721) / 4)
                np.testing.assert_array_equal(lon, np.arange(1440) / 4)
                io = dict(
                    backend="http",
                    gets=len(keys),
                    metadata_gets=int(fresh),
                    coordinate_gets=3,
                    data_gets=1,
                    data_bytes=store.calls[DATA][1],
                    encoded_bytes=sum(size for _, size in store.calls.values()),
                )
                results.append((seconds, io, rows))
        finally:
            if engine == "xarray":
                handle.close()
    return results
