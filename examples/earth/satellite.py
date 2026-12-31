"""Read native, bounded Sentinel windows from Microsoft Planetary Computer."""

from collections.abc import Callable
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import math
import re
from xml.etree import ElementTree

import numpy as np
import rasterio
import requests
from affine import Affine
from rasterio.warp import transform_bounds
from rasterio.windows import Window, from_bounds

from grid import Grid

API = "https://planetarycomputer.microsoft.com/api"
PRODUCTS = {
    "s1": ("sentinel-1-rtc", ("vv",)),
    "s2": ("sentinel-2-l2a", ("B04", "B08", "SCL", "product-metadata")),
}
MAX_PIXELS = 25_000_000


def _signed_assets(item, keys):
    # A short-lived read token is scoped to a single Azure container.
    hrefs = {key: item["assets"][key]["href"] for key in keys}
    root = re.match(
        r"https://([a-z0-9]+)\.blob\.core\.windows\.net/([a-z0-9-]+)/", hrefs[keys[0]]
    )
    if not root or any(not h.startswith(root[0]) or "?" in h for h in hrefs.values()):
        raise ValueError("Expected unsigned Sentinel assets in one Azure container")
    response = requests.get(f"{API}/sas/v1/token/{root[1]}/{root[2]}", timeout=30)
    response.raise_for_status()
    token = response.json()["token"]
    return {k: f"{h}?{token}" for k, h in hrefs.items()}


def _window(src, bbox):
    if (
        not src.crs
        or not src.crs.to_epsg()
        or src.transform.a <= 0
        or src.transform.e >= 0
        or src.transform.b
        or src.transform.d
    ):
        raise ValueError("Expected north-up, EPSG-referenced imagery")
    bounds = transform_bounds("EPSG:4326", src.crs, *bbox)
    w = from_bounds(*bounds, transform=src.transform)
    x, y = max(0, math.floor(w.col_off)), max(0, math.floor(w.row_off))
    right = min(src.width, math.ceil(w.col_off + w.width))
    bottom = min(src.height, math.ceil(w.row_off + w.height))
    if right <= x or bottom <= y:
        raise ValueError("Requested bounds fall outside the scene")
    if (right - x) * (bottom - y) > MAX_PIXELS:
        raise ValueError(f"Sentinel window exceeds {MAX_PIXELS:,} pixels")
    return Window(x, y, right - x, bottom - y)


def _calibration(xml):
    """Read ESA L2A BOA conversion for red and NIR (zero-based IDs 3 and 7)."""
    root = ElementTree.fromstring(xml)
    baseline = root.findtext(".//{*}PROCESSING_BASELINE", "")
    scale = float(root.findtext(".//{*}BOA_QUANTIFICATION_VALUE", ""))
    by_id = {
        node.get("band_id"): float(node.text or "")
        for node in root.findall(".//{*}BOA_ADD_OFFSET")
    }
    if not by_id and float(baseline) < 4:
        by_id = {"3": 0, "7": 0}
    if not baseline or not {"3", "7"} <= by_id.keys():
        raise ValueError("Missing Sentinel-2 baseline or BOA offsets")
    if scale <= 0 or not all(math.isfinite(n) for n in (scale, by_id["3"], by_id["7"])):
        raise ValueError("Invalid Sentinel-2 calibration")
    return baseline, scale, {"B04": by_id["3"], "B08": by_id["7"]}


def _ndvi(urls, win, crs, transform, red, source):
    with rasterio.open(urls["B08"]) as band:
        if band.crs != crs or band.transform != transform:
            raise ValueError("Sentinel-2 red and NIR grids differ")
        nir = band.read(1, window=win, out_dtype="float32", masked=True).filled(np.nan)
        if nir.shape != red.shape:
            raise ValueError("NIR does not cover the selected red window")
    with rasterio.open(urls["SCL"]) as band:
        if band.crs != crs or band.transform != transform * Affine.scale(2):
            raise ValueError("Expected a co-registered 20 m classification grid")
        # Each 20 m label covers 2x2 pixels. Use global indices for odd crop origins.
        rows = (np.arange(win.height) + win.row_off) // 2
        cols = (np.arange(win.width) + win.col_off) // 2
        if rows[-1] >= band.height or cols[-1] >= band.width:
            raise ValueError("Classification does not cover the selected red window")
        scl = band.read(1, window=((rows[0], rows[-1] + 1), (cols[0], cols[-1] + 1)))
        labels = scl[np.ix_(rows - rows[0], cols - cols[0])]

    response = requests.get(urls["product-metadata"], timeout=30)
    response.raise_for_status()
    baseline, scale, offsets = _calibration(response.content)
    source.update(
        processing_baseline=baseline,
        boa_add_offset=offsets,
        boa_quantification_value=scale,
        scl_classes=[4, 5, 6],
        mask="Vegetation, bare/nonvegetated and water, valid DN, nonnegative BOA, positive sum",
        formula="(B08 - B04) / (B08 + B04) using BOA = (DN + offset) / quantification",
    )
    valid = np.isin(labels, source["scl_classes"]) & (red > 0) & (nir > 0)
    # The common quantification factor cancels in this ratio.
    red += offsets["B04"]
    nir += offsets["B08"]
    denominator = nir + red
    valid &= (red >= 0) & (nir >= 0) & (denominator > 0)
    return np.divide(nir - red, denominator, out=np.full_like(red, np.nan), where=valid)


@dataclass(frozen=True)
class Scene:
    """A window header and its deferred pixel read, valid inside open_scene."""

    shape: tuple[int, int]
    transform: Affine
    epsg: int
    observed_at: str
    datatake: str | None
    read: Callable[[], Grid]


@contextmanager
def _asset_errors(item_id):
    try:
        yield
    except (requests.RequestException, rasterio.errors.RasterioError, OSError):
        # Network exceptions can contain the signed blob URL.
        raise RuntimeError(f"Failed to read Sentinel assets for {item_id}") from None


@contextmanager
def open_scene(product, item_id, bbox):
    """Open the native grid before reading pixels so mosaic limits apply up front."""
    west, south, east, north = bbox
    if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
        raise ValueError("Invalid WGS84 bounds")
    if product not in PRODUCTS or not re.fullmatch(r"[A-Za-z0-9_-]+", item_id):
        raise ValueError("Expected a Sentinel product and STAC item ID")
    collection, keys = PRODUCTS[product]
    url = f"{API}/stac/v1/collections/{collection}/items/{item_id}"
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    item = response.json()
    if item["id"] != item_id or item["collection"] != collection:
        raise ValueError("Unexpected STAC item")
    source = dict(collection=collection, item_id=item_id, stac=url, assets=list(keys))
    urls = _signed_assets(item, keys)
    with (
        rasterio.Env(GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR", GDAL_HTTP_TIMEOUT="30"),
        ExitStack() as files,
    ):
        with _asset_errors(item_id):
            src = files.enter_context(rasterio.open(urls[keys[0]]))
            win = _window(src, bbox)
            transform = src.window_transform(win)
            crs, origin = src.crs, src.transform
            epsg = crs.to_epsg()
            observed_at = item["properties"]["datetime"]
            datatake = item["properties"].get("s2:datatake_id")

        # An earlier tile can fail while later tiles are open. Attribute errors
        # to the reader doing the I/O, independent of context exit order.
        @_asset_errors(item_id)
        def read():
            values = src.read(1, window=win, out_dtype="float32", masked=True).filled(
                np.nan
            )
            if product == "s1":
                name, units = "s1_vv", "gamma0 (linear power)"
                source.update(mask="Exclude nodata (-32768) and nonfinite VV")
                values[values == -32768] = np.nan
            else:
                name, units = "s2_ndvi", "1"
                values = _ndvi(urls, win, crs, origin, values, source)
            values[~np.isfinite(values)] = np.nan
            return Grid(name, values, transform, epsg, units, observed_at, source)

        yield Scene(
            (win.height, win.width),
            transform,
            epsg,
            observed_at,
            datatake,
            read,
        )


def satellite(product, item_id, bbox) -> Grid:
    """Return one scene's projected pixel envelope for a WGS84 west/south/east/north box."""
    with open_scene(product, item_id, bbox) as scene:
        return scene.read()
