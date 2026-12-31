"""Public boundary presets and WGS84 GeoJSON inputs. No geometries are uploaded."""

import json
from pathlib import Path
from urllib.parse import urlsplit

import requests
from shapely.geometry import box, shape

from grid import Zone

PDOK = "https://api.pdok.nl"
ADMIN = PDOK + "/kadaster/brk-bestuurlijke-gebieden/ogc/v1/collections/"
CROPS = PDOK + "/rvo/gewaspercelen/ogc/v1/collections/brpgewas/items"
FIELDS = (5.54, 52.43, 5.71, 52.55)
SMR = (12.39, 43.88, 12.53, 44.0)
SNAPSHOT = "64c2d8ecd0fe8481558ab931dbeeb8a5f74353ee79406e3b10576d22fb4e03ed"
BOUNDARIES = f"https://www.geoboundaries.org/data/snapshots/{SNAPSHOT}/gbOpen/SMR"
MAX_BYTES = 16 * 1024**2
MAX_ZONES = 4096


def fetch(url, limit=MAX_BYTES):
    with requests.get(url, stream=True, timeout=(10, 75), allow_redirects=False) as r:
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code} fetching {url}")
        data = bytearray()
        for block in r.iter_content(65536):
            if len(data) + len(block) > limit:
                raise ValueError(f"Response exceeds {limit} bytes")
            data.extend(block)
    return data


def _collection(url, sources):
    doc = json.loads(fetch(url))
    sources.append({"url": url, "timestamp": doc.get("timeStamp")})
    return doc


def fields(n, sources):
    if not 1 <= n <= 1000:
        raise ValueError("Choose 1–1000 fields")
    bbox = box(*FIELDS)
    url = CROPS + "?f=json&bbox=" + ",".join(map(str, FIELDS)) + "&limit=1000"
    chosen = {}
    for _ in range(8):
        page = _collection(url, sources)
        for f in page["features"]:
            props = f["properties"]
            if props["category"] not in ("Bouwland", "Grasland"):
                continue
            geom = shape(f["geometry"])
            if geom.is_valid and bbox.covers(geom):
                key = f"{props['jaar']}/{f['id']}"
                chosen[key] = Zone(key, "field", geom)
                if len(chosen) == n:
                    return list(chosen.values())
        url = next(
            (link["href"] for link in page["links"] if link["rel"] == "next"), None
        )
        if not url or urlsplit(url)._replace(query="").geturl() != CROPS:
            break
    raise ValueError(
        f"Only {len(chosen)} complete agricultural parcels found for {n} requested"
    )


def custom(path: Path):
    """Feature IDs survive batching. With no ID, use one-based file order."""
    if path.stat().st_size > MAX_BYTES:
        raise ValueError("GeoJSON exceeds 16 MiB")
    doc = json.loads(path.read_bytes())
    if "crs" in doc:
        raise ValueError("Provide RFC 7946 GeoJSON in WGS84 longitude, latitude")
    if doc["type"] == "FeatureCollection":
        features = doc["features"]
    elif doc["type"] == "Feature":
        features = [doc]
    else:
        features = [{"geometry": doc}]
    if not 1 <= len(features) <= MAX_ZONES:
        raise ValueError("Expected 1–4096 features")
    out = []
    for i, feature in enumerate(features, 1):
        geom = feature.get("geometry")
        if not geom or geom["type"] not in ("Polygon", "MultiPolygon"):
            raise ValueError(f"Feature {i} must be a Polygon or MultiPolygon")
        if "crs" in geom or "crs" in feature:
            raise ValueError("Unexpected GeoJSON CRS override")
        out.append(Zone(str(feature.get("id", i)), "custom", shape(geom)))
    return out


def load(case, n, geojson):
    sources, zones = [], []
    if case == "netherlands":
        for collection, kind, count in [
            ("landgebied", "country", 1),
            ("provinciegebied", "province", 12),
        ]:
            url = ADMIN + collection + "/items?f=json&limit=20"
            items = _collection(url, sources)["features"]
            if len(items) != count:
                raise ValueError(f"Expected {count} {collection} boundaries")
            zones += [
                Zone(f["properties"]["naam"], kind, shape(f["geometry"])) for f in items
            ]
    elif case == "san-marino":
        for level, kind in enumerate(("country", "district")):
            url = f"{BOUNDARIES}/ADM{level}/geoBoundaries-SMR-ADM{level}.geojson"
            items = _collection(url, sources)["features"]
            if len(items) != (1 if level == 0 else 9):
                raise ValueError(f"Unexpected San Marino {kind} count")
            zones += [
                Zone(f["properties"]["shapeName"], kind, shape(f["geometry"]))
                for f in items
            ]
    elif case == "fields":
        zones = fields(n, sources)
    if geojson:
        zones.extend(custom(geojson))
    if not zones or len(zones) > MAX_ZONES or len({z.id for z in zones}) != len(zones):
        raise ValueError("Provide 1–4096 polygons with unique IDs")
    for zone in zones:
        g = zone.geom
        if (
            g.geom_type not in ("Polygon", "MultiPolygon")
            or g.is_empty
            or not g.is_valid
            or g.has_z
            or getattr(g, "has_m", False)
        ):
            raise ValueError(f"Expected valid, nonempty, 2D polygons for {zone.id}")
        w, s, e, n = g.bounds
        if not (-180 <= w < e <= 180 and -90 <= s < n <= 90 and e - w <= 180):
            raise ValueError(f"Check WGS84 bounds or split the dateline for {zone.id}")
    return zones, sources


def extent(zones):
    w, s, e, n = zip(*(z.geom.bounds for z in zones))
    return min(w), min(s), max(e), max(n)
