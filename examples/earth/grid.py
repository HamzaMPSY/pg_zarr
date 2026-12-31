"""The source adapters retain each product's own pixel grid."""

from dataclasses import dataclass

import numpy as np
from affine import Affine
from shapely.geometry.base import BaseGeometry


@dataclass(frozen=True)
class Grid:
    name: str
    values: np.ndarray  # 2D float32, NaN marks invalid samples
    transform: Affine  # pixel corners, north up
    epsg: int
    units: str
    observed_at: str
    source: dict  # public, JSON serializable provenance


@dataclass(frozen=True)
class Zone:
    id: str
    kind: str
    geom: BaseGeometry  # EPSG:4326 Polygon or MultiPolygon
