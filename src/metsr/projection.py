"""Transverse Mercator and UTM conversions for SUMO networks, without pyproj.

Other projections use pyproj when it is installed.
"""

from functools import lru_cache
import math

from .errors import MapError, require

_A, _F = 6378137.0, 1 / 298.257223563  # WGS84
_N = _F / (2 - _F)
_RECTIFYING = _A / (1 + _N) * (1 + _N**2 / 4 + _N**4 / 64)
_ALPHA = (_N / 2 - 2 * _N**2 / 3 + 5 * _N**3 / 16, 13 * _N**2 / 48 - 3 * _N**3 / 5, 61 * _N**3 / 240)
_BETA = (_N / 2 - 2 * _N**2 / 3 + 37 * _N**3 / 96, _N**2 / 48 + _N**3 / 15, 17 * _N**3 / 480)
_DELTA = (2 * _N - 2 * _N**2 / 3 - 2 * _N**3, 7 * _N**2 / 3 - 8 * _N**3 / 5, 56 * _N**3 / 15)
_E = 2 * math.sqrt(_N) / (1 + _N)


class TransverseMercator:
    """Convert between WGS84 degrees and meters with Krüger's series (sub-millimeter)."""

    def __init__(self, lat_0=0.0, lon_0=0.0, k=1.0, x_0=0.0, y_0=0.0):
        self.lon_0, self.k, self.x_0, self.y_0 = lon_0, k, x_0, y_0
        self._northing_0 = self._conformal(lat_0, lon_0)[1] if lat_0 else 0.0

    def _conformal(self, lat, lon):
        phi, delta = math.radians(lat), math.radians(lon - self.lon_0)
        t = math.sinh(math.atanh(math.sin(phi)) - _E * math.atanh(_E * math.sin(phi)))
        xi, eta = math.atan2(t, math.cos(delta)), math.asinh(math.sin(delta) / math.hypot(t, math.cos(delta)))
        north = xi + sum(a * math.sin(2 * j * xi) * math.cosh(2 * j * eta) for j, a in enumerate(_ALPHA, 1))
        east = eta + sum(a * math.cos(2 * j * xi) * math.sinh(2 * j * eta) for j, a in enumerate(_ALPHA, 1))
        return self.k * _RECTIFYING * east, self.k * _RECTIFYING * north

    def forward(self, lon, lat):
        """Return easting and northing in meters."""
        east, north = self._conformal(lat, lon)
        return self.x_0 + east, self.y_0 + north - self._northing_0

    def inverse(self, x, y):
        """Return longitude and latitude in degrees."""
        xi = (y - self.y_0 + self._northing_0) / (self.k * _RECTIFYING)
        eta = (x - self.x_0) / (self.k * _RECTIFYING)
        xi_p = xi - sum(b * math.sin(2 * j * xi) * math.cosh(2 * j * eta) for j, b in enumerate(_BETA, 1))
        eta_p = eta - sum(b * math.cos(2 * j * xi) * math.sinh(2 * j * eta) for j, b in enumerate(_BETA, 1))
        chi = math.asin(math.sin(xi_p) / math.cosh(eta_p))
        lat = chi + sum(d * math.sin(2 * j * chi) for j, d in enumerate(_DELTA, 1))
        return self.lon_0 + math.degrees(math.atan2(math.sinh(eta_p), math.cos(xi_p))), math.degrees(lat)


class _ProjProjection:
    def __init__(self, text):
        pyproj = require("pyproj", "viz", f"The projection {text!r}")
        crs = pyproj.CRS.from_user_input(text)
        self._forward = pyproj.Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform
        self._inverse = pyproj.Transformer.from_crs(crs, "EPSG:4326", always_xy=True).transform

    def forward(self, lon, lat):
        return self._forward(lon, lat)

    def inverse(self, x, y):
        return self._inverse(x, y)


@lru_cache(maxsize=32)
def projection(text):
    """Build a projection from a PROJ string such as SUMO's ``projParameter``."""
    if not text or text.strip() in ("!", "-"):
        raise MapError("The network has no projection (projParameter), so its position on Earth is unknown")
    fields = dict(part.lstrip("+").partition("=")[::2] for part in text.split())
    wgs84 = fields.get("ellps", "WGS84") == "WGS84" and fields.get("datum", "WGS84") == "WGS84"
    if wgs84 and fields.get("units", "m") == "m" and "towgs84" not in fields:
        if fields.get("proj") == "tmerc":
            scale = float(fields.get("k") or fields.get("k_0") or 1)
            return TransverseMercator(float(fields.get("lat_0", 0)), float(fields.get("lon_0", 0)), scale,
                                      float(fields.get("x_0", 0)), float(fields.get("y_0", 0)))
        if fields.get("proj") == "utm":
            return TransverseMercator(0.0, int(fields["zone"]) * 6 - 183, 0.9996, 500000.0,
                                      10000000.0 if "south" in fields else 0.0)
    return _ProjProjection(text)
