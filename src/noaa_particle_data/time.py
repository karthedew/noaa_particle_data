"""Exact source GPS timestamps and leap-second-aware UTC representations.

GPS is a continuous time scale. Its epoch is 1980-01-06 00:00:00 GPS,
equivalent to 1980-01-06 00:00:19 TAI. Astropy's ``gps`` format implements
this relationship. UTC strings retain leap seconds that datetime64 cannot.
"""

import hashlib
from datetime import date
from decimal import Decimal, localcontext
from functools import lru_cache
from importlib.metadata import version
from pathlib import Path

import numpy as np
from astropy.time import Time
from astropy.utils import iers
from astropy_iers_data import IERS_LEAP_SECOND_FILE
from numpy.typing import NDArray

NS_SECOND = 1_000_000_000
NS_DAY = 86_400 * NS_SECOND
GPS_EPOCH = date(1980, 1, 6)
INVALID_GPS_NS = np.iinfo(np.int64).min


def leap_second_text() -> str:
    """Archive the actual table as well as its version and checksum."""
    return Path(IERS_LEAP_SECOND_FILE).read_text(encoding="ascii")


@lru_cache(maxsize=1)
def time_metadata() -> dict:
    """Use the pinned, bundled leap table without network-dependent updates."""
    iers.conf.auto_download = False
    table = iers.LeapSeconds.open(IERS_LEAP_SECOND_FILE)
    table.update_erfa_leap_seconds(initialize_erfa=True)
    return {
        "library": "astropy",
        "astropy_version": version("astropy"),
        "pyerfa_version": version("pyerfa"),
        "astropy_iers_data_version": version("astropy-iers-data"),
        "leap_seconds_sha256": hashlib.sha256(Path(IERS_LEAP_SECOND_FILE).read_bytes()).hexdigest(),
        "leap_seconds_expires": table.expires.isot,
        "gps_epoch": "1980-01-06T00:00:00 GPS",
        "source_time_scale": "GPS",
        "utc_representation": "ISO 8601, nine fractional digits, including second 60",
        "conversion": "source decimal day -> exact integer GPS ns -> Astropy gps -> UTC isot",
        "auto_download": False,
    }


def gps_nanoseconds(year: int, decimal_day: str) -> int:
    """Convert a source decimal token without a floating-point intermediate."""
    with localcontext() as context:
        context.prec = 60
        day = Decimal(decimal_day)
        if not day.is_finite() or day < 1:
            raise ValueError(f"Invalid decimal day: {decimal_day}")
        # A file spanning New Year can express an overflowing day in its base year.
        # Honor that source representation rather than inferring the year from its name.
        offset = (day - 1) * NS_DAY
        if offset != offset.to_integral_value():
            raise ValueError(
                f"Timestamp is not exactly representable in nanoseconds: {decimal_day}"
            )
        result = (date(year, 1, 1) - GPS_EPOCH).days * NS_DAY + int(offset)
    if not INVALID_GPS_NS < result <= np.iinfo(np.int64).max:
        raise ValueError("Timestamp outside the int64 GPS nanosecond range")
    return result


def utc_iso(gps_ns: NDArray[np.int64]) -> NDArray[np.str_]:
    """Convert integer GPS ns to UTC, preserving leap seconds and subsecond digits."""
    time_metadata()
    result = np.full(gps_ns.shape, "", dtype="U29")
    valid = gps_ns != INVALID_GPS_NS
    if valid.any():
        seconds, remainder = np.divmod(gps_ns[valid], NS_SECOND)
        times = Time(
            seconds.astype(np.float64),
            remainder.astype(np.float64) / NS_SECOND,
            format="gps",
            precision=9,
        )
        result[valid] = times.utc.isot
    return result


def convert_times(
    years: NDArray, tokens: list[str], *, year_fill: int | float | None, day_fill: float | None
) -> dict[str, NDArray]:
    """Keep missing timestamps as records, with an explicit validity indicator."""
    ticks = np.full(len(tokens), INVALID_GPS_NS, dtype=np.int64)
    for index, (year, token) in enumerate(zip(years, tokens, strict=True)):
        day = Decimal(token)
        if (year_fill is not None and year == year_fill) or (
            day_fill is not None and day == Decimal(str(day_fill))
        ):
            continue
        if not day.is_finite() or not np.isfinite(year):
            continue
        ticks[index] = gps_nanoseconds(int(year), token)
    return {
        "decimal_day_text": np.asarray(tokens, dtype=np.dtypes.StringDType()),
        "time_gps_ns": ticks,
        "time_utc_iso": utc_iso(ticks),
        "time_valid": ticks != INVALID_GPS_NS,
    }
