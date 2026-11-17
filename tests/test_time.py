from datetime import date

import numpy as np
import pytest

from noaa_particle_data.time import (
    GPS_EPOCH,
    INVALID_GPS_NS,
    NS_DAY,
    NS_SECOND,
    convert_times,
    gps_nanoseconds,
    utc_iso,
)


def test_decimal_digits_are_preserved_exactly():
    start = (date(2000, 12, 10) - GPS_EPOCH).days * NS_DAY
    assert gps_nanoseconds(2000, "345.000683") == start + 59_011_200_000
    assert gps_nanoseconds(2000, "345.000684") - start == 59_097_600_000
    with pytest.raises(ValueError, match="exactly representable"):
        gps_nanoseconds(2000, "345.00000000000001")


def test_utc_represents_the_actual_2016_leap_second():
    midnight = (date(2017, 1, 1) - GPS_EPOCH).days * NS_DAY
    ticks = np.asarray(
        [midnight + sec * NS_SECOND + 123_456_789 for sec in (16, 17, 18)], dtype=np.int64
    )
    assert utc_iso(ticks).tolist() == [
        "2016-12-31T23:59:59.123456789",
        "2016-12-31T23:59:60.123456789",
        "2017-01-01T00:00:00.123456789",
    ]


def test_missing_time_is_retained_and_year_rollover_is_exact():
    converted = convert_times(
        np.asarray([2016, 2016, -1]), ["367.000000", "-1.000000", "1.000000"],
        year_fill=-1, day_fill=-1,
    )
    assert converted["time_gps_ns"].tolist() == [
        gps_nanoseconds(2017, "1.000000"), INVALID_GPS_NS, INVALID_GPS_NS
    ]
    assert converted["time_valid"].tolist() == [True, False, False]
    assert converted["time_utc_iso"].tolist() == ["2016-12-31T23:59:43.000000000", "", ""]
    assert converted["decimal_day_text"].tolist() == ["367.000000", "-1.000000", "1.000000"]
