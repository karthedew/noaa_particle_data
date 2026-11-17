import numpy as np

from noaa_particle_data.source import discover, read_source


def test_legacy_gzip_preamble_and_absent_fill_metadata(source_factory):
    raw, _ = source_factory("v1.03", legacy=True)
    parsed = read_source(discover(raw, "v1.03", "ns63")[0])
    assert parsed.rows == 2
    assert parsed.header.startswith("# Legacy preamble\n#{")
    assert "FILL_VALUE" not in parsed.fields["electron_diff_flux"]
    assert parsed.arrays["electron_diff_flux"].dtype == np.float64
    assert parsed.arrays["electron_diff_flux"].tolist() == [[1e-200, 0], [1e-200, 0]]
    assert parsed.arrays["electron_diff_flux_energy"].tolist() == [[0.12, -1], [0.12, -1]]
    assert parsed.arrays["year"].dtype == np.int64
    assert parsed.arrays["time_utc_iso"].tolist() == ["2016-12-31T23:59:60.020800000"] * 2
    assert parsed.arrays["source_row"].tolist() == [0, 1]
