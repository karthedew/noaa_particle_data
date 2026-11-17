import numpy as np
import pytest

from noaa_particle_data.archive import ingest_release
from noaa_particle_data.reader import open_release, open_time_window


def test_time_window_matches_time_after_insertions_in_another_release(source_factory, tmp_path):
    raw, _ = source_factory("v1.09")
    _, path = source_factory("v1.10", width=3)
    lines = path.read_text().splitlines()
    earlier = lines[-1].split()
    earlier[0] = "1.000196"
    # An out-of-order insertion also rules out assuming sorted timestamps.
    lines.insert(-1, " ".join(earlier))
    path.write_text("\n".join(lines) + "\n")
    stores = tmp_path / "stores"
    ingest_release(raw, stores, "ns63", "v1.09", chunk_records=2)
    ingest_release(raw, stores, "ns63", "v1.10", chunk_records=2)
    old = next(iter(open_release(stores, "ns63", "v1.09").values()))
    instant = int(old.time_gps_ns.values[0])

    selected = open_time_window(stores, "ns63", "v1.10", instant, instant, max_observations=2)
    new = next(iter(selected.values())).load()
    assert new.sizes["obs"] == 2
    assert new.source_row.values.tolist() == [0, 2]
    assert new.time_gps_ns.dtype == np.int64
    assert new.time_gps_ns.values.tolist() == [instant, instant]
    assert new.time_utc_iso.values.tolist() == ["2016-12-31T23:59:60.020800000"] * 2
    assert new.electron_diff_flux.shape == (2, 3)
    assert new.electron_diff_flux.values.tolist() == [[1e-200, 0, -1]] * 2
    assert open_time_window(stores, "ns63", "v1.10", instant + 1, instant + 10) == {}
    with pytest.raises(ValueError, match="exceeds 1 observations"):
        open_time_window(stores, "ns63", "v1.10", instant, instant, max_observations=1)


def test_time_window_discovers_schemas_and_file_years_and_limits_total(source_factory, tmp_path):
    raw, _ = source_factory(width=2)
    source_factory(width=3, stamp="170108")
    # File-year differs from the observations' actual year: pruning must use GPS bounds.
    source_factory(width=2, stamp="180101")
    stores = tmp_path / "stores"
    ingest_release(raw, stores, "ns63", "v1.09", chunk_records=2)
    original = open_release(stores, "ns63", "v1.09")
    instant = int(next(iter(original.values())).time_gps_ns.values[0])
    selected = open_time_window(stores, "ns63", "v1.09", instant, instant, max_observations=6)
    assert set(selected) == set(original)
    assert len(selected) == 3
    assert sum(ds.sizes["obs"] for ds in selected.values()) == 6
    with pytest.raises(ValueError, match="exceeds 5 observations"):
        open_time_window(stores, "ns63", "v1.09", instant, instant, max_observations=5)


def test_time_window_excludes_invalid_timestamps(source_factory, tmp_path):
    raw, path = source_factory()
    lines = path.read_text().splitlines()
    invalid = lines[-1].split()
    invalid[0] = "-1"
    lines.append(" ".join(invalid))
    path.write_text("\n".join(lines) + "\n")
    stores = tmp_path / "stores"
    ingest_release(raw, stores, "ns63", "v1.09", chunk_records=2)
    selected = open_time_window(
        stores, "ns63", "v1.09", np.iinfo(np.int64).min, np.iinfo(np.int64).max,
        max_observations=2,
    )
    ds = next(iter(selected.values()))
    assert ds.sizes["obs"] == 2
    assert ds.time_valid.values.all()


@pytest.mark.parametrize("start, stop, limit", [(2, 1, 10), (0, 1, 0)])
def test_time_window_rejects_invalid_parameters_before_opening_store(tmp_path, start, stop, limit):
    with pytest.raises(ValueError):
        open_time_window(tmp_path, "ns63", "v1.09", start, stop, max_observations=limit)
