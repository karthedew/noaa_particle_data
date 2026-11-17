import json

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr
from zarr.errors import GroupNotFoundError

from noaa_particle_data import archive
from noaa_particle_data.archive import get_array, ingest_release, validate_snapshot
from noaa_particle_data.reader import open_release

PARTITION = "data/file_year_2017/schema_000"


def repository(stores):
    return icechunk.Repository.open(icechunk.local_filesystem_storage(str(stores / "ns63")))


def test_tags_preserve_different_schemas_and_reuse_unchanged_chunks(source_factory, tmp_path):
    raw, _ = source_factory("v1.09")
    source_factory("v1.10", width=3, extra="new_field")
    stores = tmp_path / "stores"
    first = ingest_release(raw, stores, "ns63", "v1.09", chunk_records=2)
    second = ingest_release(raw, stores, "ns63", "v1.10", chunk_records=2)
    assert first["snapshot_id"] != second["snapshot_id"]
    assert second["reused_chunks"] > 0
    old = open_release(stores, "ns63", "v1.09")[PARTITION]
    new = open_release(stores, "ns63", "v1.10")[PARTITION]
    assert old.electron_diff_flux.shape == (2, 2)
    assert new.electron_diff_flux.shape == (2, 3)
    assert "old_field" in old and "old_field" not in new
    assert "new_field" in new and "new_field" not in old
    assert old.time_gps_ns.dtype == np.int64
    assert old.electron_diff_flux_energy.values.tolist() == [[0.12, -1], [0.12, -1]]
    assert new.electron_diff_flux.values.tolist() == [[1e-200, 0, -1]] * 2
    assert old.electron_diff_flux.attrs["FILL_VALUE"] == -1
    assert old.time_utc_iso.values.tolist() == ["2016-12-31T23:59:60.020800000"] * 2
    repo = repository(stores)
    decoded = xr.open_zarr(
        repo.readonly_session(tag="source-v1.10").store, group=PARTITION,
        consolidated=False, chunks=None, decode_times=False, decode_timedelta=False,
    )
    assert np.isnan(decoded.electron_diff_flux.values[:, 2]).all()
    assert decoded.time_gps_ns.dtype == np.int64
    # Resume is idempotent and the collection catalog pins both immutable snapshots.
    again = ingest_release(raw, stores, "ns63", "v1.10")
    assert again["snapshot_id"] == second["snapshot_id"] and again["skipped"]
    catalog = json.loads((stores / "catalog/ns63.json").read_text())
    assert catalog["releases"]["source-v1.09"]["snapshot_id"] == first["snapshot_id"]


def test_multiple_schemas_within_a_release_are_separate_datasets(source_factory, tmp_path):
    raw, _ = source_factory("v1.09", width=2)
    source_factory("v1.09", width=3, stamp="170108")
    result = ingest_release(raw, tmp_path / "stores", "ns63", "v1.09", chunk_records=2)
    datasets = open_release(tmp_path / "stores", "ns63", "v1.09")
    assert result["groups"] == 2 and result["rows"] == 4
    assert {ds.electron_diff_flux.shape for ds in datasets.values()} == {(2, 2), (2, 3)}


def test_committed_corruption_is_detected_without_changing_old_tag(source_factory, tmp_path):
    raw, _ = source_factory()
    stores = tmp_path / "stores"
    good = ingest_release(raw, stores, "ns63", "v1.09", chunk_records=2)
    repo = repository(stores)
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    get_array(root, f"{PARTITION}/electron_diff_flux")[0, 0] = 123
    bad = session.commit("Deliberately corrupt a test value")
    with pytest.raises(ValueError, match="Value mismatch"):
        validate_snapshot(repo, bad, raw)
    assert repo.lookup_tag("source-v1.09") == good["snapshot_id"]
    assert validate_snapshot(repo, good["snapshot_id"], raw)["rows"] == 2


def test_failed_validation_does_not_publish_a_release(source_factory, tmp_path, monkeypatch):
    raw, _ = source_factory()
    stores = tmp_path / "stores"

    def fail(*args, **kwargs):
        raise ValueError("Injected validation failure")

    monkeypatch.setattr(archive, "validate_snapshot", fail)
    with pytest.raises(ValueError, match="Injected"):
        ingest_release(raw, stores, "ns63", "v1.09", chunk_records=2)
    repo = repository(stores)
    assert repo.list_tags() == set()
    assert repo.lookup_branch("main") != repo.lookup_branch("ingest-v1.09")
    with pytest.raises(GroupNotFoundError):
        zarr.open_group(repo.readonly_session("main").store, mode="r")


def test_changed_source_cannot_silently_replace_a_tag(source_factory, tmp_path):
    raw, path = source_factory()
    stores = tmp_path / "stores"
    first = ingest_release(raw, stores, "ns63", "v1.09", chunk_records=2)
    path.write_text(path.read_text().replace("1e-200", "2e-200"))
    with pytest.raises(ValueError, match="Source changed"):
        ingest_release(raw, stores, "ns63", "v1.09")
    assert repository(stores).lookup_tag("source-v1.09") == first["snapshot_id"]
