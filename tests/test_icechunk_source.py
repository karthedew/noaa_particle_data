import pickle
import subprocess
import sys
import textwrap
from dataclasses import replace

import icechunk
import numpy as np
import pytest
import zarr

from noaa_particle_data.archive import ingest_release
from noaa_particle_data.integrations import IcechunkSource, RepositoryDescriptor
from noaa_particle_data.reader import open_release


@pytest.fixture
def native_repository(tmp_path):
    descriptor = RepositoryDescriptor.local(tmp_path / "repo")
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "repo")))
    session = repo.writable_session("main")
    root = zarr.group(session.store)
    obs = root.create_group("observations")
    obs.create_array("ticks", data=np.arange(11, dtype="int64") + 2**60,
                     dimension_names=("obs",), chunks=(4,))
    obs.create_array("utc", data=np.array(["2016-12-31T23:59:60.123456789"] * 11,
                                        dtype=np.dtypes.StringDType()),
                     dimension_names=("obs",), chunks=(4,))
    obs.create_array("flux", data=np.arange(33, dtype="float64").reshape(11, 3),
                     dimension_names=("obs", "channel"), chunks=(4, 2),
                     attributes={"UNITS": "MeV", "FILL_VALUE": -1.0})
    obs.create_array("energy", data=np.array([0.1, 0.2, -1.0]),
                     dimension_names=("channel",), chunks=(2,))
    obs.create_array("scalar", data=np.array(63, dtype="int32"), dimension_names=())
    grid = root.create_group("grid")
    grid.create_array("cube", data=np.arange(60, dtype="int16").reshape(3, 5, 4),
                      dimension_names=("latitude", "time", "longitude"), chunks=(2, 2, 2))
    grid.create_array("longitude", data=np.arange(4, dtype="uint16"),
                      dimension_names=("longitude",), chunks=(2,))
    snapshot = session.commit("native fixture")
    repo.create_tag("release-one", snapshot)
    return descriptor, repo, snapshot


def _read(plan):
    batches = [batch for part in plan.partitions() for batch in plan.numpy_batches(part)]
    return {var.name: np.concatenate([batch[var.name] for batch in batches], axis=0)
            for var in plan.variables}


def test_native_reads_work_without_spark_or_arrow(native_repository):
    # A fresh interpreter avoids optional imports already cached by the test suite.
    # Block their resolution to exercise a native-only installation without changing
    # the coordinator's shared environment or installing another one.
    program = textwrap.dedent("""
        import importlib.abc
        import sys

        class NativeOnly(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                if fullname.partition('.')[0] in {'pyspark', 'pyarrow'}:
                    raise ModuleNotFoundError(f'No module named {fullname!r}', name=fullname)

        sys.meta_path.insert(0, NativeOnly())
        from noaa_particle_data.integrations import IcechunkSource, RepositoryDescriptor

        source = IcechunkSource.pin(RepositoryDescriptor(sys.argv[1]), group='observations')
        plan = source.plan(variables=['ticks', 'utc', 'flux'], batch_rows=2)
        batches = [batch for part in plan.partitions() for batch in plan.numpy_batches(part)]
        assert [tick for batch in batches for tick in batch['ticks'].tolist()] == [
            2**60 + i for i in range(11)
        ]
        assert batches[0]['utc'][0] == '2016-12-31T23:59:60.123456789'
        assert batches[0]['flux'].shape == (2, 3)
        assert 'pyspark' not in sys.modules and 'pyarrow' not in sys.modules
    """)
    result = subprocess.run([sys.executable, "-c", program, native_repository[0].location],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr


def test_metadata_chunks_bounded_slices_and_scalar_vector_mapping(native_repository):
    descriptor, _, snapshot = native_repository
    source = IcechunkSource.pin(descriptor, group="observations")
    plan = source.plan(variables=["ticks", "utc", "flux", "energy", "scalar"],
                       slices={"obs": slice(1, 10), "channel": slice(1, 3)}, batch_rows=2)
    assert source.snapshot_id == snapshot
    row_ranges = [(p.selections[1].start, p.selections[1].stop) for p in plan.partitions()]
    assert row_ranges == [(1, 4), (4, 8), (8, 10)]
    assert all(len(batch["ticks"]) <= 2 for part in plan.partitions()
               for batch in plan.numpy_batches(part))
    values = _read(plan)
    assert values["ticks"].dtype == np.int64
    assert values["ticks"].tolist() == (np.arange(1, 10, dtype="int64") + 2**60).tolist()
    assert values["utc"].tolist() == ["2016-12-31T23:59:60.123456789"] * 9
    np.testing.assert_array_equal(values["flux"], np.arange(33).reshape(11, 3)[1:10, 1:3])
    assert values["energy"].tolist() == [[0.2, -1.0]] * 9
    assert values["scalar"].tolist() == [63] * 9
    metadata = plan.column_metadata(plan.variables[2])
    assert metadata["dims"] == ["obs", "channel"]
    assert metadata["value_dims"] == ["channel"]
    assert metadata["selected_shape"] == [9, 2]
    assert metadata["chunks"] == [4, 2]
    assert metadata["zarr_attrs"]["FILL_VALUE"] == -1.0


def test_non_obs_axis_is_moved_not_cartesian_expanded(native_repository):
    source = IcechunkSource.pin(native_repository[0], group="grid")
    with pytest.raises(ValueError, match="set row_dim"):
        source.plan()
    plan = source.plan(row_dim="time", slices={"time": slice(1, 5), "latitude": slice(1, 3)},
                       batch_rows=2)
    values = _read(plan)
    expected = np.moveaxis(np.arange(60).reshape(3, 5, 4)[1:3, 1:5, :], 1, 0)
    np.testing.assert_array_equal(values["cube"], expected)
    assert values["cube"].shape == (4, 2, 4)
    assert values["longitude"].tolist() == [[0, 1, 2, 3]] * 4
    assert plan.column_metadata(plan.variables[0])["value_dims"] == ["latitude", "longitude"]


def test_branch_advance_schema_evolution_and_pickle_retries(native_repository):
    descriptor, repo, snapshot = native_repository
    original = IcechunkSource.pin(descriptor, group="observations", branch="main")
    plan = pickle.loads(pickle.dumps(original.plan(variables=["ticks", "flux"])))
    partitions = pickle.loads(pickle.dumps(plan.partitions()))
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, path="observations", mode="a")
    ticks = group["ticks"]
    assert isinstance(ticks, zarr.Array)
    ticks[:] = -7
    del group["flux"]
    group.create_array("replacement", data=np.ones((11, 2)),
                       dimension_names=("obs", "new_channel"), chunks=(3, 2))
    newer = session.commit("schema changes and new values")
    assert newer != snapshot
    fresh = IcechunkSource.pin(descriptor, group="observations")
    assert fresh.snapshot_id == newer
    with pytest.raises(ValueError, match="Variables absent"):
        fresh.plan(variables=["flux"])
    assert IcechunkSource.pin(descriptor, group="observations", tag="release-one") == original
    assert plan.source.snapshot_id == snapshot
    first = list(plan.numpy_batches(partitions[0]))
    retried = list(pickle.loads(pickle.dumps(plan)).numpy_batches(partitions[0]))
    np.testing.assert_array_equal(first[0]["ticks"], retried[0]["ticks"])
    assert first[0]["ticks"][0] == 2**60
    np.testing.assert_array_equal(_read(plan)["flux"], np.arange(33).reshape(11, 3))
    xarray_view = original.open_xarray()
    np.testing.assert_array_equal(xarray_view.ticks.values, np.arange(11, dtype="int64") + 2**60)
    assert xarray_view.ticks.dtype == np.int64
    with pytest.raises(ValueError, match="pinned plan"):
        list(plan.numpy_batches(replace(partitions[0], snapshot_id=newer)))


def test_chunk_grid_union_hard_partition_cap_and_empty_selection(native_repository):
    descriptor, repo, _ = native_repository
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, path="observations", mode="a")
    group.create_array("different_grid", data=np.arange(11),
                       dimension_names=("obs",), chunks=(3,))
    session.commit("different chunk grid")
    source = IcechunkSource.pin(descriptor, group="observations")
    plan = source.plan(variables=["ticks", "different_grid"], partition_rows=2)
    bounds = [(part.selections[0].start, part.selections[0].stop) for part in plan.partitions()]
    assert bounds == [(0, 2), (2, 3), (3, 4), (4, 6), (6, 8), (8, 9), (9, 11)]
    assert _read(plan)["different_grid"].tolist() == list(range(11))
    assert source.plan(slices={"obs": slice(5, 5)}).partitions() == []
    # Broadcast-only projections still use the group's row dimension length.
    assert _read(source.plan(variables=["scalar"]))["scalar"].tolist() == [63] * 11
    empty_vector = source.plan(variables=["flux"], slices={"channel": slice(1, 1)})
    assert _read(empty_vector)["flux"].shape == (11, 0)


@pytest.mark.parametrize("kwargs", [
    {"variables": ["missing"]}, {"variables": []}, {"variables": ["ticks", "ticks"]},
    {"slices": {"obs": slice(-1, 3)}}, {"slices": {"obs": slice(0, 12)}},
    {"slices": {"obs": slice(0, 4, 2)}}, {"slices": {"missing": slice(0, 1)}},
    {"slices": {"obs": slice(True, 3)}}, {"batch_rows": 0}, {"max_batch_bytes": 0},
])
def test_plan_validation(native_repository, kwargs):
    source = IcechunkSource.pin(native_repository[0], group="observations")
    with pytest.raises(ValueError):
        source.plan(**kwargs)


def test_explicit_group_and_single_ref_required(native_repository):
    descriptor = native_repository[0]
    with pytest.raises(ValueError, match="Select exactly|Choose exactly"):
        IcechunkSource.pin(descriptor, group="observations", branch="main", tag="release-one")
    with pytest.raises(ValueError, match="no arrays"):
        IcechunkSource.pin(descriptor, group="/")
    with pytest.raises(ValueError, match="explicit Zarr group"):
        IcechunkSource.pin(descriptor, group="")
    with pytest.raises(ValueError, match="nonempty"):
        IcechunkSource.pin(descriptor, group="observations", branch="")


def test_projection_and_slices_bound_the_actual_native_reads(native_repository, monkeypatch):
    requests = []
    getitem = zarr.Array.__getitem__

    def track(array, selection):
        requests.append((array.path, selection))
        return getitem(array, selection)

    monkeypatch.setattr(zarr.Array, "__getitem__", track)
    source = IcechunkSource.pin(native_repository[0], group="observations")
    assert requests == []  # Schema inference reads metadata, not observations.
    plan = source.plan(variables=["flux"], slices={"obs": slice(3, 6), "channel": slice(1, 2)},
                       batch_rows=1)
    _read(plan)
    assert requests == [
        ("observations/flux", (slice(3, 4), slice(1, 2))),
        ("observations/flux", (slice(4, 5), slice(1, 2))),
        ("observations/flux", (slice(5, 6), slice(1, 2))),
    ]


def test_unsupported_lossy_row_dtype_is_explicit(native_repository):
    descriptor, repo, _ = native_repository
    session = repo.writable_session("main")
    root = zarr.group(session.store)
    group = root.create_group("uint64_data")
    group.create_array("unsigned", data=np.array([2**64 - 1], dtype="uint64"),
                       dimension_names=("obs",))
    session.commit("unsigned maximum")
    source = IcechunkSource.pin(descriptor, group="uint64_data")
    with pytest.raises(ValueError, match="Unsupported row-view dtype 'uint64'"):
        source.plan()
    assert source.open_xarray().unsigned.values[0] == 2**64 - 1


def test_actual_noaa_source_value_equivalence_and_missing_variables(source_factory, tmp_path):
    raw, _ = source_factory("v1.09")
    source_factory("v1.10", width=3, extra="new_field")
    stores = tmp_path / "stores"
    for release in ("v1.09", "v1.10"):
        ingest_release(raw, stores, "ns63", release, chunk_records=1)
        datasets = open_release(stores, "ns63", release)
        path, expected = next(iter(datasets.items()))
        source = IcechunkSource.pin(RepositoryDescriptor.local(stores / "ns63"), group=path,
                                   tag=f"source-{release}")
        plan = source.plan(variables=["time_gps_ns", "time_utc_iso", "electron_diff_flux",
                                      "electron_diff_flux_energy", "source_row"], batch_rows=1)
        values = _read(plan)
        for name, value in values.items():
            np.testing.assert_array_equal(value, expected[name].values)
        assert values["time_gps_ns"].dtype == np.int64
        assert values["time_utc_iso"].tolist() == ["2016-12-31T23:59:60.020800000"] * 2
        assert values["electron_diff_flux"][0, 0] == 1e-200
        if release == "v1.10":
            with pytest.raises(ValueError, match="old_field"):
                source.plan(variables=["old_field"])


def test_arrow_types_arrays_and_bounded_batches(native_repository):
    pa = pytest.importorskip("pyarrow")
    source = IcechunkSource.pin(native_repository[0], group="observations")
    plan = source.plan(variables=["ticks", "utc", "flux", "scalar"], batch_rows=3,
                       max_batch_bytes=200)
    batches = [batch for part in plan.partitions() for batch in plan.arrow_batches(part)]
    assert all(isinstance(batch, pa.RecordBatch) and batch.num_rows <= 3
               and batch.nbytes <= 200 for batch in batches)
    table = pa.Table.from_batches(batches)
    assert table.num_rows == 11
    assert table.schema.field("ticks").type == pa.int64()
    assert table.schema.field("utc").type == pa.string()
    assert table.schema.field("flux").type == pa.list_(pa.float64())
    assert table["ticks"].to_pylist() == (np.arange(11, dtype="int64") + 2**60).tolist()
    assert table["flux"].to_pylist() == np.arange(33).reshape(11, 3).tolist()
    assert table["utc"][0].as_py() == "2016-12-31T23:59:60.123456789"
    assert table.schema.field("flux").metadata[b"dims"] == b'["obs", "channel"]'
    too_small = source.plan(variables=["utc"], max_batch_bytes=1)
    with pytest.raises(ValueError, match="single row"):
        list(too_small.arrow_batches(too_small.partitions()[0]))


def test_arrow_large_strings_are_split_to_byte_cap(native_repository):
    pytest.importorskip("pyarrow")
    descriptor, repo, _ = native_repository
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, path="observations", mode="a")
    utc = group["utc"]
    assert isinstance(utc, zarr.Array)
    utc[:] = ["x" * 1000] * 11
    session.commit("large strings")
    plan = IcechunkSource.pin(descriptor, group="observations").plan(
        variables=["utc"], batch_rows=4, max_batch_bytes=1500)
    batches = [b for p in plan.partitions() for b in plan.arrow_batches(p)]
    assert sum(batch.num_rows for batch in batches) == 11
    assert all(batch.num_rows == 1 and batch.nbytes <= 1500 for batch in batches)


def test_arrow_nd_mapping_and_exact_unsigned_widening(native_repository):
    pa = pytest.importorskip("pyarrow")
    source = IcechunkSource.pin(native_repository[0], group="grid")
    plan = source.plan(row_dim="time", slices={"time": slice(1, 4), "latitude": slice(0, 2)})
    table = pa.Table.from_batches([b for p in plan.partitions() for b in plan.arrow_batches(p)])
    assert table.num_rows == 3
    assert table["cube"].to_pylist() == np.moveaxis(
        np.arange(60).reshape(3, 5, 4)[:2, 1:4, :], 1, 0,
    ).tolist()
    assert table.schema.field("cube").type == pa.list_(pa.list_(pa.int16()))
    assert table.schema.field("longitude").type == pa.list_(pa.int32())
    assert table["longitude"].to_pylist() == [[0, 1, 2, 3]] * 3
