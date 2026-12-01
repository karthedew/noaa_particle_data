"""Adapter/serialization tests plus real local[2] Spark scans when extras are installed."""

import json
import pickle
import shutil
import sys

import icechunk
import numpy as np
import pytest
import zarr

pytest.importorskip("pyspark", minversion="4.0")
pytest.importorskip("pyarrow")

from pyspark import cloudpickle  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.datasource import DataSource  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    ArrayType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from noaa_particle_data.integrations.spark_icechunk import (  # noqa: E402
    PolarisIcechunkDataSource,
)


@pytest.fixture
def spark_repository(tmp_path):
    path = tmp_path / "spark-repo"
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.group(session.store)
    group = root.create_group("observations")
    group.create_array("ticks", data=np.arange(9, dtype="int64") + 2**60,
                       dimension_names=("time",), chunks=(3,))
    group.create_array("utc", data=np.array(["2016-12-31T23:59:60.123456789"] * 9,
                                          dtype=np.dtypes.StringDType()),
                       dimension_names=("time",), chunks=(3,))
    group.create_array("flux", data=np.arange(27, dtype="float64").reshape(9, 3),
                       dimension_names=("time", "channel"), chunks=(3, 2))
    grid = root.create_group("grid")
    grid.create_array("cube", data=np.arange(24, dtype="int64").reshape(2, 3, 4),
                      dimension_names=("lat", "time", "lon"), chunks=(1, 2, 2))
    snapshot = session.commit("Spark fixture")
    return {"location": path.as_uri(), "group": "observations", "batch_rows": "2"}, repo, snapshot


def _advance(repo):
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, path="observations", mode="a")
    ticks = group["ticks"]
    assert isinstance(ticks, zarr.Array)
    ticks[:] = -99
    del group["flux"]
    return session.commit("advance main and remove a variable")


def test_name_constructor_schema_pin_and_spark_cloudpickle(spark_repository, monkeypatch):
    options, repo, snapshot = spark_repository
    monkeypatch.setenv("POLARIS_CLIENT_SECRET", "runtime-secret-do-not-serialize")
    source = PolarisIcechunkDataSource(options)
    assert source.name() == "polaris_icechunk"
    assert PolarisIcechunkDataSource.__init__ is DataSource.__init__
    schema = source.schema()
    assert schema["ticks"].dataType == LongType()
    assert schema["utc"].dataType == StringType()
    assert schema["flux"].dataType == ArrayType(DoubleType(), containsNull=True)
    assert schema["flux"].metadata["dims"] == ["time", "channel"]
    assert schema["ticks"].metadata["icechunk.snapshot_id"] == snapshot
    serialized = cloudpickle.dumps(source)
    assert b"runtime-secret-do-not-serialize" not in serialized
    _advance(repo)
    restored = cloudpickle.loads(serialized)
    reader = restored.reader(schema)
    partitions = cloudpickle.loads(cloudpickle.dumps(reader.partitions()))
    assert all(p.selection.snapshot_id == snapshot for p in partitions)
    assert len(partitions) == 3
    batches = [b for p in partitions for b in reader.read(p)]
    assert all(b.num_rows <= 2 for b in batches)
    assert [tick for batch in batches for tick in batch.column("ticks").to_pylist()] == [
        2**60 + i for i in range(9)
    ]
    retry = pickle.loads(pickle.dumps(reader))
    assert all(a.equals(b) for a, b in zip(retry.read(partitions[0]), reader.read(partitions[0]),
                                          strict=True))


def test_user_schema_bypasses_schema_but_reader_pins_and_validates(spark_repository):
    options, repo, snapshot = spark_repository
    explicit = StructType([StructField("ticks", LongType())])
    source = cloudpickle.loads(cloudpickle.dumps(PolarisIcechunkDataSource(options)))
    reader = source.reader(explicit)  # No call to schema().
    _advance(repo)
    assert reader.plan.source.snapshot_id == snapshot
    assert source.reader(explicit).plan.source.snapshot_id == snapshot
    assert next(reader.read(reader.partitions()[0])).column("ticks")[0].as_py() == 2**60
    with pytest.raises(ValueError, match="Provided schema"):
        source.reader(StructType([StructField("ticks", DoubleType())]))
    with pytest.raises(ValueError, match="Variables absent"):
        PolarisIcechunkDataSource(options).reader(StructType([StructField("flux", DoubleType())]))


def test_options_projection_slices_and_empty_partition(spark_repository):
    options = {**spark_repository[0], "variables": '["ticks","flux"]',
               "slices": '{"time":[1,8],"channel":[1,3]}', "partition_rows": "2"}
    source = PolarisIcechunkDataSource({key.upper(): value for key, value in options.items()})
    schema = source.schema()
    reader = source.reader(schema)
    rows = [row for p in reader.partitions() for batch in reader.read(p)
            for row in batch.to_pylist()]
    assert [row["ticks"] for row in rows] == [2**60 + i for i in range(1, 8)]
    assert [row["flux"] for row in rows] == np.arange(27).reshape(9, 3)[1:8, 1:3].tolist()
    empty = PolarisIcechunkDataSource({**options, "slices": '{"time":[0,0]}'})
    empty_reader = empty.reader(empty.schema())
    assert empty_reader.partitions() == []
    assert list(empty_reader.read(None)) == []


@pytest.mark.parametrize("extra", [
    {"token": "do-not-serialize"}, {"client_secret": "do-not-serialize"},
    {"location": "https://user:do-not-serialize@example.org/data"},
    {"token_url": "https://user:do-not-serialize@example.org/token"},
])
def test_secret_options_fail_before_serializing_even_with_user_schema(spark_repository, extra):
    source = PolarisIcechunkDataSource({**spark_repository[0], **extra})
    with pytest.raises(ValueError) as error:
        cloudpickle.dumps(source)
    assert "do-not-serialize" not in str(error.value)


@pytest.fixture(scope="module")
def spark():
    if not shutil.which("java"):
        pytest.skip("Real Spark tests require Java 17 or 21")
    # Match planner/executor Python with the test environment. The package must be
    # installed or available on PYTHONPATH in each process, as in a deployment.
    with pytest.MonkeyPatch.context() as environment:
        environment.setenv("PYSPARK_PYTHON", sys.executable)
        session = (SparkSession.builder.master("local[2]").appName("polaris-icechunk-tests")
                   .config("spark.ui.enabled", "false")
                   .config("spark.driver.host", "127.0.0.1")
                   .config("spark.driver.bindAddress", "127.0.0.1")
                   .config("spark.pyspark.python", sys.executable)
                   .config("spark.sql.shuffle.partitions", "2")
                   .getOrCreate())
        try:
            session.sparkContext.setLogLevel("ERROR")
            session.dataSource.register(PolarisIcechunkDataSource)
            yield session
        finally:
            session.stop()


def test_real_spark_source_equivalence_and_branch_advance(spark, spark_repository):
    options, repo, snapshot = spark_repository
    frame = (spark.read.format("polaris_icechunk")
             .options(**options, variables="ticks,utc,flux",
                      slices=json.dumps({"time": [1, 8], "channel": [1, 3]})).load())
    assert frame.schema["ticks"].metadata["icechunk.snapshot_id"] == snapshot
    _advance(repo)  # Includes schema drift before the first executor opens storage.
    rows = frame.orderBy("ticks").collect()
    assert [row.ticks for row in rows] == [2**60 + i for i in range(1, 8)]
    assert [row.flux for row in rows] == np.arange(27).reshape(9, 3)[1:8, 1:3].tolist()
    assert all(row.utc == "2016-12-31T23:59:60.123456789" for row in rows)
    assert frame.count() == 7
    assert frame.orderBy("ticks").collect() == rows  # Recomputed reads use the same pin.


def test_real_spark_user_schema_and_empty_input(spark, spark_repository):
    options, _, snapshot = spark_repository
    schema = StructType([StructField("ticks", LongType())])
    frame = (spark.read.format("polaris_icechunk").schema(schema)
             .options(**options, snapshot_id=snapshot, slices='{"time":[0,2]}').load())
    assert [row.ticks for row in frame.orderBy("ticks").collect()] == [2**60, 2**60 + 1]
    empty = (spark.read.format("polaris_icechunk").options(**options, slices='{"time":[2,2]}')
             .load())
    assert empty.collect() == []
    assert empty.count() == 0


def test_real_spark_non_observation_shape_mapping(spark, spark_repository):
    options, _, _ = spark_repository
    frame = (spark.read.format("polaris_icechunk")
             .options(**{**options, "group": "grid", "row_dim": "time"}).load())
    assert frame.schema["cube"].metadata["value_dims"] == ["lat", "lon"]
    rows = frame.collect()
    assert len(rows) == 3
    expected = np.moveaxis(np.arange(24).reshape(2, 3, 4), 1, 0).tolist()
    assert sorted((row.cube for row in rows), key=lambda x: x[0][0]) == expected
