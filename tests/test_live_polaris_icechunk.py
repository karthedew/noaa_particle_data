"""Opt-in, read-only Polaris/S3/native/Spark checks against the mirrored NOAA archive."""

import json
import os
import sys
from collections import Counter
from datetime import UTC, datetime

import pytest

if os.environ.get("NOAA_LIVE_TESTS") != "1":
    pytest.skip("Set NOAA_LIVE_TESTS=1 to use the live reader deployment", allow_module_level=True)

import icechunk  # noqa: E402
import numpy as np  # noqa: E402
import zarr  # noqa: E402
from pyspark import cloudpickle  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as sf  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
)

from noaa_particle_data.integrations import (  # noqa: E402
    IcechunkSource,
    PolarisConfig,
    PolarisProvider,
)
from noaa_particle_data.integrations.polaris import (  # noqa: E402
    S3CredentialProvider,
    parse_namespace,
)
from noaa_particle_data.integrations.spark_icechunk import (  # noqa: E402
    PolarisIcechunkDataSource,
)

TAG = "source-v1.10r2"
SNAPSHOT = "VBXKMW3JXDGNMKM4J25G"
GROUP = "data/file_year_2014/schema_000"
VARIABLES = (
    "time", "time_utc_iso", "time_valid", "electron_diff_flux",
    "electron_diff_flux_energy", "source_file_id", "source_row",
)
SLICES = {"time": [0, 1000], "electron_energy_index": [0, 3]}
PARTITION_ROWS = 256
BATCH_ROWS = 128
MAX_BATCH_BYTES = 64 * 1024


@pytest.fixture(scope="module")
def provider():
    required = ("POLARIS_URL", "POLARIS_REALM", "POLARIS_CLIENT_ID", "POLARIS_CLIENT_SECRET",
                "POLARIS_CATALOG", "POLARIS_NAMESPACE", "POLARIS_SCOPE")
    if any(not os.environ.get(name) for name in required):
        pytest.fail("Run live tests through bash deployment/with-reader.sh", pytrace=False)
    config = PolarisConfig(
        catalog_base_url=os.environ["POLARIS_URL"].rstrip("/") + "/api/catalog",
        realm=os.environ["POLARIS_REALM"], catalog=os.environ["POLARIS_CATALOG"],
        namespace=parse_namespace(os.environ["POLARIS_NAMESPACE"]),
        scope=os.environ["POLARIS_SCOPE"],
    )
    # Exercise the wrapper's reader client credentials even if the invoking shell
    # has an unrelated bearer token. This does not change any backend grants.
    with pytest.MonkeyPatch.context() as environment:
        environment.delenv("POLARIS_TOKEN", raising=False)
        yield PolarisProvider(config)


def _assert_secret_free(provider, descriptor, *values):
    """Never put a secret or serialized payload into a pytest assertion diagnostic."""
    __tracebackhide__ = True
    credentials = provider.load_credentials(descriptor)
    expiry = credentials.expires_after
    if expiry is None or expiry <= datetime.now(UTC):
        pytest.fail("Live credential refresh did not return a future expiry", pytrace=False)
    secrets = [os.environ.get("POLARIS_CLIENT_SECRET"), os.environ.get("POLARIS_TOKEN"),
               credentials.access_key_id, credentials.secret_access_key, credentials.session_token]
    for value in (provider, descriptor, S3CredentialProvider(descriptor), *values):
        serialized = cloudpickle.dumps(value)
        representation = repr(value)
        if any(secret and (secret.encode() in serialized or secret in representation)
               for secret in secrets):
            pytest.fail("Credential material leaked into a serialized descriptor/plan or repr",
                        pytrace=False)


@pytest.fixture(scope="module")
def ns63_source(provider):
    # POLARIS_REPOSITORY in reader.env defaults to native-fixture: choose ns63 explicitly.
    source = IcechunkSource.pin(provider.resolve_repository("ns63"), group=GROUP, tag=TAG)
    assert source.snapshot_id == SNAPSHOT
    assert source.repository.location == "s3://catalog-data/noaa/gps/ns63/"
    return source


@pytest.fixture(scope="module")
def local_values():
    path = os.environ.get(
        "NOAA_LIVE_LOCAL_REPOSITORY", "/data1/noaa/gps_energetic_particle_data/icechunk/ns63",
    )
    # This reference deliberately uses direct native APIs, not the source's planner.
    repo = icechunk.Repository.open(icechunk.local_filesystem_storage(path))
    session = repo.readonly_session(tag=TAG)
    assert session.snapshot_id == SNAPSHOT
    group = zarr.open_group(session.store, path=GROUP, mode="r")
    values = {}
    for name in VARIABLES:
        array = group[name]
        assert isinstance(array, zarr.Array)
        vector = name in {"electron_diff_flux", "electron_diff_flux_energy"}
        dimensions = ("time", "electron_energy_index") if vector else ("time",)
        declared_dimensions = array.metadata.to_dict()["dimension_names"]
        assert isinstance(declared_dimensions, (list, tuple))
        assert tuple(declared_dimensions) == dimensions
        selection = (slice(0, 1000), slice(0, 3)) if vector else (slice(0, 1000),)
        values[name] = np.asarray(array[selection])
        assert values[name].shape == ((1000, 3) if vector else (1000,))
    identifiers = list(zip(values["source_file_id"], values["source_row"], strict=True))
    assert len(set(identifiers)) == 1000
    return values


def _assert_equal_values(actual, expected):
    actual_order = np.lexsort((actual["source_row"], actual["source_file_id"]))
    expected_order = np.lexsort((expected["source_row"], expected["source_file_id"]))
    assert actual.keys() == expected.keys()
    for name in VARIABLES:
        assert actual[name].shape == expected[name].shape
        np.testing.assert_array_equal(actual[name][actual_order], expected[name][expected_order],
                                      err_msg=f"Source values differ for {name}")


def test_live_provider_discovery_refresh_and_native_fixture(provider):
    assert {"ns63", "native-fixture"} <= set(provider.list_repositories(page_size=1))
    descriptor = provider.resolve_repository("native-fixture")
    assert descriptor.s3 is not None and descriptor.s3.force_path_style
    assert descriptor.s3.endpoint_url == "http://localhost:9000"
    assert descriptor.credentials_url is not None
    assert descriptor.credentials_url.startswith(provider.config.catalog_base_url + "/")
    assert descriptor.credentials_url.endswith("/credentials?access-mode=read")
    _assert_secret_free(provider, descriptor)

    session = descriptor.open_repository().readonly_session("main")
    root = zarr.open_group(session.store, mode="r")
    # Discover the actual fixture: it need not have time, named dimensions, or the
    # dataset/variable names used by the offline Spark fixture.
    arrays = [(path, node) for path, node in root.members(max_depth=None)
              if isinstance(node, zarr.Array)]
    assert arrays
    reopened = descriptor.open_repository().readonly_session(snapshot_id=session.snapshot_id)
    pinned_root = zarr.open_group(reopened.store, mode="r")
    for path, array in arrays:
        selected = tuple(slice(0, min(3, size)) for size in array.shape)
        expected = np.asarray(array[selected])
        other = pinned_root[path]
        assert isinstance(other, zarr.Array)
        assert other.shape == array.shape and other.dtype == array.dtype
        np.testing.assert_array_equal(other[selected], expected)


def test_live_native_ns63_matches_local(provider, ns63_source, local_values):
    plan = ns63_source.plan(
        variables=VARIABLES, slices={dim: slice(*bounds) for dim, bounds in SLICES.items()},
        partition_rows=PARTITION_ROWS, batch_rows=BATCH_ROWS, max_batch_bytes=MAX_BATCH_BYTES,
    )
    partitions = plan.partitions()
    assert len(partitions) == 4
    assert all(partition.snapshot_id == SNAPSHOT and partition.group == GROUP
               for partition in partitions)
    _assert_secret_free(provider, ns63_source.repository, ns63_source, plan, partitions)
    # Reconstruct the public plan as an independent process/engine would.
    plan = cloudpickle.loads(cloudpickle.dumps(plan))
    batches = [batch for part in partitions for batch in plan.numpy_batches(part)]
    assert all(0 < len(batch["time"]) <= BATCH_ROWS for batch in batches)
    actual = {name: np.concatenate([batch[name] for batch in batches]) for name in VARIABLES}
    for name in VARIABLES:
        assert actual[name].dtype == local_values[name].dtype
    _assert_equal_values(actual, local_values)


@pytest.fixture(scope="module")
def spark(provider):
    # The local JVM/planner/executors inherit reader.env. No auth secrets go into
    # source options, Spark configuration, serialized plans, or diagnostic output.
    with pytest.MonkeyPatch.context() as environment:
        environment.setenv("PYSPARK_PYTHON", sys.executable)
        session = (SparkSession.builder.master("local[2]").appName("live-polaris-icechunk")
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


def test_live_spark_ns63_matches_local(spark, provider, ns63_source, local_values):
    config = provider.config
    options = {
        "catalog_base_url": config.catalog_base_url, "realm": config.realm,
        "catalog": config.catalog, "namespace": json.dumps(config.namespace),
        "repository": "ns63", "scope": config.scope, "group": GROUP, "tag": TAG,
        "variables": json.dumps(VARIABLES), "slices": json.dumps(SLICES),
        "partition_rows": str(PARTITION_ROWS), "batch_rows": str(BATCH_ROWS),
        "max_batch_bytes": str(MAX_BATCH_BYTES),
    }
    source = PolarisIcechunkDataSource(options)
    schema = source.schema()
    source = cloudpickle.loads(cloudpickle.dumps(source))
    reader = source.reader(schema)
    partitions = reader.partitions()
    assert len(partitions) == 4
    assert all(part.selection.snapshot_id == SNAPSHOT for part in partitions)
    _assert_secret_free(provider, ns63_source.repository, source, reader, partitions)

    frame = spark.read.format("polaris_icechunk").options(**options).load()
    expected_types = {
        "time": LongType(), "time_utc_iso": StringType(), "time_valid": BooleanType(),
        "electron_diff_flux": ArrayType(DoubleType()),
        "electron_diff_flux_energy": ArrayType(DoubleType()),
        "source_file_id": LongType(), "source_row": LongType(),
    }
    assert frame.schema.fieldNames() == list(VARIABLES)
    for field in frame.schema:
        assert field.dataType == expected_types[field.name]
        assert field.metadata["icechunk.snapshot_id"] == SNAPSHOT
        assert field.metadata["icechunk.group"] == GROUP
    for name in ("electron_diff_flux", "electron_diff_flux_energy"):
        assert frame.schema[name].metadata["dims"] == ["time", "electron_energy_index"]
        assert frame.schema[name].metadata["value_dims"] == ["electron_energy_index"]
        assert frame.schema[name].metadata["selected_shape"] == [1000, 3]

    rows = (frame.withColumn("_source_partition", sf.spark_partition_id())
            .orderBy("source_file_id", "source_row").collect())
    assert len(rows) == 1000
    counts = Counter(row["_source_partition"] for row in rows)
    assert sorted(counts.values()) == [232, 256, 256, 256]
    actual = {name: np.asarray([row[name] for row in rows]) for name in VARIABLES}
    for name in VARIABLES:
        if name != "time_utc_iso":
            assert actual[name].dtype == local_values[name].dtype
    assert all(type(row.time_utc_iso) is str and type(row.time) is int
               and type(row.time_valid) is bool for row in rows)
    _assert_equal_values(actual, local_values)
