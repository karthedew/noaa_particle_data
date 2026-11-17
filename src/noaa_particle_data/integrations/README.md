# Polaris / Icechunk Python and Spark prototype

This integration resolves **repositories** through Polaris, opens native Icechunk,
and reads one Zarr group at an immutable snapshot. The reusable Python interface is
independent of Spark. Spark 4's **Python Data Source API** is the runnable execution
adapter; register it as `polaris_icechunk`.

## Dependencies and verification

Native discovery, planning, NumPy reads, and FILE fixtures use the existing project
dependencies and Python's standard-library HTTP client. Spark/Arrow are optional:

- `pyspark>=4.0.5,<4.1` with `pyspark.sql.datasource` (the adapter targets the 4.0 API).
- `pyarrow>=22` for Python 3.14 wheels; the implementation needs no newer Arrow API.
- `pandas>=2.2` for PySpark's Arrow conversion support.
- Java **17 or 21**, plus the same Python interpreter and package dependencies in
  the Spark planner and every executor.

The FILE-backed `local[2]` tests have been executed successfully on **Python 3.14.7,
PySpark 4.0.5, PyArrow 26.0.1, pandas 3.1.1, Icechunk 2.3.1, Zarr 3.4.2, and JDK
21.0.13**. This includes the schema/planning worker subprocesses, cloudpickle
round-trips, Arrow batches, empty inputs, and reads after branch/schema advancement.
Other Spark/Python combinations are not established by that run.

On this stack, Spark 4.0.5's default Python worker daemon can emit Python 3.14's
multithreaded `os.fork()` deprecation warning. The `local[2]` scans and the headless
notebook comparison completed with that default worker configuration.

Install the locked integration environment, then run the checks with Java 17/21:

```bash
uv sync --locked --group notebooks --group deployment --group spark
.venv/bin/pytest -q tests/test_polaris_provider.py tests/test_icechunk_source.py
.venv/bin/pytest -q tests/test_spark_icechunk.py
.venv/bin/ruff check src/noaa_particle_data/integrations tests/test_polaris_provider.py \
  tests/test_icechunk_source.py tests/test_spark_icechunk.py notebooks/spark_icechunk.py
.venv/bin/ty check src/noaa_particle_data/integrations
.venv/bin/marimo check notebooks/spark_icechunk.py
.venv/bin/marimo edit notebooks/spark_icechunk.py
```

Arrow-specific tests and the Spark module use `pytest.importorskip`. With the extras
installed, the Spark tests start a **real `local[2]` session**, register the source,
and execute scans. FILE fixtures and a local HTTP fixture server need no live Polaris
or S3 service. Native S3 storage construction/callback wiring is tested offline;
the opt-in live checks below exercise actual Polaris/S3 credential vending and reads.
Type checking the optional adapter/tests uses the environment with Spark/Arrow
installed. Native-only imports and NumPy reads stay independent of those extras;
a fresh-interpreter test exercises that path with both packages unavailable.

## Public Python interface

```python
from noaa_particle_data.integrations import (
    PolarisConfig, PolarisProvider, RepositoryDescriptor, IcechunkSource,
)

provider = PolarisProvider(PolarisConfig(
    catalog_base_url="http://localhost:8181/api/catalog",  # explicit catalog API base
    realm="POLARIS",
    catalog="noaa",
    namespace=("gps",),
    scope="PRINCIPAL_ROLE:noaa_reader",
))
names = provider.list_repositories()
descriptor = provider.resolve_repository("ns63")

# FILE-only operation without a catalog:
# descriptor = RepositoryDescriptor.local("/data1/noaa/gps_energetic_particle_data/icechunk/ns63")

source = IcechunkSource.pin(
    descriptor,
    group="data/file_year_2014/schema_000",  # discover the correct group for this release
    tag="source-v1.10r2",                   # or branch="main", or snapshot_id="..."
)
print(source.snapshot_id, source.arrays)
dataset = source.open_xarray()             # lazy n-D view at exactly the same snapshot
plan = source.plan(
    variables=["time_gps_ns", "time_utc_iso", "electron_diff_flux"],
    slices={"obs": slice(0, 100), "electron_energy_index": slice(0, 3)},
    batch_rows=64,
)
for partition in plan.partitions():
    for columns in plan.numpy_batches(partition):
        print(columns["time_gps_ns"].dtype, columns["electron_diff_flux"].shape)
    # With pyarrow installed: plan.arrow_batches(partition) yields RecordBatch objects.
```

`IcechunkSource`, `ReadPlan`, and `ReadPartition` are plain serializable descriptors.
They contain no repository, session, Zarr group, HTTP client, or vended credentials.
Workers reopen storage and a readonly Icechunk session by **snapshot ID**. Retrying a
partition returns the same values while the referenced snapshot/objects remain
retained. A deleted snapshot causes failure, never fallback to a newer branch head.

This is a small n-D-compatible interface that a future execution adapter can consume.
It defines no Aether, Ray, or IRGraph APIs. NOAA time/provenance pruning belongs in an
application layer that supplies index ranges for the **same pin**; it is not embedded
in this generic source. The existing NOAA reader remains the scientific time-window
entry point. This prototype accepts contiguous index slices, not time predicates.

## Authentication and the Polaris contract

Set **runtime environment variables** before starting Python/Spark workers:

- `POLARIS_CLIENT_ID` + `POLARIS_CLIENT_SECRET`: OAuth client credentials. The provider
  caches its bearer token only in process memory, refreshes before `expires_in`, and
  retries authentication once on HTTP 401. Default token endpoint is
  `{catalog_base_url}/v1/oauth/tokens`; `token_url` can explicitly select another
  OAuth server. Default scope is `PRINCIPAL_ROLE:ALL`.
- Or `POLARIS_TOKEN`: caller-managed bearer token; when present it takes precedence
  and is reread for each request. The caller is responsible for its validity. Use
  client credentials for automatic long-running token renewal.
- `token_env`, `client_id_env`, and `client_secret_env` configure **variable names**.
  Literal token/secret options are rejected. URLs must not embed credentials.

Secrets must be provisioned independently in planner/executor environments (for
example, environment-backed secret injection). Driver environment variables are not
automatically propagated to remote executors. Do not put secrets in `.options(...)`,
notebook cells, or `spark.executorEnv.*` configuration displayed in plans/UIs.

The mapping is verified against the renamed Polaris
`spec/polaris-catalog-apis/icechunk-repositories-api.yaml`,
`site/content/in-dev/unreleased/icechunk-repository.md`, and the live local deployment:

| Item | Contract |
| --- | --- |
| List / resolve | `/api/catalog/polaris/v1/{catalog}/namespaces/{namespace}/icechunk-repositories[/{name}]` |
| Refresh | `.../icechunk-repositories/{name}/credentials?access-mode=read` |
| Delegation header | `Polaris-Icechunk-Repository-Access-Delegation: vended-credentials` |
| Realm header | `Polaris-Realm` (configurable as `realm_header`) |
| Resolve body | `repository: {name, location, properties}` and `storage-access-configs: [{prefix, config}]` |
| List body | `identifiers: [{namespace: [...], name: ...}]`, `next-page-token`; requests use `pageToken` / `pageSize` |
| Nested namespace | Unit separator `%1F` between URL-encoded levels; a Python string denotes one level |

All delegated access is explicitly **read**. The rename retains shared Polaris
`TABLE_*` privileges/persistence: list needs `TABLE_LIST`, delegated reads need
`TABLE_READ_DATA`. Polaris stores the repository identity/root and properties;
Icechunk supplies branches, tags, snapshots, Zarr metadata, and chunks.

S3 fields map directly to Icechunk 2.3.1:

| Polaris configuration | Native argument/value |
| --- | --- |
| `prefix` equal to repository root | `bucket` and `prefix` without leading/trailing `/` |
| `client.region` | `region` |
| `s3.endpoint` | `endpoint_url`; `http://` also sets `allow_http=True` |
| `s3.path-style-access` | `force_path_style` |
| `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token` | `S3StaticCredentials` returned by `get_credentials` |
| `s3.session-token-expires-at-ms` | UTC `datetime` passed as `expires_after` |
| `client.refresh-credentials-endpoint` | Resolved against `{catalog_base_url}/`, retaining `access-mode=read` |

The module-level callable `S3CredentialProvider` obtains fresh runtime auth on each
native callback. Icechunk schedules subsequent calls using `expires_after`; already
expired credentials fail. `scatter_initial_credentials=False` prevents initial
credentials from being scattered with native storage state. The source itself never
serializes native storage state. Refresh responses must match the pinned repository
root and connection settings, so dropping/recreating an identity at a different root
fails rather than silently redirecting a read. Refresh URLs must remain under the
configured catalog base and request only read access.

FILE descriptors open directly with `local_filesystem_storage`, including when
Polaris returns an empty `storage-access-configs`. Every worker must see that same
absolute filesystem path and have OS access. FILE storage has no delegated storage
credential enforcement. S3 without vended configurations fails explicitly; there is
no ambient-AWS-credentials fallback. GCS, Azure, virtual external chunks with separate
credentials, and writes are outside this prototype.

## Spark usage

```python
import os
import sys

from pyspark.sql import SparkSession
from noaa_particle_data.integrations.spark_icechunk import PolarisIcechunkDataSource

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # before creating SparkContext
spark = SparkSession.builder.master("local[2]").getOrCreate()
spark.dataSource.register(PolarisIcechunkDataSource)

df = (spark.read.format("polaris_icechunk")
      .option("catalog_base_url", "http://localhost:8181/api/catalog")
      .option("realm", "POLARIS")
      .option("catalog", "noaa")
      .option("namespace", '["gps"]')
      .option("scope", "PRINCIPAL_ROLE:noaa_reader")
      .option("repository", "ns63")
      .option("group", "data/file_year_2014/schema_000")
      .option("tag", "source-v1.10r2")
      .option("variables", "time_gps_ns,time_utc_iso,electron_diff_flux")
      .option("slices", '{"obs":[0,100],"electron_energy_index":[0,3]}')
      .option("batch_rows", "64")
      .load())
df.printSchema()
df.show(5, truncate=False)
spark.stop()
```

Replace all Polaris connection options with
`.option("location", "file:///absolute/path/to/repository")` for direct FILE reads.
The package and extras must be importable in each worker; registration is per Spark
session. This is a Python data source, not a JVM SQL catalog plugin.

For local runs, set `PYSPARK_PYTHON` before constructing SparkContext to match the
active virtual environment. For remote executors, set it to their deployed Python
path and provide the same dependencies there.

### Options and row mapping

Option keys are case-insensitive; variable/dimension/group names are case-sensitive.
Unknown options fail, rather than silently dropping a projection or passing a secret.

| Option | Meaning / default |
| --- | --- |
| `location` | Direct `file://` repository URI; mutually exclusive with Polaris settings |
| `catalog_base_url`, `realm`, `catalog`, `namespace`, `repository` | Required for Polaris; namespace is one string level or a JSON list |
| `token_env`, `client_id_env`, `client_secret_env`, `token_url`, `scope`, `realm_header` | Public auth settings described above |
| `group` | **Required**, exactly one dataset group; `/` explicitly selects root |
| `branch`, `tag`, `snapshot_id` | Mutually exclusive; default branch `main` |
| `variables` | Comma-separated names or JSON list; defaults to all direct arrays in the group |
| `row_dim` | `obs`; set e.g. `time` for a generic n-D dataset |
| `slices` | JSON `{dimension: [start, stop]}`; half-open, nonnegative, in bounds, unit-stride. `null` uses the dimension's bound |
| `partition_rows` | Maximum rows per task, default 65,536; tasks also split at selected row-chunk boundaries |
| `batch_rows` | Maximum rows per RecordBatch, default 4,096 |
| `max_batch_bytes` | Maximum logical Arrow bytes per RecordBatch, default 67,108,864; an oversized individual row fails |

Schema inference resolves the ref **once before reading metadata**. Spark pickles
that same datasource after `schema()`, so later reader planning and tasks retain the
pin even if the branch advances or a variable disappears. A supplied Spark schema
bypasses `schema()`; `reader()` then pins and validates. Without a `variables` option,
the supplied schema's field names are the explicit projection. Logical field types
must match (nullability/metadata can differ). For explicit-schema jobs needing a pin
before query planning, pass `snapshot_id` yourself.

- Each row is one position on `row_dim`. For `(channel, time, lat)` with
  `row_dim=time`, the column value is a nested `(channel, lat)` array. The source
  row axis can occur anywhere; no Cartesian dataframe expansion occurs.
- Variables lacking `row_dim` broadcast as whole scalar/array values per row. The
  row dimension must exist in the group, even for a broadcast-only projection.
- Field metadata includes `dims`, `value_dims`, `shape`, `selected_shape`, `chunks`,
  `zarr_dtype`, `zarr_attrs`, `row_dimension`, `icechunk.snapshot_id`, `icechunk.group`.
- Integer GPS ticks map to Spark `long` / Arrow `int64`; leap-second UTC strings
  stay strings. Fill sentinels, duplicates, and raw floating values are retained.
- Booleans, signed integers, float32/64, strings, and fixed-width bytes are supported.
  uint8/16/32 and float16 widen exactly; uint64, complex, object, and datetime dtypes
  require the native n-D view rather than a potentially lossy implicit conversion.
- Heterogeneous schemas stay in separate explicit groups/snapshots. Missing projected
  variables fail rather than fabricating nulls or unioning unrelated groups.
- Native reads preserve index order within each partition; **Spark result order is
  unspecified**. Select source record identifiers if an explicit order is needed.

Aligned row chunks become independent tasks. Mismatched chunk grids use the union of
boundaries; selection edges and hard caps can split chunks, causing duplicate physical
chunk reads. Channel slices select only needed logical values but compressed storage
may decompress an entire touched chunk. Batching bounds output rows/logical Arrow
bytes, not decompression buffers, native caches, or Python conversion overhead.

Projection and ranges are **options-driven**. Spark 4.0's Python Data Source API has
no automatic SQL filter/projection pushdown contract. `df.filter(...)` and
`df.select(...)` must not be interpreted as native chunk pruning; use `variables` and
`slices` before `.load()`. Metadata planning reads no observation values.

## Notebook

`notebooks/spark_icechunk.py` creates its own tiny temporary FILE repository, shows
the pinned metadata/partition count, registers the real source, and compares Spark
rows with native values as multisets. Start the scan with its run button. The demo
includes int64 ticks, leap-second strings, vector columns, a fill sentinel, and a
small float64 value. Optional `ICECHUNK_*` environment settings are documented in the
notebook; no existing archive or live catalog is required for the default demo.

For a headless export that executes the Spark comparison, use the explicit
`--run-spark` notebook argument:

```bash
JAVA_HOME=/tmp/opencode/jdk-21.0.13+9 \
PATH="/tmp/opencode/jdk-21.0.13+9/bin:$PATH" \
  .venv/bin/marimo export html notebooks/spark_icechunk.py \
  -o /tmp/opencode/noaa-spark-icechunk-verified.html -- --run-spark
```

With no external archive environment settings, this verifies all eight fixture rows
against native values and displays the result in the exported HTML. Headless mode
stops Spark after the comparison; interactive mode retains the session for further
work. Missing Spark dependencies cause a requested headless scan to fail explicitly,
while the interactive native metadata preview remains available without them.

## Opt-in live Polaris + S3 comparison

`tests/test_live_polaris_icechunk.py` is skipped at module collection unless
`NOAA_LIVE_TESTS=1`. It uses the actual `PolarisProvider`, native Icechunk clients,
and registered Spark Python data source; it does not use deployment HTTP helpers.
The live stack must already contain `native-fixture` and the mirrored `ns63`.

From the project root, with the Spark extras installed:

```bash
JAVA_HOME=/tmp/opencode/jdk-21.0.13+9 \
PATH="/tmp/opencode/jdk-21.0.13+9/bin:$PATH" \
NOAA_LIVE_TESTS=1 \
  bash deployment/with-reader.sh .venv/bin/python -m pytest -q \
  tests/test_live_polaris_icechunk.py
```

The wrapper sources `/data1/datalake/runtime/reader.env` without printing its values.
Tests use its `POLARIS_URL` plus `/api/catalog`, realm, catalog, namespace, client
credentials, and explicit `POLARIS_SCOPE`. They explicitly select `ns63` rather than
the environment's default repository. Secrets stay in the process environment;
the local Spark planner/executors inherit it, with no secret-valued Spark options.

Checks cover discovery of both repositories, native inspection/reads of the actual
fixture schema, credential refresh/expiry, secret-free serialized descriptors/plans,
and native plus `local[2]` Spark value equivalence for:

- Tag `source-v1.10r2`, expected snapshot `VBXKMW3JXDGNMKM4J25G`.
- Group `data/file_year_2014/schema_000`, observations `[0,1000)`, electron channels `[0,3)`.
- `time_gps_ns`, `time_utc_iso`, `time_valid`, `electron_diff_flux`,
  `electron_diff_flux_energy`, `source_file_id`, and `source_row`.
- Four actual Spark source partitions (256/256/256/232 rows), 128-row batch limit,
  exact schema types, snapshot/dimension metadata, and `(1000, 3)` vector values.

The independent reference is direct local Icechunk/Zarr at the same tag and group
under `/data1/noaa/gps_energetic_particle_data/icechunk/ns63`; override that path with
`NOAA_LIVE_LOCAL_REPOSITORY` if needed. Comparisons use stable
`(source_file_id, source_row)` ordering and exact array equality. These are read-only
checks: the live tests do not create repositories, modify grants, or enable bypasses.

The local Polaris/RustFS deployment passed all three live tests with the reader's
`PRINCIPAL_ROLE:noaa_reader` scope: discovery/refresh/native fixture reads, native
`ns63` equivalence, and the four-partition Spark `ns63` comparison.
