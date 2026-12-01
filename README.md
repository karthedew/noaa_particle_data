# NOAA / LANL GPS particle archive

Source-preserving conversion of LANL GPS energetic-particle ASCII releases to
Zarr v3, backed by one Icechunk repository per satellite. Python 3.14; dependencies
and the Astropy leap-second data are pinned in `uv.lock`.

## Locations

Code: `/home/karl/repo/noaa_particle_data`

Default source root: `/data1/noaa/gps_energetic_particle_data/raw`

Default store root: `/data1/noaa/gps_energetic_particle_data/icechunk`

Override the data paths using `--raw-root` and `--store-root`. Source files are
read-only inputs. Numeric arrays live in the Icechunk repositories, not in the code
project.

## Run

```bash
uv sync --locked

# Inventory all six releases of the pilot satellite.
uv run noaa-particle-data inventory --satellite ns63

# Convert all six releases, oldest to newest. Each is fully validated before tagging.
uv run noaa-particle-data ingest --satellite ns63

# Independently repeat the complete source-to-committed-store comparison.
uv run noaa-particle-data validate --satellite ns63

# Additional satellites/releases can be selected explicitly.
uv run noaa-particle-data ingest --satellite ns41 --satellite ns48 --releases v1.10r2
```

The importer prints JSON progress records. An existing completed tag is skipped
after checking its input inventory and file size/mtime; files whose size/mtime
changed are rehashed. `validate` always rereads and hashes every source file and
compares every archived value. A changed source release cannot silently overwrite
an existing tag.

Releases are `v1.03`, `v1.08`, `v1.09`, `v1.10`, `v1.10r1`, and `v1.10r2`.
Some satellites occur only in later releases; select those releases explicitly.
The source directory determines the release identity because r1/r2 filenames and
processing-code headers still say `v1.10`.

## Repository and schema model

Each satellite repository has immutable tags such as `source-v1.09` and
`source-v1.10r2`. **Different tags can have different schemas**: arrays, variable
names, shapes, dtypes, and attributes all belong to their snapshot. Timestamp
overlap across releases is preserved by accessing each release independently.

Logical Zarr hierarchy at a snapshot:

```text
ns63/                                  # Icechunk repository, not ordinary Zarr files
  data/
    file_year_2011/
      schema_000/                      # one xarray-compatible dataset
    file_year_2012/
      schema_000/
    ...
  provenance/
    files                              # JSON records, indexed by source_file_id
    leap_seconds                       # the actual IERS table used by Astropy
```

`file_year` is the year of the **source filename's GPS week start**. A partition
can include observations from the following calendar year. This bounded
partitioning limits memory consumption and the effect of historical insertions on
chunk boundaries. A source file stays together, including all its original rows.

Files within a year are grouped by compatible variable names, widths, dtypes,
units, and declared fill values. If a release contains incompatible schemas,
`schema_001`, etc. hold separate datasets. The schema identifier is stored in group
attributes. Schema ordinals are local to a snapshot; use the catalog or
`open_release()` to discover datasets rather than assuming an ordinal denotes the
same schema across tags.

Within a dataset:

- The first dimension of every data array is `time`: one position per source record.
  Its coordinate is the `time` variable (int64 GPS nanoseconds).
- `time` keeps source record order. It is not sorted or deduplicated: repeated
  timestamps stay repeated, and a record whose timestamp could not be converted holds
  the `invalid_value` sentinel with `time_valid` false. Select by position with
  `isel(time=...)`, or use `open_time_window()` for a GPS range.
- Scalar source fields have only the `time` dimension.
- Vector source fields have `time` and a named element/channel dimension.
- Source energy matrices remain two-dimensional, including their fill values.
- Observations retain source-file and row order, including repeated timestamps.
- `(source_file_id, source_row)` identifies an original record within a release.

Array attributes carry the first file's source-variable metadata. **Every file's
exact original header** is stored in `provenance/files`, so per-file metadata
differences and legacy spelling/units remain recoverable. The table also stores
relative source path, SHA-256 of the original file (compressed bytes for gzip),
record count, dataset path, observation range, and schema identifier.

The sidecar `icechunk/catalog/ns63.json` maps published tags to exact snapshot IDs
and dataset paths. Publication across satellites is not a single transaction;
analyses spanning satellites should pin their catalog entries.

### See available versions

Icechunk tags are the authoritative published versions. Inspect them directly:

```python
import icechunk

repo = icechunk.Repository.open(icechunk.local_filesystem_storage(
    "/data1/noaa/gps_energetic_particle_data/icechunk/ns63"
))
for tag in sorted(repo.list_tags()):
    print(tag, repo.lookup_tag(tag))
print("Branches:", sorted(repo.list_branches()))
```

The `source-*` tag naming convention is ours. `main` points to the latest published
snapshot; `ingest-*` branches are staging/history references, not additional source
releases. Different tags may share identical numeric arrays and still have distinct
release metadata and provenance.

**`catalog/` is application-created**, not an Icechunk-managed directory.
`_publish_catalog()` in `src/noaa_particle_data/archive.py` creates
`/data1/noaa/gps_energetic_particle_data/icechunk/catalog/<satellite>.json` from
Icechunk's tags and snapshot metadata. It is a convenient cross-repository index
of snapshot IDs, row/file counts, and dataset paths. Icechunk manages each satellite
repository separately under `icechunk/<satellite>/`. `open_release()` can read a
satellite without the sidecar catalog. The native notebook discovers refs directly
from Icechunk and groups directly from Zarr. The Polaris registration utility can
use sidecars to discover satellite names.

## Numeric values and fill metadata

Continuous source values are parsed as float64; documented integer fields use
int64. Compression is lossless. Floating-point parsing preserves the source's
double-precision numerical interpretation, not byte-for-byte ASCII formatting.
Retain the source files for the latter; their checksums are in the archive.

The original `FILL_VALUE` attribute and sentinel values are preserved. A compatible
`_FillValue` is added using xarray's Zarr v3 encoding convention; Zarr's storage
`fill_value` is configured separately. The reader below disables automatic masking
so that sentinel values and integer types remain intact. No quality flags are
applied to remove records. Zero values remain zero values.

The sampled v1.03 headers do not declare fill values. The converter preserves that
absence rather than assigning a convention inferred from a later release.

## Exact GPS timestamps and leap-second-aware UTC

The LANL README specifies GPS time unless a variable is explicitly labeled
otherwise. The original `year`, `decimal_day`, `decimal_year`, and `utc_lgm` fields
are retained independently.

Added variables:

| Variable | Representation |
| --- | --- |
| `decimal_day_text(time)` | Exact timestamp token from the ASCII record |
| `time(time)` | int64 nanoseconds since 1980-01-06 00:00:00 **GPS** |
| `time_utc_iso(time)` | Astropy UTC ISO string with nine fractional digits, including second 60 |
| `time_valid(time)` | Whether the source timestamp was converted |

Decimal/fixed-point arithmetic produces GPS nanoseconds without a floating-point
epoch-seconds intermediate. Values not exactly representable in nanoseconds cause
an error rather than rounding. Astropy receives separate integer seconds and
fractional seconds, and performs the GPS-to-UTC conversion with its leap-second
table. The locked `astropy-iers-data` table, checksum, expiry, and library versions
are recorded; network-dependent table downloads are disabled.

Missing time fields with declared fill values retain their observations, using
`time_valid=False`, GPS's int64-min sentinel, and an empty UTC string. GPS time uses
an explicit `invalid_value` attribute instead of CF `_FillValue`, which would
otherwise promote integer ticks to floating point when decoded.

UTC strings can represent `2016-12-31T23:59:60.123456789`; ordinary NumPy datetime64
cannot. GPS integers are the primary computational time coordinate. Six decimal
places of day-of-year correspond to 86.4 ms; storing nanoseconds does not claim
additional measurement accuracy.

## Read with native Icechunk, Zarr, and xarray

```python
import icechunk
import xarray as xr
import zarr

storage = icechunk.local_filesystem_storage(
    "/data1/noaa/gps_energetic_particle_data/icechunk/ns63"
)
repo = icechunk.Repository.open(storage)
print(repo.list_tags(), repo.list_branches())
session = repo.readonly_session(tag="source-v1.10r2")  # or branch="main"
print(session.snapshot_id)
root = zarr.open_group(session.store, mode="r")
print(root.tree(level=2, plain=True))

ds = xr.open_zarr(
    session.store, group="data/file_year_2014/schema_000", chunks=None,
    consolidated=False, mask_and_scale=False, decode_times=False, decode_timedelta=False,
).set_coords(["time_utc_iso", "time_valid"])

# Lazy native arrays, source sentinels intact, original two-dimensional energies.
sample = ds[["electron_diff_flux", "electron_diff_flux_energy"]].isel(
    time=slice(0, 100), electron_energy_index=slice(0, 3)
).load()

# Explicit scientific missing-value decoding can be applied to a selected variable.
flux = ds.electron_diff_flux
flux = flux.where(flux != flux.attrs["FILL_VALUE"])
```

For scripted analysis, `noaa_particle_data.reader.open_release()` provides a
convenience mapping of independently shaped datasets. It does not align or
resample them. Arrays use xarray's lazy backend indexing (`chunks=None`), so slice
before calling `.load()` or applying broad computations. Dask can be added later
for large reductions. Fixed energy coordinates and other analysis views can be
built from the archived source arrays.

## Explore with marimo

```bash
uv run --locked --group notebooks marimo edit notebooks/particle_data.py
```

The notebook is a code-first walkthrough: edit `repository_path`, then follow the
visible `Repository.open`, tag/branch lookups, `readonly_session`, `zarr.open_group`,
array slicing, and `xr.open_zarr` cells. Select a tag, branch, or explicit snapshot,
then a partition, variable, channel, and bounded observation window. Every opened
session stays pinned to its resolved snapshot. At most 10,000 selected observations
are loaded per release. The `sample` object contains raw NumPy arrays; `xarray_sample`
checks the same selection through xarray. `datasets` and `ds` are lazy xarray views.

The table preserves source fill sentinels; the plot masks declared fill values and
invalid timestamps. GPS ticks stay int64 in xarray and display as strings in the
table to avoid browser precision loss. Notebook dependencies are pinned in `uv.lock`
and installed by the `notebooks` dependency group in the command above.

### Schema lineage

Native ancestry shows commit IDs, parents, timestamps, messages, and refs. For
ancestor pairs, `repo.diff()` summarizes native storage changes. Direct comparisons
of snapshot-local Zarr metadata also work for unrelated or reversed pairs.

The schema view separates variable/dimension/channel-width/dtype/unit/fill changes
from observation-count growth and chunk/codec changes. Stored `schema_id` values
are source compatibility fingerprints, not a complete scientific schema registry.
The current `ns63` archive has four such fingerprints across its six releases;
`v1.10`, `v1.10r1`, and `v1.10r2` share one. The notebook inspects the underlying
metadata and does not infer variable renames from matching shapes.

### Compare overlapping releases

The **Native version overlays** section overlays selected releases in the
reference sample's inclusive GPS time window. Change the sample's first observation
and row count to move the window. All releases use a common time origin, and each
matching schema is plotted separately. A companion energy plot and energy ranges
help identify channels that are not equivalent across releases. Missing variables,
incompatible channels/units, absent overlap, and oversized windows are reported.

The notebook shows the native Zarr reads used to prune files using `provenance/files`
GPS bounds and select valid timestamps in bounded blocks. For scripts, the same
selection policy is available through `open_time_window()`:

```python
from noaa_particle_data.reader import open_time_window

gps = sample.time.values[sample.time_valid.values]
overlapping = open_time_window(
    "/data1/noaa/gps_energetic_particle_data/icechunk", "ns63", "v1.09",
    int(gps.min()), int(gps.max()), max_observations=10_000,
)
```

The result is keyed by the matching release's own partition paths. It retains
duplicate timestamps and source ordering. An observation cap applies across all
matching partitions; exceeding it raises an error rather than silently truncating.
There is no interpolation or energy regridding. Source row numbers, source file IDs,
and schema ordinals are local to a release, so none is used as a cross-release join
key. A difference calculation needs an explicit duplicate-time matching policy
and compatible physical energies, not just matching channel positions.

### Evaluate the layout

Inspect the notebook's **Zarr metadata table** for variable shapes, dimensions,
dtypes, physical chunk shapes, fill metadata, and codecs without loading the arrays.
Sample and comparison wall times provide quick, cache-dependent feedback.
They are not controlled cold-read benchmarks.

Optimize against representative workloads rather than choosing a chunk size in
isolation:

| Workload | Compare / measure |
| --- | --- |
| Short window, one channel | Latency and bytes decompressed for many small reads |
| Short window, all channels | Latency and request/chunk count |
| Full-year reductions | Throughput and peak resident memory; consider Dask execution |
| Same time window across releases | Time lookup, metadata opening, and value-read costs separately |
| Publishing the next release | Ingest/validation time, chunk reuse fraction, and incremental disk use |

Start with observation chunks of **2,048, 8,192 (current), and 32,768**, keeping
Zstd and the partition scheme fixed. Each candidate needs a fresh store root:
rerunning ingestion on an existing source tag deliberately skips it rather than
rechunking. For example, to prepare a two-release comparison candidate:

```bash
uv run noaa-particle-data ingest --satellite ns63 --releases v1.09 v1.10 \
  --chunk-records 2048 \
  --store-root /data1/noaa/gps_energetic_particle_data/layout_benchmarks/obs_2048
```

Repeat with `8192`/`obs_8192` and `32768`/`obs_32768`. Ingestion fully validates
each candidate before publishing its tags. Set the notebook's `repository_path`
to each candidate's `ns63` directory and use the same tags, partition, variable/channel, and window.
Measure metadata opening and array reads separately; repeat reads and report their
distribution, distinguishing first-process reads from warmed-cache reads. A fresh
Python process does not imply a cold OS filesystem cache.

Current float64 electron flux chunks are `(8192, 15)`, or **960 KiB uncompressed**.
Selecting one energy channel still decompresses the entire chunk. Smaller observation
chunks may help short windows; channel-axis splitting is a separate writer change
worth testing if one-channel queries dominate. Larger chunks may favor full-spectrum
scans. Test partition changes separately: finer groups may reduce rewrite scope but
increase metadata overhead. Include multiple releases in trials to measure the effect
on Icechunk chunk reuse, not just single-snapshot read speed.

For repeated time-window analysis at larger scale, the next indexing experiment is
a compact, snapshot-keyed table of file/chunk GPS bounds, separate from full source
headers. The current reader already uses file bounds, but must parse the provenance
records to obtain them. Preserve exact timestamps, duplicate records, fill metadata,
and source provenance when evaluating every candidate.

## Local Polaris / S3 datalake

### Shared notebook configuration

Edit [`polaris.config.toml`](polaris.config.toml) once instead of passing Polaris
variables on each launch. The search/ingest and native Icechunk notebooks use the
`reader` profile, the xarray write notebook uses `writer`, and the Spark notebook
uses `spark`. Start the search walkthrough directly:

```bash
uv run --locked --group notebooks marimo edit notebooks/polaris_search_and_noaa_ingest.py
```

The config stores endpoints, realm, catalog, namespace, repository, OAuth scope,
and optional Spark selections. Each profile's `credentials_file` points at the
existing private `reader.env` or `writer.env`; only authentication values are
loaded from those files. Credentials are not copied into the shared TOML.
Run deployment bootstrap first if those private files do not exist.

Precedence: private credentials → TOML defaults → selected profile → environment.
Existing `with-reader.sh` / `with-writer.sh` launches still work as overrides.
Set `POLARIS_CONFIG_FILE` to use another TOML file; otherwise it is located from
the working directory or source checkout, including launches from `notebooks/`.
`NOAA_DEPLOYMENT_RUNTIME` overrides the private credential directory. Relative
credential paths are relative to the TOML file. Reload the notebook after editing
configuration; restart the Spark notebook process to refresh its environment.
Spark retains its standalone fixture until the commented Polaris URL and dataset
selection settings in its profile are enabled. Remote Spark workers still require
their own authentication environment.

The local pilot uses the repository-named Polaris API, RustFS, and PostgreSQL.
Its persistent data and generated runtime configuration live under
**`/data1/datalake`**. The complete setup, bootstrap, mirror, credential tests, and
lifecycle commands are in [deployment/README.md](deployment/README.md).

| Service / repository | Location |
| --- | --- |
| Polaris REST | `http://localhost:8181` |
| Polaris health | `http://localhost:8182/q/health` |
| Swagger UI (catalog and management APIs) | `http://localhost:8183` |
| S3-compatible RustFS | `http://localhost:9000` |
| RustFS console | `http://localhost:9001` |
| Polaris repository identity | `noaa.gps.ns63` |
| Native S3 repository root | `s3://catalog-data/noaa/gps/ns63/` |

The verified mirror contains 18,732 objects (2,919,817,038 bytes), six tags, seven
branches, and seven reachable snapshots. Verification checked every object's SHA-256,
native refs/history, and 3,412 array schema/sample comparisons across snapshots.
Registration, reads, and verification also passed after restarting the owned stack.

Swagger UI serves the generated catalog specification (including Icechunk repository
endpoints) and the management specification. Its same-origin proxy forwards requests
to Polaris. To use **Authorize → BearerAuth**, generate a reader access token locally
and paste the token without a `Bearer ` prefix:

```bash
bash deployment/with-reader.sh .venv/bin/python -m deployment.swagger token
```

For the demo writer, use `with-writer.sh` and namespace `xarray_demo`. Calls use that
principal's existing permissions. See the [Swagger runbook](deployment/README.md#swagger-ui)
for startup and specification refresh commands.

Open the explicit HTTP → native Icechunk → Zarr walkthrough using reader credentials:

```bash
bash deployment/with-reader.sh env POLARIS_REPOSITORY=ns63 \
  uv run --locked --group notebooks marimo edit notebooks/polaris_icechunk.py
```

Polaris registers the satellite repository root and vends storage credentials;
Icechunk/Zarr supply its versions and schemas. The local S3 tests verified reader
GET/LIST access, rejected writes/deletes and sibling-prefix reads/listing, and actual
STS expiry followed by automatic native credential renewal. The pilot requests
900-second credentials with a 60-second Polaris cache. See the deployment runbook
for the observed RustFS expiration response and exact validation scope.

## Create and update an xarray dataset through Polaris

[`notebooks/polaris_xarray_write.py`](notebooks/polaris_xarray_write.py) shows the
write path explicitly: register a repository, request **read-write** STS credentials,
construct `icechunk.s3_storage`, initialize a repository, and pass a writable session's
store to `Dataset.to_zarr()`. Each completed write is published with `session.commit()`.

Provision the dedicated writer, then open the notebook:

```bash
uv run --locked python -m deployment.bootstrap_writer
bash deployment/with-writer.sh uv run --locked --group notebooks \
  marimo edit notebooks/polaris_xarray_write.py
```

The local datalake bootstrap must already have created catalog `noaa`. The writer
setup is idempotent and creates `noaa.xarray_demo` plus a writer principal scoped to
that namespace. Its environment is stored privately in
`/data1/datalake/runtime/writer.env`.

In the notebook, click **Create v1**, then **Commit v2**:

- **v1:** an eight-observation, three-energy synthetic flux dataset.
- **v2:** a 1.1 flux calibration, an added `quality(obs)` array, and updated metadata.
- **Readback:** both immutable tags are opened with xarray and checked against their
  expected values; the history and schema addition are displayed.

The same Polaris registration serves both versions. `mode="w"` replaces the dataset
group in the writable Icechunk session; prior snapshots retain their original arrays.
The update step fetches temporary credentials again, so it can be run after pausing
between steps. A fresh session chooses a unique `xarray-demo-...` repository. To
reopen one, pass `env POLARIS_REPOSITORY=xarray-demo-your-name` after the writer wrapper;
existing verified `v1`/`v2` tags are reused rather than creating duplicate commits.

For explicit headless execution and live validation:

```bash
bash deployment/with-writer.sh uv run --locked --group notebooks \
  marimo export html notebooks/polaris_xarray_write.py -o /tmp/xarray-write.html -- --run-writes
NOAA_LIVE_WRITE_TESTS=1 bash deployment/with-writer.sh \
  uv run --locked --group notebooks python -m pytest tests/test_live_xarray_write.py -q
```

## PolarisProvider and the PySpark baseline

`src/noaa_particle_data/integrations/` provides a repository resolver, a serializable
snapshot-pinned array read plan, and a Spark 4 Python Data Source named
`polaris_icechunk`. Native/xarray consumers and Spark share the same source metadata
and selections. Spark maps one selected record dimension to rows and preserves other
dimensions as nested array columns. This supplies a concrete interface for a future
Aether execution adapter; it does not depend on company code.

Install the optional locked environment and open the standalone fixture walkthrough
with Java 17 or 21 available:

```bash
# This host defaults to Java 25; select its installed Java 21 runtime for Spark 4.0.
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
uv sync --locked --group notebooks --group deployment --group spark
uv run --locked --group notebooks --group spark marimo edit notebooks/spark_icechunk.py
```

For the live NOAA S3 repository:

```bash
bash deployment/with-reader.sh env \
  POLARIS_CATALOG_BASE_URL=http://localhost:8181/api/catalog POLARIS_REPOSITORY=ns63 \
  ICECHUNK_GROUP=data/file_year_2014/schema_000 ICECHUNK_TAG=source-v1.10r2 \
  uv run --locked --group notebooks --group spark marimo edit notebooks/spark_icechunk.py
```

The real `local[2]` integration checked 1,000 NOAA observations and three electron
channels over four Spark input partitions, with exact values and snapshot metadata
matching the local native repository. FILE-backed tests also advance a branch and
remove a variable after planning to verify that tasks keep reading their pinned
snapshot. See the [integration guide](src/noaa_particle_data/integrations/README.md)
for options, worker authentication, explicit slicing, and n-D row mapping.

## Chunking, publication, and validation

Default chunks contain **8,192 observations and all vector elements**. Thus a
float64 15-energy flux chunk is 960 KiB before compression. All observation arrays
share these boundaries. Set `--chunk-records` for a new ingestion; completed tags
remain immutable. Chunks use Zstd level 3 with frame checksums.

Deterministic per-array chunk hashes let the importer reuse inherited unchanged
chunks. Compatible arrays keep their paths across snapshots; obsolete arrays and
groups are removed from the new release while remaining accessible in old tags.
Changing shapes or insertion positions can reduce reuse. Hashes are ingestion
bookkeeping, not coordinate-predicate indexes.

Writes are staged on `ingest-<release>` branches. After committing a candidate,
the importer rereads every source file and every corresponding stored array block,
checking values, dtypes, dimensions, attributes, original headers, checksums, record
mapping, and time conversion. Only then does it create the source tag and advance
`main`. A failed candidate is available on the staging branch for diagnosis, but
is not published as a source release. A rerun skips completed tags and rebuilds
the incomplete release.

A per-satellite filesystem lock serializes this application's writers because the
Icechunk local filesystem backend requires a single writer per repository.
Other programs writing directly to the same repository must obey that constraint.

## Development checks

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
uv sync --locked --all-groups
uv run --locked --all-groups ruff check .
uv run --locked --all-groups ty check --error-on-warning
uv run --locked --all-groups python -m pytest
uv run --locked --group notebooks marimo check --strict notebooks/*.py

# Opt-in live Polaris/S3/Spark tests; Java 17/21 is required.
NOAA_LIVE_TESTS=1 bash deployment/with-reader.sh \
  uv run --locked --all-groups python -m pytest tests/test_live_polaris_icechunk.py -q
```

Tests cover exact decimal timestamps, the 2016 leap second, missing timestamps,
legacy gzip headers, fill-value decoding, different schemas across and within
releases, duplicate timestamps, chunk reuse, failed publication, changed source
files, and detection of deliberately corrupted stored values. Time-window tests also
cover inserted rows across releases, leap seconds, invalid times, cross-schema and
cross-file-year discovery, and total observation limits.

## Completed pilot: ns63

All six releases have been converted and fully read-back validated against their
source records. The published repository is
`/data1/noaa/gps_energetic_particle_data/icechunk/ns63`.

| Tag | Source files | Records | Reused observation-array chunks |
| --- | ---: | ---: | ---: |
| `source-v1.03` | 285 | 740,301 | 0 |
| `source-v1.08` | 383 | 987,501 | 558 |
| `source-v1.09` | 479 | 1,228,541 | 2,771 |
| `source-v1.10` | 619 | 1,581,375 | 5,576 |
| `source-v1.10r1` | 661 | 1,687,215 | 10,192 |
| `source-v1.10r2` | 661 | 1,687,215 | 10,972 |

Total: 3,088 source files and 7,912,148 records **across release snapshots**;
overlapping releases are counted separately. The initial repository occupies
2,919,817,038 bytes (about 2.92 GB of file contents, excluding filesystem overhead).
All observation-array chunks in r2 were reused from r1 for this satellite;
release-specific provenance and snapshot metadata remain separate.

Real xarray reads were checked for every release, including float64 fluxes and
int64 GPS timestamps. The initial ingestion pilot passed Ruff, ty, and its nine tests.
Snapshot IDs and dataset paths are recorded in `icechunk/catalog/ns63.json`.

For expansion, run ingestion for additional satellites and their available
releases. The existing ns63 tags are already complete and can be reopened directly.
The 8,192-record chunk size is an initial storage layout, not a measured optimum
for future analysis workloads.
