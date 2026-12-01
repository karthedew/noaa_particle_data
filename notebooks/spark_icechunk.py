import marimo

__generated_with = "0.25.2"
app = marimo.App(width="full", app_title="Polaris + Icechunk + Spark")


@app.cell
def _():
    import importlib.util
    import json
    import os
    import sys
    from pathlib import Path
    from tempfile import TemporaryDirectory

    import icechunk
    import marimo as mo
    import numpy as np
    import zarr

    from noaa_particle_data.integrations import (
        IcechunkSource,
        PolarisConfig,
        PolarisProvider,
        RepositoryDescriptor,
    )
    from noaa_particle_data.integrations.polaris import parse_namespace
    from noaa_particle_data.notebook_config import load_polaris_config

    # The provider and local Spark workers authenticate from the process environment.
    # Existing environment variables win over TOML values.
    for _key, _value in load_polaris_config("spark").items():
        os.environ.setdefault(_key, _value)

    return (
        IcechunkSource,
        Path,
        PolarisConfig,
        PolarisProvider,
        RepositoryDescriptor,
        TemporaryDirectory,
        icechunk,
        importlib,
        json,
        mo,
        np,
        os,
        sys,
        zarr,
        parse_namespace,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    # Polaris → native Icechunk → Spark observation rows

    This is a **real Spark 4 Python Data Source** demonstration. It creates a tiny
    FILE-backed fixture by default. Native Icechunk supplies the snapshot and Zarr
    metadata; executors read bounded Arrow batches from that exact snapshot.

    Vector channels remain array-valued columns. GPS ticks stay `int64`; UTC stays
    a string, including leap-second `:60`. A dimension slice is explicit application
    input; Spark SQL predicates are evaluated by Spark after the source read.

    To execute the scan during a headless HTML export, pass `-- --run-spark` to
    `marimo export html`. This runs the same comparison and stops its Spark session.

    Settings load from the `spark` profile in `polaris.config.toml` automatically.
    Restart the notebook process after changing this profile: Spark workers inherit
    its environment at startup. Remote workers need their own credentials.

    To use an existing archive, set `ICECHUNK_LOCATION` (a `file:///...` URI) and
    `ICECHUNK_GROUP`. For Polaris, set `POLARIS_CATALOG_BASE_URL` (including
    `/api/catalog`), `POLARIS_REALM`, `POLARIS_CATALOG`, `POLARIS_NAMESPACE`,
    `POLARIS_REPOSITORY`, and `ICECHUNK_GROUP`. Use JSON for nested namespaces.

    Authentication comes from the running process's `POLARIS_CLIENT_ID` and
    `POLARIS_CLIENT_SECRET`, or `POLARIS_TOKEN`. Those values are never notebook
    options or serialized read-plan fields. See the integrations README for workers.
    """)
    return


@app.cell
def _(
    Path,
    PolarisConfig,
    PolarisProvider,
    RepositoryDescriptor,
    TemporaryDirectory,
    icechunk,
    json,
    mo,
    np,
    os,
    zarr,
    parse_namespace,
):
    demo_directory = None
    _base_url = os.environ.get("POLARIS_CATALOG_BASE_URL")
    _location = os.environ.get("ICECHUNK_LOCATION")
    _external = bool(_base_url or _location)
    mo.stop(_external and not os.environ.get("ICECHUNK_GROUP"),
            mo.md("Set `ICECHUNK_GROUP` to one explicit dataset group before opening the archive."))
    if _base_url:
        _namespace = parse_namespace(os.environ["POLARIS_NAMESPACE"])
        _config = PolarisConfig(_base_url, os.environ["POLARIS_REALM"],
                                os.environ["POLARIS_CATALOG"], _namespace,
                                scope=os.environ.get("POLARIS_SCOPE", "PRINCIPAL_ROLE:ALL"))
        _provider = PolarisProvider(_config)
        repository = _provider.resolve_repository(os.environ["POLARIS_REPOSITORY"])
        connection_options = {
            "catalog_base_url": _base_url, "realm": _config.realm, "catalog": _config.catalog,
            "namespace": json.dumps(_config.namespace), "repository": repository.name,
            "scope": _config.scope,
        }
    elif _location:
        repository = RepositoryDescriptor(_location)
        connection_options = {"location": _location}
    else:
        demo_directory = TemporaryDirectory(prefix="spark-icechunk-demo-")
        _path = Path(demo_directory.name) / "repository"
        _repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(_path)))
        _session = _repo.writable_session("main")
        _group = zarr.group(_session.store).create_group("observations")
        _ticks = np.arange(8, dtype="int64") + 1_167_264_017_000_000_000
        _group.create_array("time", data=_ticks,
                            dimension_names=("time",), chunks=(3,))
        _group.create_array(
            "time_utc_iso", data=np.array([f"2016-12-31T23:59:60.{i:09d}" for i in range(8)],
                                          dtype=np.dtypes.StringDType()),
            dimension_names=("time",), chunks=(3,),
        )
        _flux = np.arange(24, dtype="float64").reshape(8, 3)
        _flux[0, 0] = 1e-200
        _flux[1, 1] = -1
        _group.create_array("electron_diff_flux", data=_flux,
                            dimension_names=("time", "channel"), chunks=(3, 2),
                            attributes={"FILL_VALUE": -1.0})
        _session.commit("standalone Spark demo")
        repository = RepositoryDescriptor.local(_path)
        connection_options = {"location": repository.location}
    group_path = os.environ.get("ICECHUNK_GROUP", "observations")
    return connection_options, group_path, repository


@app.cell
def _(IcechunkSource, group_path, json, mo, os, repository):
    _refs = {key: os.environ[env] for key, env in (
        ("branch", "ICECHUNK_BRANCH"), ("tag", "ICECHUNK_TAG"),
        ("snapshot_id", "ICECHUNK_SNAPSHOT_ID"),
    ) if os.environ.get(env)}
    pinned_source = IcechunkSource.pin(repository, group=group_path, **_refs)
    variable_names = os.environ.get(
        "ICECHUNK_VARIABLES", "time,time_utc_iso,electron_diff_flux",
    ).split(",")
    selection_json = os.environ.get("ICECHUNK_SLICES", '{"time":[0,8]}')
    _slices = {dim: slice(*bounds) for dim, bounds in json.loads(selection_json).items()}
    row_dimension = os.environ.get("ICECHUNK_ROW_DIM", "time")
    native_plan = pinned_source.plan(variables=variable_names, row_dim=row_dimension,
                                     slices=_slices, batch_rows=2)
    _row_range = next(r for r in native_plan.selections if r.dimension == row_dimension)
    mo.stop(_row_range.size > 10_000,
            mo.md("Choose at most 10,000 rows in `ICECHUNK_SLICES` for this notebook comparison."))
    mo.vstack([
        mo.md(f"**Snapshot:** `{pinned_source.snapshot_id}`  \n"
              f"**Group:** `{group_path}` · **Rows:** {_row_range.size} · "
              f"**Chunk-aware tasks:** {len(native_plan.partitions())}"),
        mo.ui.table([native_plan.column_metadata(var) | {"variable": var.name}
                     for var in native_plan.variables], selection=None),
    ])
    return (
        native_plan,
        pinned_source,
        row_dimension,
        selection_json,
        variable_names,
    )


@app.cell
def _(importlib, mo):
    # marimo represents a bare CLI flag with an empty-string value.
    run_spark_headless = "run-spark" in mo.cli_args()
    _missing = [name for name in ("pyspark", "pyarrow", "pandas")
                if importlib.util.find_spec(name) is None]
    if _missing and run_spark_headless:
        raise ImportError(f"The requested Spark scan requires: {', '.join(_missing)}")
    mo.stop(bool(_missing), mo.md(
        f"Missing optional dependencies: **{', '.join(_missing)}**. "
        "Use Spark 4.x, PyArrow with Python 3.14 wheels (22+), pandas 2.2+, and Java 17/21. "
        "The integrations README contains verification commands."
    ))
    run_spark = mo.ui.run_button(label="Run real local Spark scan and compare native values")
    run_spark
    return run_spark, run_spark_headless


@app.cell
def _(
    connection_options,
    group_path,
    mo,
    os,
    pinned_source,
    row_dimension,
    run_spark,
    run_spark_headless,
    selection_json,
    sys,
    variable_names,
):
    mo.stop(not (run_spark.value or run_spark_headless))
    from pyspark.sql import SparkSession

    from noaa_particle_data.integrations.spark_icechunk import PolarisIcechunkDataSource

    # Spark's Python datasource registration uses SparkContext.pythonExec.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[2]").appName("Polaris Icechunk notebook")
             .config("spark.ui.enabled", "false")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.pyspark.python", sys.executable).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.dataSource.register(PolarisIcechunkDataSource)
    dataframe = (spark.read.format("polaris_icechunk").options(
        **connection_options, group=group_path, snapshot_id=pinned_source.snapshot_id,
        row_dim=row_dimension, variables=",".join(variable_names), slices=selection_json,
        batch_rows="2",
    ).load())
    mo.md(f"**Spark schema:** `{dataframe.schema.simpleString()}`")
    return dataframe, spark


@app.cell
def _(dataframe, json, mo, native_plan, run_spark_headless, spark):
    try:
        _actual = [row.asDict() for row in dataframe.collect()]
        _expected = []
        for _partition in native_plan.partitions():
            for _batch in native_plan.numpy_batches(_partition):
                _columns = {name: array.tolist() for name, array in _batch.items()}
                for _i in range(len(next(iter(_columns.values())))):
                    _expected.append({name: values[_i] for name, values in _columns.items()})
        # Spark has no implicit source-row ordering. Compare multisets, retaining duplicates.
        assert sorted(json.dumps(row, sort_keys=True) for row in _actual) == sorted(
            json.dumps(row, sort_keys=True) for row in _expected
        )
        verified_rows = len(_actual)
    finally:
        if run_spark_headless:
            spark.stop()
    _display = [{name: str(value) if isinstance(value, int) else value
                  for name, value in row.items()} for row in _actual[:20]]
    mo.vstack([
        mo.md(f"**Verified {verified_rows} rows against native Icechunk reads.** "
              "Integer columns display as strings below to preserve browser precision."),
        mo.ui.table(_display, selection=None),
        mo.md("Headless Spark session stopped after verification." if run_spark_headless else
              "The `dataframe`, `spark`, `pinned_source`, and `native_plan` objects are available "
              "for further exploration. Call `spark.stop()` when finished."),
    ])
    return


if __name__ == "__main__":
    app.run()
