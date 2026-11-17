import marimo

__generated_with = "0.25.2"
app = marimo.App(width="full", app_title="NOAA particle data — native Icechunk / Zarr")


@app.cell
def _():
    import json
    from pathlib import Path
    from time import perf_counter

    import icechunk
    import marimo as mo
    import matplotlib.pyplot as plt
    import numpy as np
    import xarray as xr
    import zarr

    from noaa_particle_data.schema_lineage import compare_schemas, semantic_key

    return Path, compare_schemas, icechunk, json, mo, np, perf_counter, plt, semantic_key, xr, zarr


@app.cell
def _(mo):
    mo.md("""
    # NOAA / LANL GPS particles: native storage first

    **Path → repository → ref → read-only session → Zarr arrays → xarray.**
    Edit the code and inspect the objects as you go. Tags named `source-*` are this
    application's published releases; branches such as `main` and `ingest-*` are
    movable references. Every opened session stays pinned to its resolved snapshot.
    """)
    return


@app.cell
def _(Path):
    # One Icechunk repository per satellite; change this path to explore another.
    repository_path = Path("/data1/noaa/gps_energetic_particle_data/icechunk/ns63")
    return (repository_path,)


@app.cell
def _(icechunk, mo, repository_path):
    mo.stop(not repository_path.is_dir(), mo.md(f"Repository path not found: `{repository_path}`"))
    storage = icechunk.local_filesystem_storage(str(repository_path))
    repo = icechunk.Repository.open(storage)
    repo
    return repo, storage


@app.cell
def _(mo, repo):
    tags = sorted(repo.list_tags())
    branches = sorted(repo.list_branches())
    tag_snapshots = {tag: repo.lookup_tag(tag) for tag in tags}
    branch_snapshots = {branch: repo.lookup_branch(branch) for branch in branches}
    ref_snapshots = {
        **{f"tag:{tag}": sid for tag, sid in tag_snapshots.items()},
        **{f"branch:{branch}": sid for branch, sid in branch_snapshots.items()},
    }
    # Include ancestors of every tip, even branches outside main's ancestry.
    snapshots = {}
    for _tip in sorted(set(ref_snapshots.values())):
        for _commit in repo.ancestry(snapshot_id=_tip):
            snapshots[_commit.id] = _commit
    ref_options = [*ref_snapshots, *(f"snapshot:{sid}" for sid in snapshots)]
    mo.stop(not ref_options, mo.md("This repository has no discoverable references."))
    mo.ui.table([
        {"ref": _ref, "snapshot_id": _sid} for _ref, _sid in ref_snapshots.items()
    ], selection=None, pagination=False)
    return branches, ref_options, ref_snapshots, snapshots, tags


@app.cell
def _(mo, ref_options, tags):
    ref_input = mo.ui.dropdown(
        ref_options, value=f"tag:{tags[-1]}" if tags else ref_options[0], label="Open ref",
    )
    compare_ref_input = mo.ui.dropdown(
        ref_options, value=f"tag:{tags[0]}" if tags else ref_options[0], label="Compare from ref",
    )
    mo.hstack([ref_input, compare_ref_input])
    return compare_ref_input, ref_input


@app.cell
def _(mo, ref_input, repo):
    ref_kind, ref_name = str(ref_input.value).split(":", 1)
    # Changing the selector creates a NEW session; it never retargets an existing one.
    if ref_kind == "tag":
        session = repo.readonly_session(tag=ref_name)
    elif ref_kind == "branch":
        session = repo.readonly_session(branch=ref_name)
    else:
        session = repo.readonly_session(snapshot_id=ref_name)
    snapshot_id = session.snapshot_id
    pinned_session = repo.readonly_session(snapshot_id=snapshot_id)
    assert pinned_session.snapshot_id == session.snapshot_id
    mo.md(f"**Resolved snapshot:** `{snapshot_id}`. `session.store` is read-only.")
    return pinned_session, session, snapshot_id


@app.cell
def _(compare_ref_input, repo):
    _kind, _name = str(compare_ref_input.value).split(":", 1)
    if _kind == "tag":
        comparison_session = repo.readonly_session(tag=_name)
    elif _kind == "branch":
        comparison_session = repo.readonly_session(branch=_name)
    else:
        comparison_session = repo.readonly_session(snapshot_id=_name)
    comparison_snapshot_id = comparison_session.snapshot_id
    return comparison_session, comparison_snapshot_id


@app.cell
def _(mo, ref_snapshots, repo, snapshot_id):
    history = list(repo.ancestry(snapshot_id=snapshot_id))
    history_rows = [
        {
            "snapshot_id": _commit.id, "parent_id": _commit.parent_id,
            "committed_UTC": _commit.written_at.isoformat(), "message": _commit.message,
            "refs_at_discovery": ", ".join(
                _ref for _ref, _sid in ref_snapshots.items() if _sid == _commit.id
            ),
        }
        for _commit in history
    ]
    mo.vstack([
        mo.md("## Native snapshot ancestry\n\nNewest first; parent IDs define the history. "
              "Rerun ref discovery to refresh labels after an external writer advances a branch."),
        mo.ui.table(history_rows, selection=None, pagination=False),
    ])
    return history, history_rows


@app.cell
def _(comparison_snapshot_id, history, mo, repo, snapshot_id):
    native_diff = None
    if comparison_snapshot_id == snapshot_id:
        _output = mo.md("Both references resolve to the same snapshot.")
    elif comparison_snapshot_id in {_commit.id for _commit in history[1:]}:
        # Icechunk 2.3.1 requires `from` to be an ancestor of `to`.
        native_diff = repo.diff(
            from_snapshot_id=comparison_snapshot_id, to_snapshot_id=snapshot_id,
        )
        _output = mo.ui.table([
            {"native_change": _field, "count": len(getattr(native_diff, _field)),
             "first_paths": ", ".join(sorted(getattr(native_diff, _field))[:5])}
            for _field in (
                "new_groups", "deleted_groups", "updated_groups", "new_arrays",
                "deleted_arrays", "updated_arrays", "updated_chunks",
            )
        ], selection=None, pagination=False)
    else:
        _output = mo.md("The chosen **from** snapshot is not an ancestor of **to**. "
                        "Use the Zarr metadata comparison below for this pair.")
    mo.vstack([
        mo.md("### Native diff\n\nThese are storage changes, not scientific schema claims. "
              "`updated_chunks` counts affected array paths; inspect `native_diff` for details."),
        _output,
    ])
    return (native_diff,)


@app.cell
def _(mo, session, zarr):
    # An Icechunk initialization commit can exist before any Zarr root is written.
    try:
        root = zarr.open_group(session.store, mode="r")
    except zarr.errors.GroupNotFoundError:
        root = None
    mo.vstack([
        mo.md("## Open the Zarr hierarchy"),
        mo.md("This snapshot has no Zarr root yet; its native history is still available.")
        if root is None else mo.plain_text(str(root.tree(level=2, plain=True))),
    ])
    return (root,)


@app.cell
def _(mo, root):
    mo.stop(root is None, mo.md("Choose an imported snapshot to inspect arrays."))
    root_groups = dict(root.groups())
    root_arrays = dict(root.arrays())
    # This archive's data / file_year / schema layout is an application convention.
    partitions = {
        _group.path: _group
        for _year, _year_group in sorted(root_groups["data"].groups())
        for _schema, _group in sorted(_year_group.groups())
    } if "data" in root_groups else {}
    mo.stop(not partitions, mo.md("No file-year/schema partitions in this snapshot."))
    partition_input = mo.ui.dropdown(
        sorted(partitions),
        value=next((_p for _p in sorted(partitions) if "/file_year_2014/" in _p),
                   sorted(partitions)[0]),
        label="Partition", full_width=True,
    )
    mo.vstack([
        mo.plain_text(f"root.groups(): {list(root_groups)}; root.arrays(): {list(root_arrays)}"),
        partition_input,
    ])
    return partition_input, partitions


@app.cell
def _(mo, partition_input, partitions):
    partition_path = str(partition_input.value)
    partition = partitions[partition_path]
    arrays = dict(partition.arrays())
    array_metadata = {_name: _array.metadata.to_dict() for _name, _array in arrays.items()}
    mo.vstack([
        mo.md("`file_year` is the source filename's GPS-week-start year; records can cross "
              "New Year. `schema_000` is a snapshot-local ordinal, not a persistent schema ID."),
        mo.json(dict(partition.attrs)),
        mo.ui.table([
            {
                "variable": _name, "dimensions": str(_meta.get("dimension_names")),
                "shape": str(_meta["shape"]), "dtype": str(_meta["data_type"]),
                "units": str(_meta["attributes"].get("units", "<absent>")),
                "declared_fill": str(_meta["attributes"].get("FILL_VALUE", "<absent>")),
                "storage_fill": str(_meta["fill_value"]),
                "chunks": str(_meta["chunk_grid"]), "codecs": str(_meta["codecs"]),
            }
            for _name, _meta in sorted(array_metadata.items())
        ], selection=None, page_size=8),
    ])
    return array_metadata, arrays, partition, partition_path


@app.cell
def _(array_metadata, arrays, mo):
    _names = sorted(
        _name for _name, _array in arrays.items()
        if tuple(array_metadata[_name].get("dimension_names") or ())[:1] == ("obs",)
        and _array.dtype.kind in "iuf"
    )
    mo.stop(not _names, mo.md("No numeric observation arrays in this partition."))
    variable_input = mo.ui.dropdown(
        _names, value="electron_diff_flux" if "electron_diff_flux" in _names else _names[0],
        label="Raw variable", searchable=True,
    )
    variable_input
    return (variable_input,)


@app.cell
def _(array_metadata, arrays, mo, variable_input):
    variable_name = str(variable_input.value)
    array = arrays[variable_name]
    dimensions = tuple(array_metadata[variable_name]["dimension_names"])
    channel_input = mo.ui.dictionary({
        _dim: mo.ui.number(start=0, stop=_size - 1, value=0, step=1, label=_dim)
        for _dim, _size in zip(dimensions[1:], array.shape[1:], strict=True)
    })
    mo.vstack([
        channel_input,
        mo.accordion({"Selected array metadata (archive hashes omitted)": mo.json({
            **array_metadata[variable_name],
            "attributes": {
                _key: _value for _key, _value in array.attrs.items()
                if not _key.startswith("_archive_")
            },
        })}),
    ])
    return array, channel_input, dimensions, variable_name


@app.cell
def _():
    # Edit these to move the shared comparison window. Reads are capped below.
    sample_start = 0
    sample_count = 1_000
    max_observations = 10_000
    return max_observations, sample_count, sample_start


@app.cell
def _(
    array, array_metadata, arrays, channel_input, dimensions, max_observations,
    mo, np, perf_counter, sample_count, sample_start, variable_name,
):
    mo.stop(not 0 <= sample_start < array.shape[0], mo.md("Sample start is outside this array."))
    mo.stop(not 1 <= sample_count <= max_observations, mo.md("Choose 1–10,000 sample rows."))
    obs_slice = slice(sample_start, min(sample_start + sample_count, array.shape[0]))
    channels = {_dim: int(_index) for _dim, _index in channel_input.value.items()}
    raw_index = (obs_slice, *(channels[_dim] for _dim in dimensions[1:]))
    _started = perf_counter()
    # These expressions actually read selected chunks from the session's Zarr store.
    raw_values = np.asarray(array[raw_index])
    sample = {variable_name: raw_values}
    for _name in ("time_gps_ns", "time_valid", "time_utc_iso", "source_file_id", "source_row"):
        sample[_name] = np.asarray(arrays[_name][obs_slice])
    energy_name = f"{variable_name}_energy"
    if (energy_name in arrays
            and tuple(array_metadata[energy_name]["dimension_names"]) == dimensions):
        sample[energy_name] = np.asarray(arrays[energy_name][raw_index])
    sample_attrs = {_name: dict(arrays[_name].attrs) for _name in sample}
    sample_read_seconds = perf_counter() - _started
    # Only the display uses strings: JavaScript numbers cannot hold these int64 GPS ticks.
    _display = {
        _name: _values.astype(str).tolist() if _name == "time_gps_ns" else _values.tolist()
        for _name, _values in sample.items()
    }
    _rows = [
        {"obs": sample_start + _row,
         **{_name: _values[_row] for _name, _values in _display.items()}}
        for _row in range(len(raw_values))
    ]
    mo.vstack([
        mo.md(f"### Raw sliced read: {len(raw_values):,} rows in {sample_read_seconds:.3f} s\n\n"
              "Cache-dependent wall time. Source sentinels, zeros and record order remain intact. "
              "A single-channel slice still decompresses each touched multi-channel chunk."),
        mo.ui.table(_rows, selection=None, page_size=10),
    ])
    return channels, energy_name, obs_slice, raw_values, sample, sample_attrs


@app.cell
def _(mo):
    mo.md("""
    ## The explicit xarray bridge

    Zarr exposes arrays and metadata; xarray adds named dimensions and dataset indexing.
    These datasets use lazy backend indexing (`chunks=None`). Disable automatic time,
    timedelta and fill decoding to retain exact GPS int64 ticks and raw source values.
    """)
    return


@app.cell
def _(partition_path, partitions, session, xr):
    datasets = {
        _path: xr.open_zarr(
            session.store, group=_path, consolidated=False, chunks=None,
            mask_and_scale=False, decode_times=False, decode_timedelta=False,
        )
        for _path in sorted(partitions)
    }
    ds = datasets[partition_path]
    ds
    return datasets, ds


@app.cell
def _(channels, ds, np, obs_slice, sample):
    xarray_sample = ds[list(sample)].isel(obs=obs_slice, **channels).load()
    # Same bounded read through a different interface; no implicit regridding or decoding.
    for _name, _values in sample.items():
        np.testing.assert_array_equal(xarray_sample[_name].values, _values)
    xarray_sample
    return (xarray_sample,)


@app.cell
def _(mo, np, sample, tags):
    _valid = sample["time_valid"]
    mo.stop(not _valid.any(), mo.md("Choose a sample with valid timestamps for an overlay."))
    _gps = sample["time_gps_ns"][_valid]
    comparison_start, comparison_stop = int(_gps.min()), int(_gps.max())
    comparison_origin = str(sample["time_utc_iso"][_valid][np.argmin(_gps)])
    overlay_tags = mo.ui.multiselect(tags, value=tags, label="Published tags to overlay")
    mo.vstack([
        mo.md(f"## Native version overlays\n\nInclusive GPS-ns window: "
              f"`{comparison_start}` → `{comparison_stop}`. Each tag is searched independently "
              "across its own file-year/schema groups. Duplicate times and source order survive. "
              "There is no row-number join, deduplication, interpolation or energy regridding. "
              "Channel indices are positional; inspect the per-observation energy panel."),
        overlay_tags,
    ])
    return comparison_origin, comparison_start, comparison_stop, overlay_tags


@app.cell
def _(
    channels, comparison_start, comparison_stop, energy_name, json, max_observations,
    mo, np, overlay_tags, perf_counter, repo, sample_attrs, variable_name, zarr,
):
    comparison_samples = {}
    comparison_status = []
    _started = perf_counter()
    for _tag in overlay_tags.value:
        _session = repo.readonly_session(tag=_tag)
        try:
            _root = zarr.open_group(_session.store, mode="r")
        except zarr.errors.GroupNotFoundError:
            comparison_status.append({"tag": _tag, "status": "No Zarr root"})
            continue
        # provenance/files is a Zarr array of source records, not a sidecar catalog.
        _files = _root["provenance/files"]
        assert isinstance(_files, zarr.Array)
        _selections, _groups = {}, {}
        _total = 0
        try:
            for _offset in range(0, _files.shape[0], _files.chunks[0]):
                for _text in _files[_offset:_offset + _files.chunks[0]]:
                    _entry = json.loads(str(_text))
                    _first, _last = _entry["gps_time_min_ns"], _entry["gps_time_max_ns"]
                    if (_first is None or _last is None
                            or _first > comparison_stop or _last < comparison_start):
                        continue
                    _path = _entry["group"]
                    if _path not in _groups:
                        _groups[_path] = dict(_root[_path].arrays())
                    _arrays = _groups[_path]
                    # Scan only timestamps and validity in bounded blocks of candidate files.
                    for _start in range(_entry["obs_start"], _entry["obs_stop"], 8192):
                        _block = slice(_start, min(_start + 8192, _entry["obs_stop"]))
                        _gps = np.asarray(_arrays["time_gps_ns"][_block])
                        _valid = np.asarray(_arrays["time_valid"][_block])
                        _indices = np.flatnonzero(
                            _valid & (_gps >= comparison_start) & (_gps <= comparison_stop)
                        ) + _start
                        _total += len(_indices)
                        if _total > max_observations:
                            raise ValueError("Window exceeds 10,000 rows; narrow the sample. "
                                             "This tag is omitted in full, not truncated.")
                        if len(_indices):
                            _selections.setdefault(_path, []).append(_indices)
        except ValueError as _error:
            comparison_status.append({"tag": _tag, "status": str(_error)})
            continue
        if not _selections:
            comparison_status.append({"tag": _tag, "status": "No observations in this GPS window"})
        for _path, _blocks in sorted(_selections.items()):
            _arrays = _groups[_path]
            # Sort storage offsets, not timestamps; never discard duplicate observations.
            _indices = np.sort(np.concatenate(_blocks), kind="stable")
            _row = {"tag": _tag, "partition": _path, "observations": len(_indices)}
            if variable_name not in _arrays:
                comparison_status.append({**_row, "status": "Variable absent"})
                continue
            _array = _arrays[variable_name]
            _dims = tuple(_array.metadata.to_dict().get("dimension_names") or ())
            _attrs = dict(_array.attrs)
            if _dims[:1] != ("obs",) or set(_dims[1:]) != set(channels):
                comparison_status.append({**_row, "status": "Channel dimensions differ"})
                continue
            if any(channels[_dim] >= _size for _dim, _size in
                   zip(_dims[1:], _array.shape[1:], strict=True)):
                comparison_status.append({**_row, "status": "Channel index absent"})
                continue
            if _attrs.get("units") != sample_attrs[variable_name].get("units"):
                comparison_status.append({**_row, "status": "Variable units differ"})
                continue
            _index = (_indices, *(channels[_dim] for _dim in _dims[1:]))
            _values = {variable_name: np.asarray(_array.oindex[_index])}
            for _name in ("time_gps_ns", "time_utc_iso", "source_file_id", "source_row"):
                _values[_name] = np.asarray(_arrays[_name].oindex[_indices])
            _energy_status = "No matching energy array"
            if energy_name in _arrays:
                _energy = _arrays[energy_name]
                _energy_dims = tuple(_energy.metadata.to_dict().get("dimension_names") or ())
                if _energy_dims == _dims and _energy.shape == _array.shape:
                    _values[energy_name] = np.asarray(_energy.oindex[_index])
                    _energy_status = "Per-observation energies retained"
            comparison_samples[(_tag, _path)] = {
                "values": _values,
                "attrs": {_name: dict(_arrays[_name].attrs) for _name in _values},
                "snapshot_id": _session.snapshot_id,
            }
            comparison_status.append({**_row, "status": "Plotted", "energy": _energy_status})
    mo.vstack([
        mo.md(f"Native time lookup + selected-array reads: {perf_counter() - _started:.3f} s "
              "(cache-dependent). Each tag has a 10,000-observation total cap."),
        mo.ui.table(comparison_status, selection=None, pagination=False)
        if comparison_status else mo.md("Select a tag to overlay."),
    ])
    return comparison_samples, comparison_status


@app.cell
def _(
    comparison_origin, comparison_samples, comparison_start, energy_name,
    mo, np, plt, sample_attrs, variable_name,
):
    mo.stop(not comparison_samples, mo.md("No matching series to plot."))
    # Distinct energy-unit declarations get distinct axes, never an implied conversion.
    _energy_units = list(dict.fromkeys(
        _series["attrs"][energy_name].get("units", "<absent>")
        for _series in comparison_samples.values() if energy_name in _series["values"]
    ))
    comparison_figure, _axes = plt.subplots(
        1 + len(_energy_units), 1, figsize=(12, 3 + 2 * len(_energy_units)),
        sharex=True, squeeze=False, layout="constrained",
    )
    energy_ranges = []
    for _index, ((_tag, _path), _series) in enumerate(comparison_samples.items()):
        _values, _attrs = _series["values"], _series["attrs"]
        # Subtract int64 GPS ticks before converting a relative interval to float.
        _hours = (_values["time_gps_ns"] - comparison_start) / 3_600_000_000_000
        _flux = _values[variable_name].astype(float, copy=True)
        if "FILL_VALUE" in _attrs[variable_name]:
            _flux[_flux == _attrs[variable_name]["FILL_VALUE"]] = np.nan
        _line, = _axes[0, 0].plot(
            _hours, _flux, label=f"{_tag} / {_path}", linewidth=1,
            linestyle=["-", "--", ":", "-."][_index % 4], alpha=0.8,
        )
        if energy_name in _values:
            _energy = _values[energy_name].astype(float, copy=True)
            _unit = _attrs[energy_name].get("units", "<absent>")
            if "FILL_VALUE" in _attrs[energy_name]:
                _energy[_energy == _attrs[energy_name]["FILL_VALUE"]] = np.nan
            _axes[1 + _energy_units.index(_unit), 0].plot(
                _hours, _energy, color=_line.get_color(), linestyle=_line.get_linestyle(),
            )
            _valid_energy = _energy[np.isfinite(_energy)]
            energy_ranges.append({
                "tag": _tag, "partition": _path, "declared_units": _unit,
                "min": float(_valid_energy.min()) if len(_valid_energy) else None,
                "max": float(_valid_energy.max()) if len(_valid_energy) else None,
            })
    _axes[0, 0].set_ylabel(str(sample_attrs[variable_name].get("units", "<absent>")))
    _axes[0, 0].set_title(f"{variable_name}: shared GPS window, original observations")
    _axes[0, 0].legend(fontsize="small")
    for _axis, _unit in zip(_axes[1:, 0], _energy_units, strict=True):
        _axis.set_ylabel(f"Energy ({_unit})")
    _axes[-1, 0].set_xlabel(f"Elapsed GPS hours since {comparison_origin} UTC")
    for _axis in _axes.flat:
        _axis.grid(alpha=0.25)
    plt.close(comparison_figure)
    mo.vstack([
        mo.md("Only plot copies mask declared `FILL_VALUE`s; zeros remain. Coincident curves "
              "can obscure each other. Matching units and channel positions alone do not "
              "establish physical equivalence. UTC text retains leap-second labels."),
        comparison_figure,
        mo.ui.table(energy_ranges, selection=None, pagination=False)
        if energy_ranges else mo.md("No per-observation companion energies in these series."),
    ])
    return comparison_figure, energy_ranges


@app.cell
def _(mo):
    mo.md("""
    ## Schema lineage from stored metadata

    The stored source `schema_id` is an **application compatibility fingerprint** of
    source variable names, widths, dtypes, units and declared fills. It is not full
    schema identity. Group ordinals such as `schema_000` are local to a snapshot.
    Compare actual array metadata: names, dimensions/channel widths, dtypes, units,
    fill declarations and other source attributes. Observation growth and physical
    chunks/codecs/storage fills are reported separately; `_archive_*` hashes are excluded.

    Group attributes describe the first source file's metadata policy. Exact headers
    for every file remain in `provenance/files`. Metadata differences do not prove a
    rename, scientific compatibility, or a change in numerical values.
    """)
    return


@app.cell
def _(comparison_session, repo, semantic_key, session, tags, zarr):
    # All storage/ref operations stay here; the comparison module takes plain dicts only.
    published_sessions = {tag: repo.readonly_session(tag=tag) for tag in tags}
    metadata_snapshots = {}
    for _session in [*published_sessions.values(), session, comparison_session]:
        _sid = _session.snapshot_id
        if _sid in metadata_snapshots:
            continue
        try:
            _root = zarr.open_group(_session.store, mode="r")
        except zarr.errors.GroupNotFoundError:
            metadata_snapshots[_sid] = {"root": None, "partitions": {}, "variants": {}}
            continue
        _partitions, _variants = {}, {}
        for _top_name, _data in sorted(_root.groups()):
            if _top_name != "data":
                continue
            for _year, _year_group in sorted(_data.groups()):
                for _ordinal, _group in sorted(_year_group.groups()):
                    _metadata = {
                        _name: _array.metadata.to_dict() for _name, _array in _group.arrays()
                    }
                    _partitions[_group.path] = {
                        "schema_id": _group.attrs.get("schema_id"), "arrays": _metadata,
                    }
                    _key = semantic_key(_metadata)
                    _variants.setdefault(_key, []).append(_group.path)
        metadata_snapshots[_sid] = {
            "root": dict(_root.attrs), "partitions": _partitions, "variants": _variants,
        }
    return metadata_snapshots, published_sessions


@app.cell
def _(metadata_snapshots, mo, published_sessions):
    lineage_rows = []
    source_schema_ids = set()
    for _tag, _session in published_sessions.items():
        _entry = metadata_snapshots[_session.snapshot_id]
        _ids = sorted({
            _part["schema_id"] for _part in _entry["partitions"].values()
            if _part["schema_id"] is not None
        })
        source_schema_ids.update(_ids)
        lineage_rows.append({
            "tag": _tag, "snapshot_id": _session.snapshot_id,
            "observations": (_entry["root"] or {}).get("rows"),
            "partitions": len(_entry["partitions"]), "schema_ids": ", ".join(_ids),
            "stored_metadata_variants": len(_entry["variants"]),
            "status": "No Zarr root" if _entry["root"] is None else "Metadata read",
        })
    mo.vstack([
        mo.md(f"**{len(source_schema_ids)} stored source schema_ids across "
              f"{len(published_sessions)} published refs.** Metadata variants are counted "
              "independently of those IDs, observation lengths and storage encoding."),
        mo.ui.table(lineage_rows, selection=None, pagination=False),
    ])
    return lineage_rows, source_schema_ids


@app.cell
def _(compare_schemas, json, metadata_snapshots, mo, published_sessions):
    lineage_diffs, lineage_summary, lineage_edits = {}, [], []
    _tags = list(published_sessions)
    for _before_tag, _after_tag in zip(_tags, _tags[1:], strict=False):
        _before = metadata_snapshots[published_sessions[_before_tag].snapshot_id]
        _after = metadata_snapshots[published_sessions[_after_tag].snapshot_id]
        # Explicit pairs of metadata variants, never a join on schema_000 or schema_id.
        for _before_paths in _before["variants"].values():
            for _after_paths in _after["variants"].values():
                _left, _right = _before_paths[0], _after_paths[0]
                _label = f"{_before_tag} ({_left}) → {_after_tag} ({_right})"
                _diff = compare_schemas(
                    _before["partitions"][_left]["arrays"], _after["partitions"][_right]["arrays"],
                )
                lineage_diffs[_label] = _diff
                lineage_summary.append({
                    "pair": _label,
                    "added_variables": ", ".join(
                        _row["variable"] for _row in _diff["variables"] if _row["change"] == "added"
                    ),
                    "removed_variables": ", ".join(
                        _row["variable"] for _row in _diff["variables"]
                        if _row["change"] == "removed"
                    ),
                    "semantic_field_edits": len(_diff["schema"]),
                    "unit_changes": "; ".join(
                        f"{_row['variable']}: {_row['before']} → {_row['after']}"
                        for _row in _diff["schema"] if _row["field"] == "units"
                    ),
                    "declared_fill_edits": sum(
                        _row["field"] == "declared_fill" for _row in _diff["schema"]
                    ),
                    "physical_field_edits": len(_diff["storage"]),
                })
                for _category in ("variables", "dimensions", "schema"):
                    for _change in _diff[_category]:
                        lineage_edits.append({
                            "pair": _label, "category": _category,
                            **{_key: json.dumps(_value) for _key, _value in _change.items()},
                        })
    mo.vstack([
        mo.md("### Adjacent published releases\n\nEach pair uses a representative of an "
              "observed metadata variant (all partitions were inspected). Multiple variants "
              "produce all explicit pairs, not inferred matches. The table above separates "
              "release-wide observation growth; details below show the actual metadata edits."),
        mo.ui.table(lineage_summary, selection=None, pagination=False)
        if lineage_summary else mo.md("No adjacent release metadata to compare."),
        mo.accordion({"Variable / dimension / attribute changes":
            mo.ui.table(lineage_edits, selection=None, page_size=10)
            if lineage_edits else mo.md("No semantic edits in these pairs.")}),
    ])
    return lineage_diffs, lineage_edits, lineage_summary


@app.cell
def _(comparison_snapshot_id, metadata_snapshots, mo, partition_path):
    _paths = sorted(metadata_snapshots[comparison_snapshot_id]["partitions"])
    mo.stop(not _paths, mo.md("The comparison snapshot has no data partitions (possibly no root)."))
    comparison_partition_input = mo.ui.dropdown(
        _paths,
        value=next(
            (_path for _path in _paths if _path.split("/")[1] == partition_path.split("/")[1]),
            _paths[0],
        ),
        label="Compare from partition (explicit pair, ordinals are local)", full_width=True,
    )
    comparison_partition_input
    return (comparison_partition_input,)


@app.cell
def _(
    array_metadata, compare_schemas, comparison_partition_input, comparison_snapshot_id,
    metadata_snapshots, mo, partition_path, snapshot_id,
):
    _from_path = str(comparison_partition_input.value)
    _before = metadata_snapshots[comparison_snapshot_id]["partitions"][_from_path]["arrays"]
    schema_comparison = compare_schemas(_before, array_metadata)
    mo.vstack([
        mo.md(f"### Arbitrary snapshot / partition comparison\n\n"
              f"From `{comparison_snapshot_id}/{_from_path}` to `{snapshot_id}/{partition_path}`. "
              "This works without an ancestry relationship. Missing fields remain missing; "
              "storage fill defaults do not invent source fill declarations."),
        mo.accordion({
            _category: mo.json(_changes) if _changes else mo.md("No changes in this category.")
            for _category, _changes in schema_comparison.items()
        }),
    ])
    return (schema_comparison,)


@app.cell
def _(mo):
    mo.md("""
    ## Continue exploring

    `repo`, `session`, `root`, `partition`, `arrays` and `array_metadata` are native objects.
    `sample` and `comparison_samples` hold bounded raw NumPy reads, with source record IDs
    and matching energies when present. `(source_file_id, source_row)` is local to a release.
    `datasets` and `ds` are the explicit lazy xarray bridge; slice before `.load()`.
    `history`, `native_diff`, `lineage_diffs` and `schema_comparison` expose the comparisons.

    Keep experimenting below: inspect types, print datasets, or add your own sliced reads.
    """)
    return


@app.cell
def _(datasets):
    # Keep the original scratch-cell exploration of the dataset mapping.
    print(type(datasets))
    print(datasets)
    return


if __name__ == "__main__":
    app.run()
