"""Transactional, release-tagged satellite archives with bounded file-year partitions."""

import base64
import fcntl
import hashlib
import json
import os
import struct
from collections import defaultdict
from importlib.metadata import version
from itertools import groupby
from pathlib import Path
from typing import Any, cast

import icechunk
import numpy as np
import zarr
from numpy.typing import NDArray
from zarr.codecs import ZstdCodec

from .source import INTEGER_FIELDS, ParsedFile, SourceFile, dimension_names, discover, read_source
from .time import INVALID_GPS_NS, leap_second_text, time_metadata

ENCODING_VERSION = 1
DEFAULT_RAW_ROOT = Path("/data1/noaa/gps_energetic_particle_data/raw")
DEFAULT_STORE_ROOT = Path("/data1/noaa/gps_energetic_particle_data/icechunk")


def get_group(root: zarr.Group, path: str) -> zarr.Group:
    node = root[path]
    if not isinstance(node, zarr.Group):
        raise ValueError(f"Expected a Zarr group at {path}")
    return node


def get_array(root: zarr.Group, path: str) -> zarr.Array:
    node = root[path]
    if not isinstance(node, zarr.Array):
        raise ValueError(f"Expected a Zarr array at {path}")
    return node


def array_dimensions(array: zarr.Array) -> tuple[str, ...]:
    return tuple(cast(list[str], array.metadata.to_dict().get("dimension_names", ())))


def event(message: str, **details) -> None:
    print(json.dumps({"event": message, **details}), flush=True)


def digest(values: NDArray) -> str:
    hasher = hashlib.sha256()
    hasher.update(str(values.shape).encode())
    if values.dtype.kind in "USTO":
        hasher.update(json.dumps(values.tolist(), ensure_ascii=False).encode())
    else:
        hasher.update(values.dtype.str.encode())
        hasher.update(values.tobytes(order="C"))
    return hasher.hexdigest()


def equal(left: NDArray, right: NDArray) -> bool:
    if left.dtype.kind == "f":
        return np.array_equal(left, right, equal_nan=True)
    return np.array_equal(left, right)


def array_attributes(name: str, fields: dict[str, dict]) -> dict:
    if name in fields:
        attributes = dict(fields[name])
        if "FILL_VALUE" in attributes:
            fill = attributes["FILL_VALUE"]
            # Xarray's Zarr v3 convention encodes floating _FillValue as base64 float64.
            # Retain the original numeric FILL_VALUE independently and unchanged.
            attributes["_FillValue"] = (
                int(fill) if name in INTEGER_FIELDS
                else base64.standard_b64encode(struct.pack("<d", float(fill))).decode()
            )
        if "UNITS" in attributes:
            attributes["units"] = attributes["UNITS"]
        return attributes
    if name == "time_gps_ns":
        return {
            "units": "ns", "time_scale": "GPS", "epoch": "1980-01-06T00:00:00 GPS",
            # A CF fill attribute would decode int64 to float and lose nanosecond precision.
            "invalid_value": int(INVALID_GPS_NS), "validity_variable": "time_valid",
        }
    if name == "time_utc_iso":
        return {"time_scale": "UTC", "format": "ISO 8601 including leap seconds", "precision": 9}
    if name == "decimal_day_text":
        return {"description": "Exact decimal_day token from the source ASCII record"}
    if name == "source_row":
        return {"description": "Zero-based data-row index within the original source file"}
    if name == "source_file_id":
        return {"description": "Index into provenance/files, local to this release snapshot"}
    return {"description": "True when a source timestamp was converted to GPS and UTC"}


def _write_array(
    group: zarr.Group,
    name: str,
    values: NDArray,
    dims: tuple[str, ...],
    attributes: dict,
    chunk_records: int,
) -> dict[str, int]:
    """Compare deterministic chunk hashes; retain inherited chunks when unchanged."""
    string = values.dtype.kind in "USTO"
    if string:
        values = np.asarray(values, dtype=np.dtypes.StringDType())
    dtype = np.dtypes.StringDType() if string else values.dtype
    chunks = (chunk_records, *values.shape[1:])
    fill = "" if string else attributes.get("FILL_VALUE", 0)
    if np.dtype(dtype).kind in "iu":
        fill = int(fill)
    existing: Any = group.get(name)
    compatible = (
        isinstance(existing, zarr.Array)
        and existing.dtype == dtype
        and existing.chunks == chunks
        and array_dimensions(existing) == dims
        and existing.fill_value == fill
    )
    if compatible:
        array = existing
        previous = array.attrs.get("_archive_chunk_sha256", [])
        if array.shape != values.shape:
            array.resize(values.shape)
    else:
        if existing is not None:
            del group[name]
        array = group.create_array(
            name, shape=values.shape, dtype="str" if string else dtype,
            chunks=chunks, dimension_names=dims, fill_value=fill,
            compressors=[ZstdCodec(level=3, checksum=True)],
        )
        previous = []
    hashes = []
    counts = {"written_chunks": 0, "reused_chunks": 0}
    for index, start in enumerate(range(0, len(values), chunk_records)):
        block = values[start:start + chunk_records]
        checksum = digest(block)
        hashes.append(checksum)
        if index < len(previous) and checksum == previous[index]:
            counts["reused_chunks"] += 1
        else:
            array[start:start + len(block)] = block
            counts["written_chunks"] += 1
    array.attrs.clear()
    array.attrs.update({**attributes, "_archive_chunk_sha256": hashes})
    return counts


def _combined(files: list[ParsedFile], name: str) -> NDArray:
    return np.concatenate([item.arrays[name] for item in files], axis=0)


def _record(item: ParsedFile, group: str, start: int) -> dict:
    stat = item.source.path.stat()
    valid_time = item.arrays["time_gps_ns"][item.arrays["time_valid"]]
    return {
        "file_id": item.source.file_id, "path": item.source.relative_path,
        "sha256": item.sha256, "size_bytes": stat.st_size, "mtime_ns": stat.st_mtime_ns,
        "file_year": item.source.file_year, "rows": item.rows,
        "group": group, "obs_start": start, "obs_stop": start + item.rows,
        "schema_id": item.schema_id, "original_header": item.header,
        "gps_time_min_ns": int(valid_time.min()) if valid_time.size else None,
        "gps_time_max_ns": int(valid_time.max()) if valid_time.size else None,
    }


def _write_partition(
    root: zarr.Group, path: str, files: list[ParsedFile], chunk_records: int
) -> tuple[list[dict], dict[str, int]]:
    group = root.require_group(path)
    representative = files[0]
    names = set(representative.arrays)
    for obsolete in set(group.array_keys()) - names:
        del group[obsolete]
    counts = {"written_chunks": 0, "reused_chunks": 0}
    sizes = {}
    for name in sorted(names):
        values = _combined(files, name)
        dims = dimension_names(name, values)
        for dim, size in zip(dims, values.shape, strict=True):
            if dim in sizes and sizes[dim] != size:
                raise ValueError(f"Inconsistent dimension {dim} in {path}")
            sizes[dim] = size
        result = _write_array(
            group, name, values, dims,
            array_attributes(name, representative.fields), chunk_records,
        )
        for key, value in result.items():
            counts[key] += value
    group.attrs.clear()
    group.attrs.update({
        "schema_id": representative.schema_id,
        "source_variable_metadata_file_id": representative.source.file_id,
        "metadata_policy": (
            "Array source attributes come from the first file; "
            "every original header is in provenance/files"
        ),
        "partition": "Year of source filename's GPS week start; records may cross New Year",
        "record_order": "Source filenames in chronological order, then original data-row order",
        "rows": sizes["obs"],
    })
    offset = 0
    records = []
    for item in files:
        records.append(_record(item, path, offset))
        offset += item.rows
    return records, counts


def _records(root: zarr.Group) -> list[dict]:
    values = np.asarray(get_array(root, "provenance/files")[:])
    return [json.loads(str(value)) for value in values]


def _check_manifest(raw_root: Path, files: list[SourceFile], records: list[dict]) -> None:
    """Fast resume check, hashing a source again whenever its size/mtime changed."""
    if [item.relative_path for item in files] != [item["path"] for item in records]:
        raise ValueError("Source file inventory changed for an existing immutable release tag")
    for record in records:
        path = raw_root / record["path"]
        stat = path.stat()
        if (stat.st_size, stat.st_mtime_ns) != (record["size_bytes"], record["mtime_ns"]):
            with path.open("rb") as stream:
                checksum = hashlib.file_digest(stream, "sha256").hexdigest()
            if checksum != record["sha256"]:
                raise ValueError(f"Source changed for an existing immutable release tag: {path}")


def validate_snapshot(repo: icechunk.Repository, snapshot_id: str, raw_root: Path) -> dict:
    """Read committed storage and compare every source field and generated time value."""
    root = zarr.open_group(repo.readonly_session(snapshot_id=snapshot_id).store, mode="r")
    metadata: dict[str, Any] = dict(root.attrs)
    if metadata["time_conversion"]["leap_seconds_sha256"] != time_metadata()["leap_seconds_sha256"]:
        raise ValueError("Validation requires the archived leap-second table (use pinned uv.lock)")
    table = str(np.asarray(get_array(root, "provenance/leap_seconds")[:])[0])
    if hashlib.sha256(table.encode("ascii")).hexdigest() != (
        metadata["time_conversion"]["leap_seconds_sha256"]
    ):
        raise ValueError("Archived leap-second table checksum mismatch")
    records = _records(root)
    files = discover(raw_root, metadata["source_release"], metadata["satellite"])
    if [item.relative_path for item in files] != [item["path"] for item in records]:
        raise ValueError("Archive/source inventory mismatch")
    partitions: dict[str, list[dict]] = defaultdict(list)
    for record in records:
        partitions[record["group"]].append(record)
    if sorted(partitions) != sorted(metadata["data_groups"]):
        raise ValueError("Archive partition inventory mismatch")
    rows = 0
    for path, entries in sorted(partitions.items()):
        parsed = []
        offset = 0
        for entry in entries:
            item = read_source(files[entry["file_id"]])
            if item.sha256 != entry["sha256"] or item.header != entry["original_header"]:
                raise ValueError(f"Source checksum/header mismatch: {item.source.path}")
            if (entry["obs_start"], entry["obs_stop"], entry["rows"], entry["schema_id"]) != (
                offset, offset + item.rows, item.rows, item.schema_id
            ):
                raise ValueError(f"Source record mapping mismatch: {item.source.path}")
            offset += item.rows
            parsed.append(item)
        group = get_group(root, path)
        if set(group.array_keys()) != set(parsed[0].arrays):
            raise ValueError(f"Variable inventory mismatch: {path}")
        for name in sorted(parsed[0].arrays):
            expected = _combined(parsed, name)
            array = get_array(group, name)
            if (
                array.shape != expected.shape
                or array_dimensions(array) != dimension_names(name, expected)
            ):
                raise ValueError(f"Shape/dimensions mismatch: {path}/{name}")
            if expected.dtype.kind not in "USTO" and array.dtype != expected.dtype:
                raise ValueError(f"Dtype mismatch: {path}/{name}")
            for key, value in array_attributes(name, parsed[0].fields).items():
                if array.attrs.get(key) != value:
                    raise ValueError(f"Attribute mismatch: {path}/{name}/{key}")
            chunk = array.chunks[0]
            for start in range(0, len(expected), chunk):
                if not equal(expected[start:start + chunk], np.asarray(array[start:start + chunk])):
                    raise ValueError(f"Value mismatch: {path}/{name}, observation {start}")
        rows += offset
        event("validated_partition", release=root.attrs["source_release"], group=path, rows=offset)
    if rows != root.attrs["rows"]:
        raise ValueError("Archive observation total mismatch")
    return {
        "files": len(records), "rows": rows, "groups": len(partitions), "snapshot_id": snapshot_id
    }


def _publish_catalog(store_root: Path, satellite: str, repo: icechunk.Repository) -> None:
    directory = store_root / "catalog"
    directory.mkdir(exist_ok=True)
    releases = {}
    for tag in sorted(repo.list_tags()):
        snapshot = repo.lookup_tag(tag)
        root = zarr.open_group(repo.readonly_session(snapshot_id=snapshot).store, mode="r")
        releases[tag] = {
            "snapshot_id": snapshot, "source_release": root.attrs["source_release"],
            "encoding_version": root.attrs["encoding_version"],
            "rows": root.attrs["rows"], "files": root.attrs["source_file_count"],
            "data_groups": root.attrs["data_groups"],
        }
    path = directory / f"{satellite}.json"
    temporary = directory / f".{satellite}.{os.getpid()}.tmp"
    catalog = {"satellite": satellite, "releases": releases}
    temporary.write_text(json.dumps(catalog, indent=2) + "\n")
    temporary.replace(path)


def ingest_release(
    raw_root: Path,
    store_root: Path,
    satellite: str,
    release: str,
    *,
    chunk_records: int = 8192,
) -> dict:
    if chunk_records < 1:
        raise ValueError("chunk_records must be positive")
    files = discover(raw_root, release, satellite)
    store_root.mkdir(parents=True, exist_ok=True)
    # Icechunk's local filesystem backend requires a single writer per repository.
    # The lock is outside its managed storage and is released even on process failure.
    locks = store_root / ".locks"
    locks.mkdir(exist_ok=True)
    with (locks / f"{satellite}.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError(f"Another importer is writing {satellite}") from error
        return _ingest_release(raw_root, store_root, satellite, release, files, chunk_records)


def _ingest_release(
    raw_root: Path, store_root: Path, satellite: str, release: str,
    files: list[SourceFile], chunk_records: int,
) -> dict:
    storage = icechunk.local_filesystem_storage(str(store_root / satellite))
    repo = icechunk.Repository.open_or_create(storage)
    tag = f"source-{release}"
    if tag in repo.list_tags():
        snapshot_id = repo.lookup_tag(tag)
        root = zarr.open_group(repo.readonly_session(tag=tag).store, mode="r")
        if root.attrs["encoding_version"] != ENCODING_VERSION:
            raise ValueError("Existing tag has a different encoding; publish a new tag instead")
        _check_manifest(raw_root, files, _records(root))
        _publish_catalog(store_root, satellite, repo)
        result = {
            "tag": tag, "snapshot_id": snapshot_id, "rows": root.attrs["rows"], "skipped": True
        }
        event("existing_release", satellite=satellite, **result)
        return result
    base = repo.lookup_branch("main")
    branch = f"ingest-{release}"
    if branch in repo.list_branches():
        repo.reset_branch(branch, base)
    else:
        repo.create_branch(branch, base)
    session = repo.writable_session(branch)
    root = zarr.open_group(session.store, mode="a", zarr_format=3)
    records: list[dict] = []
    data_groups = []
    counts = {"written_chunks": 0, "reused_chunks": 0}
    for year, year_files in groupby(files, key=lambda item: item.file_year):
        schemas: dict[str, list[ParsedFile]] = defaultdict(list)
        for source in year_files:
            item = read_source(source)
            schemas[item.schema_id].append(item)
        for index, (_, items) in enumerate(sorted(schemas.items())):
            path = f"data/file_year_{year}/schema_{index:03d}"
            entries, partition_counts = _write_partition(root, path, items, chunk_records)
            records.extend(entries)
            data_groups.append(path)
            for key, value in partition_counts.items():
                counts[key] += value
            event("wrote_partition", satellite=satellite, release=release, group=path,
                  rows=sum(item.rows for item in items), **partition_counts)
    # Remove groups absent from this source release; old snapshots retain their contents.
    data_group = get_group(root, "data")
    for year_name, year_group in list(data_group.groups()):
        for schema_name in list(year_group.group_keys()):
            if f"data/{year_name}/{schema_name}" not in data_groups:
                del year_group[schema_name]
        if not list(year_group.group_keys()):
            del data_group[year_name]
    records.sort(key=lambda entry: entry["file_id"])
    provenance = root.require_group("provenance")
    _write_array(
        provenance, "leap_seconds",
        np.asarray([leap_second_text()], dtype=np.dtypes.StringDType()),
        ("table",), {"description": "Bundled IERS leap-second table used by Astropy"}, 1,
    )
    _write_array(
        provenance, "files",
        np.asarray(
            [json.dumps(entry, ensure_ascii=False) for entry in records],
            dtype=np.dtypes.StringDType(),
        ),
        ("source_file",), {"description": "JSON source-file records including original headers"}, 8,
    )
    root.attrs.clear()
    root.attrs.update({
        "satellite": satellite, "source_release": release, "encoding_version": ENCODING_VERSION,
        "rows": sum(entry["rows"] for entry in records), "source_file_count": len(records),
        "data_groups": sorted(data_groups), "chunk_records": chunk_records,
        "time_conversion": time_metadata(),
        "software": {
            name: version(name) for name in ("noaa-particle-data", "numpy", "zarr", "icechunk")
        },
        "input_manifest_sha256": hashlib.sha256(json.dumps(
            [(entry["path"], entry["sha256"]) for entry in records]
        ).encode()).hexdigest(),
        "record_identity": ["source_file_id", "source_row"],
        "source_fidelity": (
            "Original numeric values parsed as float64 or documented integers; "
            "original headers and exact timestamp tokens preserved"
        ),
        "chunk_statistics": counts,
    })
    snapshot_id = session.commit(f"Import {satellite} {release}, raw encoding {ENCODING_VERSION}")
    event("validating_committed_snapshot", satellite=satellite, release=release,
          snapshot_id=snapshot_id)
    result = validate_snapshot(repo, snapshot_id, raw_root)
    # Publish only after a full read-back of the committed snapshot against the source.
    repo.create_tag(tag, snapshot_id)
    repo.reset_branch("main", snapshot_id, from_snapshot_id=base)
    _publish_catalog(store_root, satellite, repo)
    result.update({"tag": tag, **counts})
    event("published_release", satellite=satellite, **result)
    return result
