"""Lazy xarray access pinned to an immutable source-release snapshot."""

import json
from collections import defaultdict
from pathlib import Path
from typing import cast

import icechunk
import numpy as np
import xarray as xr
import zarr


def _session(store_root: str | Path, satellite: str, release: str) -> icechunk.Session:
    storage = icechunk.local_filesystem_storage(str(Path(store_root) / satellite))
    repo = icechunk.Repository.open(storage)
    return repo.readonly_session(tag=f"source-{release}")


def _dataset(session: icechunk.Session, path: str) -> xr.Dataset:
    return xr.open_zarr(
        session.store, group=path, chunks=None, consolidated=False,
        mask_and_scale=False, decode_times=False, decode_timedelta=False,
    ).set_coords(["time_gps_ns", "time_utc_iso", "time_valid"])


def open_release(store_root: str | Path, satellite: str, release: str) -> dict[str, xr.Dataset]:
    """Return source-faithful datasets keyed by partition path.

    Arrays load on selection/access. Native sentinel values and int64 GPS timestamps
    are preserved. Callers can explicitly mask source fill values for analysis.
    """
    session = _session(store_root, satellite, release)
    root = zarr.open_group(session.store, mode="r")
    return {
        path: _dataset(session, path)
        for path in cast(list[str], root.attrs["data_groups"])
    }


def open_time_window(
    store_root: str | Path,
    satellite: str,
    release: str,
    start_gps_ns: int,
    stop_gps_ns: int,
    *,
    max_observations: int = 10_000,
) -> dict[str, xr.Dataset]:
    """Select an inclusive GPS window, retaining each schema and duplicate timestamp.

    Source-file time bounds in provenance prune unrelated files. Only GPS ticks and
    validity flags in candidate files are scanned, in bounded blocks. Returned
    particle arrays remain lazy: select variables/channels before calling .load().
    No assumption is made about timestamp ordering or schema ordinals across tags.

    The observation limit applies across all matching partitions; exceeding it
    raises ValueError rather than silently truncating a scientific comparison.
    """
    if start_gps_ns > stop_gps_ns:
        raise ValueError("start_gps_ns must be <= stop_gps_ns")
    if max_observations < 1:
        raise ValueError("max_observations must be positive")
    session = _session(store_root, satellite, release)
    root = zarr.open_group(session.store, mode="r")
    files = cast(zarr.Array, root["provenance/files"])
    ranges: dict[str, list[tuple[int, int]]] = defaultdict(list)
    # Read the metadata table in its own chunks; original headers can be large.
    for offset in range(0, files.shape[0], files.chunks[0]):
        for value in np.asarray(files[offset:offset + files.chunks[0]]):
            entry = json.loads(str(value))
            first, last = entry["gps_time_min_ns"], entry["gps_time_max_ns"]
            if (
                first is not None and last is not None
                and first <= stop_gps_ns and last >= start_gps_ns
            ):
                ranges[entry["group"]].append((entry["obs_start"], entry["obs_stop"]))
    result = {}
    total = 0
    for path, intervals in sorted(ranges.items()):
        ds = _dataset(session, path)
        block_size = ds.time_gps_ns.encoding["chunks"][0]
        selections = []
        for first, last in sorted(intervals):
            for offset in range(first, last, block_size):
                block = slice(offset, min(offset + block_size, last))
                gps = ds.time_gps_ns.isel(obs=block).values
                valid = ds.time_valid.isel(obs=block).values
                indices = np.flatnonzero(valid & (gps >= start_gps_ns) & (gps <= stop_gps_ns))
                total += indices.size
                if total > max_observations:
                    raise ValueError(
                        f"Time window exceeds {max_observations:,} observations in {release}; "
                        "choose a narrower reference sample."
                    )
                if indices.size:
                    selections.append(indices + offset)
        if selections:
            result[path] = ds.isel(obs=np.concatenate(selections))
    return result
