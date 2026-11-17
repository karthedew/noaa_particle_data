"""Native fixture and readback verification, independent of the NOAA source reader."""

import asyncio
import itertools
import json

import icechunk
import numpy as np
import zarr

FIXTURE_MARKER = "noaa-native-s3-fixture-v1"


def refs(repo):
    return {
        "branches": {name: repo.lookup_branch(name) for name in sorted(repo.list_branches())},
        "tags": {name: repo.lookup_tag(name) for name in sorted(repo.list_tags())},
    }


def history(repo):
    tips = set(itertools.chain.from_iterable(part.values() for part in refs(repo).values()))
    return {tip: [snapshot.id for snapshot in repo.ancestry(snapshot_id=tip)] for tip in tips}


def require_managed_chunks(repo):
    # Whole-repository copying cannot make virtual external data portable.
    for snapshot in {s for chain in history(repo).values() for s in chain}:
        if repo.readonly_session(snapshot_id=snapshot).all_virtual_chunk_locations():
            raise ValueError("Source has virtual chunks; managed-object copying is insufficient")


def nodes(group):
    return {"": group, **dict(group.members(max_depth=None))}


def snapshot_nodes(repo, snapshot):
    store = repo.readonly_session(snapshot_id=snapshot).store
    # Icechunk's initial snapshot is genuinely empty: there is no Zarr root group yet.
    if asyncio.run(store.is_empty("")):
        return {}
    return nodes(zarr.open_group(store, mode="r"))


def sample_indices(shape):
    if not shape:
        return [()]
    if 0 in shape:
        return []
    # Beginning, middle and end in every axis, bounded to a few elements per read.
    return [tuple(slice(max(0, int((n - 1) * f) - 1), min(n, int((n - 1) * f) + 2))
                  for n in shape) for f in (0, 0.5, 1)]


def verify_native(source, target):
    """Compare all refs/ancestry, metadata and bounded samples of every reachable array."""
    if refs(source) != refs(target) or history(source) != history(target):
        raise ValueError("Native reference or snapshot-history mismatch")
    snapshots = {s for chain in history(source).values() for s in chain}
    arrays = 0
    for snapshot in sorted(snapshots):
        left, right = snapshot_nodes(source, snapshot), snapshot_nodes(target, snapshot)
        if left.keys() != right.keys():
            raise ValueError(f"Zarr node mismatch at snapshot {snapshot}")
        for name, node in left.items():
            other = right[name]
            # Includes shape, dtype, chunk grid, codecs, dimensions and attributes.
            metadata = json.dumps(node.metadata.to_dict(), sort_keys=True)
            if type(node) is not type(other) or metadata != json.dumps(
                other.metadata.to_dict(), sort_keys=True,
            ):
                raise ValueError(f"Zarr schema mismatch at {snapshot}:{name}")
            if isinstance(node, zarr.Array):
                arrays += 1
                for selection in sample_indices(node.shape):
                    np.testing.assert_array_equal(node[selection], other[selection])
    return {"snapshots": len(snapshots), "arrays_checked": arrays, "refs": refs(source)}


def create_fixture(storage):
    config = icechunk.RepositoryConfig.default()
    # Exercise chunk-object GETs too, rather than only inline values in manifests.
    config.inline_chunk_threshold_bytes = 0
    repo = icechunk.Repository.create(storage, config=config)
    session = repo.writable_session("main")
    group = zarr.group(store=session.store)
    group.attrs["fixture"] = FIXTURE_MARKER
    group.create_array("flux", data=np.arange(12, dtype="float32").reshape(6, 2), chunks=(3, 2))
    first = session.commit("Fixture v1: two energy channels")
    repo.create_tag("source-v1", first)
    session = repo.writable_session("main")
    group = zarr.open_group(store=session.store, mode="a")
    # Deliberate schema change: a third channel plus a new quality array.
    del group["flux"]
    group.create_array("flux", data=np.arange(18, dtype="float32").reshape(6, 3), chunks=(3, 3))
    group.create_array("quality", data=np.array([0, 1, 0, 0, 1, 0], dtype="uint8"), chunks=(3,))
    second = session.commit("Fixture v2: third energy channel and quality")
    repo.create_tag("source-v2", second)
    verify_fixture(repo)
    return repo


def verify_fixture(repo):
    if repo.list_tags() != {"source-v1", "source-v2"} or repo.list_branches() != {"main"}:
        raise ValueError("Existing fixture refs differ; refusing to reinitialize")
    if repo.lookup_branch("main") != repo.lookup_tag("source-v2"):
        raise ValueError("Fixture main branch changed")
    if [s.id for s in repo.ancestry(tag="source-v2")][1] != repo.lookup_tag("source-v1"):
        raise ValueError("Fixture commit ancestry differs")
    for tag, channels in (("source-v1", 2), ("source-v2", 3)):
        group = zarr.open_group(repo.readonly_session(tag=tag).store, mode="r")
        if dict(group.attrs) != {"fixture": FIXTURE_MARKER}:
            raise ValueError("Not the managed native fixture")
        expected_names = {"flux"} if channels == 2 else {"flux", "quality"}
        if set(group.array_keys()) != expected_names or list(group.group_keys()):
            raise ValueError("Fixture schema differs")
        flux = group["flux"]
        if not isinstance(flux, zarr.Array):
            raise ValueError("Fixture flux is not an array")
        if flux.dtype != np.dtype("float32") or flux.chunks != (3, channels):
            raise ValueError("Fixture flux schema differs")
        np.testing.assert_array_equal(flux[:], np.arange(6 * channels).reshape(6, channels))
        if channels == 3:
            quality = group["quality"]
            if not isinstance(quality, zarr.Array) or quality.dtype != np.dtype("uint8"):
                raise ValueError("Fixture quality schema differs")
            np.testing.assert_array_equal(quality[:], [0, 1, 0, 0, 1, 0])
