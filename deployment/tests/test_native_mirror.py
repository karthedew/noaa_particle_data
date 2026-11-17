import io
from pathlib import Path

import icechunk
import pytest
import zarr

from deployment.mirror import copy_objects, inventory, source_lock
from deployment.native import create_fixture, require_managed_chunks, verify_fixture, verify_native

URI = "s3://catalog-data/noaa/gps/ns63/"
PREFIX = "noaa/gps/ns63/"


class MissingObject(Exception):
    response = {"Error": {"Code": "NoSuchKey"}}


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.uploads = []

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, Bucket, Prefix):
        # One item per page exercises pagination.
        for key, value in self.objects.items():
            if key.startswith(Prefix):
                yield {"Contents": [{"Key": key, "Size": len(value)}]}

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise MissingObject()
        return {"Body": io.BytesIO(self.objects[Key]), "ContentLength": len(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType, IfNoneMatch):
        assert IfNoneMatch == "*" and Key not in self.objects
        self.objects[Key] = Body

    def upload_file(self, path, bucket, key):
        self.uploads.append(key)
        self.objects[key] = Path(path).read_bytes()


@pytest.fixture
def source(tmp_path):
    root = tmp_path / "source"
    repo = create_fixture(icechunk.local_filesystem_storage(str(root)))
    return root, repo


def test_exact_mirror_preserves_native_refs_history_and_schema(source, tmp_path):
    root, repo = source
    require_managed_chunks(repo)
    before = inventory(root)
    assert any(key.startswith("chunks/") for key in before)
    s3 = MemoryS3()
    copy_objects(s3, root, URI, before)
    assert s3.uploads[-1] == PREFIX + "repo"
    count = len(s3.uploads)
    copy_objects(s3, root, URI, before)
    copy_objects(s3, root, URI, before, verify_only=True)
    assert len(s3.uploads) == count
    assert inventory(root) == before
    target = tmp_path / "target"
    for key, data in s3.objects.items():
        if key.startswith(PREFIX):
            path = target / key.removeprefix(PREFIX)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
    native = icechunk.Repository.open(icechunk.local_filesystem_storage(str(target)))
    verify_fixture(native)
    report = verify_native(repo, native)
    assert report["snapshots"] == 3  # initial native snapshot + two data commits
    assert report["arrays_checked"] == 3


def test_mirror_rejects_unrelated_prefix_without_writing(source):
    root, _ = source
    s3 = MemoryS3()
    s3.objects[PREFIX + "unrelated"] = b"valuable"
    with pytest.raises(ValueError, match="no matching mirror"):
        copy_objects(s3, root, URI, inventory(root))
    assert s3.objects == {PREFIX + "unrelated": b"valuable"}


def test_same_manifest_copy_resumes_but_never_overwrites_different_bytes(source):
    root, _ = source
    files, s3 = inventory(root), MemoryS3()
    copy_objects(s3, root, URI, files)
    removed = next(k for k in s3.objects if k.startswith(PREFIX) and k != PREFIX + "repo")
    del s3.objects[removed]
    with pytest.raises(ValueError, match="incomplete"):
        copy_objects(s3, root, URI, files, verify_only=True)
    copy_objects(s3, root, URI, files)
    s3.objects[removed] = b"corrupted"
    count = len(s3.uploads)
    with pytest.raises(ValueError, match="refusing overwrite"):
        copy_objects(s3, root, URI, files)
    assert len(s3.uploads) == count


def test_changed_source_manifest_is_rejected(source):
    root, _ = source
    s3 = MemoryS3()
    copy_objects(s3, root, URI, inventory(root))
    (root / "unexpected-new-object").write_bytes(b"new")
    with pytest.raises(ValueError, match="different source/inventory"):
        copy_objects(s3, root, URI, inventory(root))


def test_symlink_source_rejected(source, tmp_path):
    root, _ = source
    (root / "link").symlink_to(tmp_path)
    with pytest.raises(ValueError, match="Symlinks"):
        inventory(root)


def test_read_only_source_lock_conflicts_with_importer(source):
    import fcntl

    root, _ = source
    locks = root.parent / ".locks"
    locks.mkdir()
    path = locks / "source.lock"
    path.touch()
    with path.open("rb") as writer:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ValueError, match="Importer is writing"), source_lock(root):
            pytest.fail("Lock should have failed")
    with source_lock(root):
        assert path.read_bytes() == b""


def test_fixture_verification_rejects_changed_history(source):
    _, repo = source
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a").attrs["other"] = True
    session.commit("unrelated change")
    with pytest.raises(ValueError, match="branch changed"):
        verify_fixture(repo)
