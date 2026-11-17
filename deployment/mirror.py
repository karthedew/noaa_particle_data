"""Copy the entire ns63 native repository through S3, with byte and native verification."""

import argparse
import fcntl
import hashlib
import json
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import icechunk

from deployment.common import (
    RUNTIME,
    admin_storage,
    load_env,
    location,
    private_write,
    s3_client,
    s3_location,
)
from deployment.native import refs, require_managed_chunks, verify_native

SOURCE = Path("/data1/noaa/gps_energetic_particle_data/icechunk/ns63")


def digest(stream):
    result = hashlib.sha256()
    for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
        result.update(block)
    return result.hexdigest()


def inventory(source):
    if source.is_symlink() or not (source / "repo").is_file():
        raise ValueError("Expected the actual native Icechunk 2.x root containing 'repo'")
    result = {}
    for path in sorted(source.rglob("*")):
        if path.is_symlink():
            raise ValueError("Symlinks are not supported in a managed repository")
        if path.is_dir():
            continue
        if not path.is_file():
            raise ValueError("Non-regular file in source repository")
        before = path.stat()
        with path.open("rb") as stream:
            checksum = digest(stream)
        after = path.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError("Source changed while inventorying; stop all writers")
        result[path.relative_to(source).as_posix()] = {"size": after.st_size, "sha256": checksum}
    return result


def manifest(source, uri, files):
    return {"format": "noaa-icechunk-exact-mirror-v1", "source": str(source.resolve()),
            "target": uri, "files": files}


def target_objects(s3, bucket, prefix):
    return {obj["Key"][len(prefix):]: obj["Size"]
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
            for obj in page.get("Contents", [])}


def get_manifest(s3, bucket, key):
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
    except Exception as error:
        code = getattr(error, "response", {}).get("Error", {}).get("Code")
        if code in ("NoSuchKey", "404"):
            return None
        raise
    with response["Body"] as stream:
        return json.load(stream)


def verify_object(s3, bucket, key, expected):
    response = s3.get_object(Bucket=bucket, Key=key)
    with response["Body"] as stream:
        if response["ContentLength"] != expected["size"] or digest(stream) != expected["sha256"]:
            raise ValueError(f"Object differs; refusing overwrite: {key}")


def copy_objects(s3, source, uri, files, *, verify_only=False):
    bucket, prefix = s3_location(uri)
    # Ownership is outside the native root: every key INSIDE the root remains exact.
    marker = f"noaa/_deployment/mirrors/{hashlib.sha256(uri.encode()).hexdigest()}.json"
    expected = manifest(source, uri, files)
    existing = target_objects(s3, bucket, prefix)
    previous = get_manifest(s3, bucket, marker)
    if previous is None:
        if existing or verify_only:
            raise ValueError("Target has no matching mirror manifest; refusing to adopt")
        s3.put_object(Bucket=bucket, Key=marker, Body=json.dumps(expected, sort_keys=True).encode(),
                      ContentType="application/json", IfNoneMatch="*")
    elif previous != expected:
        raise ValueError("Target belongs to a different source/inventory; use a fresh prefix")
    if existing.keys() - files.keys():
        raise ValueError("Unexpected objects in target; refusing to overwrite/delete")
    # Verify existing objects BEFORE uploading anything. Same-manifest copies can resume.
    for key in sorted(existing):
        verify_object(s3, bucket, prefix + key, files[key])
    missing = files.keys() - existing.keys()
    if missing and verify_only:
        raise ValueError("Target copy is incomplete")
    # Publish the repository descriptor last, after the chunks, snapshots and overwritten history.
    for key in sorted(missing, key=lambda k: (k == "repo", k)):
        path = source / key
        with path.open("rb") as stream:
            if digest(stream) != files[key]["sha256"]:
                raise ValueError("Source changed since inventory")
        # Managed multipart uploads keep memory bounded even for large native objects.
        s3.upload_file(str(path), bucket, prefix + key)
        verify_object(s3, bucket, prefix + key, files[key])
    if target_objects(s3, bucket, prefix) != {k: v["size"] for k, v in files.items()}:
        raise ValueError("Target object inventory differs after copy")


@contextmanager
def source_lock(source):
    # Same lock used by the NOAA importer, opened read-only: no source files are created/changed.
    path = source.parent / ".locks" / f"{source.name}.lock"
    with path.open("rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("Importer is writing the source; stop it before mirroring") from None
        yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, default=RUNTIME)
    parser.add_argument("--source", type=Path, default=SOURCE)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--copy", action="store_true", help="Explicitly upload missing objects")
    mode.add_argument("--verify-only", action="store_true", help="Verify S3 and native readback")
    args = parser.parse_args()
    config = load_env(args.runtime / "stack.env")
    uri = location(config, "ns63")
    with source_lock(args.source):
        source = icechunk.Repository.open(icechunk.local_filesystem_storage(str(args.source)))
        require_managed_chunks(source)
        files = inventory(args.source)
        size = sum(f["size"] for f in files.values())
        print(f"Source inventory: {len(files)} objects, {size:,} bytes")
        print(f"Target: {uri}; native refs: {json.dumps(refs(source))}")
        if not (args.copy or args.verify_only):
            print("Plan only. Pass --copy to upload, or --verify-only to check an existing mirror.")
            return
        copy_objects(s3_client(config), args.source, uri, files, verify_only=args.verify_only)
        target = icechunk.Repository.open(admin_storage(config, uri))
        report = verify_native(source, target)
        if inventory(args.source) != files:
            raise ValueError("Source changed during verification; target is not a verified mirror")
        report.update(objects=len(files), bytes=size, target=uri,
                      checked_at=datetime.now(UTC).isoformat(), verify_only=args.verify_only)
        private_write(args.runtime / "mirror-ns63.json", json.dumps(report, indent=2) + "\n")
        print(f"Verified exact bytes and native history/schema/samples: {json.dumps(report)}")


if __name__ == "__main__":
    main()
