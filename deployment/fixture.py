"""Explicitly initialize or verify the small native S3 Icechunk fixture."""

import argparse
from pathlib import Path

import icechunk

from deployment.common import RUNTIME, admin_storage, load_env, location, s3_client, s3_location
from deployment.native import create_fixture, verify_fixture


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, default=RUNTIME)
    parser.add_argument("--initialize", action="store_true", help="Allow creating an empty fixture")
    args = parser.parse_args()
    config = load_env(args.runtime / "stack.env")
    uri = location(config, "native-fixture")
    storage = admin_storage(config, uri)
    if icechunk.Repository.exists(storage):
        verify_fixture(icechunk.Repository.open(storage))
    elif args.initialize:
        bucket, prefix = s3_location(uri)
        objects = s3_client(config).list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
        if objects.get("KeyCount", 0):
            raise ValueError("Fixture prefix is nonempty; refusing to overwrite existing data")
        create_fixture(storage)
    else:
        parser.error("Fixture is absent. Explicitly pass --initialize to create native S3 data")
    print("Native S3 fixture verified: two data commits, two tags, and a schema change.")


if __name__ == "__main__":
    main()
