"""Command line entry point; source data and stores live outside the code project."""

import argparse
import json
from pathlib import Path

import icechunk

from .archive import DEFAULT_RAW_ROOT, DEFAULT_STORE_ROOT, event, ingest_release, validate_snapshot
from .source import RELEASES, discover


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("inventory", "ingest", "validate"):
        sub = commands.add_parser(command)
        sub.add_argument("--raw-root", type=Path, default=DEFAULT_RAW_ROOT)
        sub.add_argument("--store-root", type=Path, default=DEFAULT_STORE_ROOT)
        sub.add_argument(
            "--satellite", action="append", required=True, help="Repeat for multiple satellites"
        )
        sub.add_argument("--releases", nargs="+", choices=RELEASES, default=list(RELEASES))
        if command == "ingest":
            sub.add_argument("--chunk-records", type=int, default=8192)
    args = parser.parse_args()
    try:
        for satellite in args.satellite:
            for release in args.releases:
                if args.command == "inventory":
                    files = discover(args.raw_root, release, satellite)
                    print(json.dumps({
                        "satellite": satellite, "release": release, "files": len(files),
                        "source_bytes": sum(item.path.stat().st_size for item in files),
                        "first_file": files[0].relative_path, "last_file": files[-1].relative_path,
                    }))
                elif args.command == "ingest":
                    ingest_release(args.raw_root, args.store_root, satellite, release,
                                   chunk_records=args.chunk_records)
                else:
                    repo = icechunk.Repository.open(icechunk.local_filesystem_storage(
                        str(args.store_root / satellite)
                    ))
                    result = validate_snapshot(
                        repo, repo.lookup_tag(f"source-{release}"), args.raw_root
                    )
                    event("validated_release", satellite=satellite, release=release, **result)
    except (ValueError, OSError) as error:
        parser.exit(1, f"Error: {error}\n")
