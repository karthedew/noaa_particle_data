"""Explicit host-directory and dev-secret initialization. Run via sudo, once."""

import argparse
import json
import os
import secrets
from pathlib import Path

from deployment.common import env_text, load_env, private_write


def directory(path, uid, gid, mode):
    if path.is_symlink():
        raise ValueError(f"Refusing symlink: {path}")
    if path.exists():
        stat = path.stat()
        actual = (stat.st_uid, stat.st_gid, stat.st_mode & 0o777)
        if not path.is_dir() or actual != (uid, gid, mode):
            raise ValueError(f"Existing directory ownership/mode mismatch: {path}")
    else:
        path.mkdir(mode=mode)
        os.chown(path, uid, gid)
        os.chmod(path, mode)


def initialize(root, uid, gid, public_s3, polaris_url, bind_address):
    # Never recursively chown existing object-store or database contents.
    root = root.absolute()
    if root.is_relative_to(Path(__file__).resolve().parents[1]):
        raise ValueError("Runtime state must be outside the source checkout")
    if not root.parent.is_dir():
        raise ValueError("The host data parent must already exist")
    directory(root, uid, gid, 0o755)
    directory(root / "runtime", uid, gid, 0o700)
    directory(root / "object-store", uid, gid, 0o755)
    directory(root / "polaris", uid, gid, 0o755)
    directory(root / "object-store/rustfs", 10001, 10001, 0o750)
    directory(root / "polaris/postgres", 999, 999, 0o700)
    runtime = root / "runtime"
    settings = {
        "DATALAKE_ROOT": str(root), "S3_PUBLIC_ENDPOINT": public_s3,
        "S3_ENDPOINT": public_s3, "S3_INTERNAL_ENDPOINT": "http://rustfs:9000",
        "S3_REGION": "us-east-1", "S3_BUCKET": "catalog-data", "CATALOG": "noaa",
        "NAMESPACE": "gps/particle", "POLARIS_URL": polaris_url, "BIND_ADDRESS": bind_address,
        "POLARIS_SERVER_IMAGE": "noaa/polaris:icechunk-local",
        "POLARIS_ADMIN_IMAGE": "noaa/polaris-admin-tool:icechunk-local",
    }
    env_path, root_path = runtime / "stack.env", runtime / "root-credentials.json"
    if env_path.exists() != root_path.exists():
        raise ValueError("Partial runtime initialization; inspect existing files before recovery")
    if env_path.exists():
        current = load_env(env_path)
        if any(current.get(k) != v for k, v in settings.items()):
            raise ValueError("Existing setup configuration differs; secrets were preserved")
    else:
        settings.update(POSTGRES_PASSWORD=secrets.token_hex(32),
                        RUSTFS_ACCESS_KEY="noaa" + secrets.token_hex(10),
                        RUSTFS_SECRET_KEY=secrets.token_hex(32))
        private_write(env_path, env_text(settings))
        private_write(root_path, json.dumps({"POLARIS": {
            "client-id": "root", "client-secret": secrets.token_hex(32),
        }}) + "\n", mode=0o640)
    os.chown(env_path, uid, gid)
    # Admin image runs as 10000:10001 and needs this one bind-mounted file.
    os.chown(root_path, uid, 10001)
    os.chmod(env_path, 0o600)
    os.chmod(root_path, 0o640)
    private_write(runtime / ".gitignore", "*\n")
    os.chown(runtime / ".gitignore", uid, gid)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("/data1/datalake"))
    parser.add_argument("--uid", type=int, default=int(os.environ.get("SUDO_UID", os.getuid())))
    parser.add_argument("--gid", type=int, default=int(os.environ.get("SUDO_GID", os.getgid())))
    parser.add_argument("--public-s3", default="http://localhost:9000")
    parser.add_argument("--polaris-url", default="http://localhost:8181")
    parser.add_argument("--bind-address", default="127.0.0.1")
    args = parser.parse_args()
    if os.geteuid() != 0:
        parser.error("Use sudo so pinned container UID/GID ownership can be set")
    initialize(args.root, args.uid, args.gid, args.public_s3, args.polaris_url, args.bind_address)
    print(f"Runtime initialized at {args.root / 'runtime'}; secret values are not displayed.")


if __name__ == "__main__":
    main()
