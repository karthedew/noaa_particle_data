"""Audit private, executed HTML exports for credential values without displaying them."""

import argparse
import json
import re
from pathlib import Path

from deployment.common import DELEGATION, RUNTIME, load_env, reader_client, repository_path


def check_export(path, secrets):
    content = path.read_text()
    if any(value and value in content for value in secrets):
        raise ValueError(f"Credential value found in export: {path.name}")
    if re.search(r"eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", content):
        raise ValueError(f"JWT-shaped value found in export: {path.name}")
    print(f"PASS: {path.name}: {path.stat().st_size:,} bytes; no credential values or JWTs found")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=Path, nargs="+")
    parser.add_argument("--runtime", type=Path, default=RUNTIME)
    args = parser.parse_args()
    config = load_env(args.runtime / "stack.env")
    reader = load_env(args.runtime / "reader.env")
    root = json.loads((args.runtime / "root-credentials.json").read_text())[
        config.get("POLARIS_REALM", "POLARIS")]
    secrets = [config[k] for k in ("POSTGRES_PASSWORD", "RUSTFS_ACCESS_KEY", "RUSTFS_SECRET_KEY")]
    secrets.extend([reader["POLARIS_CLIENT_SECRET"], root["client-secret"]])
    api = reader_client(args.runtime)
    for name in ("native-fixture", "ns63"):
        response = api.request("GET", repository_path(config, name) + "?access-mode=read",
                               headers=DELEGATION)
        for access in response["storage-access-configs"]:
            secrets.extend(access["config"][key] for key in (
                "s3.access-key-id", "s3.secret-access-key", "s3.session-token",
            ))
    for path in args.paths:
        check_export(path, secrets)


if __name__ == "__main__":
    main()
