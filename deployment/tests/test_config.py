import json
import os
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from deployment import setup
from deployment.common import access_config, env_text, load_env, private_write, s3_location


def test_private_env_roundtrip_and_secret_permissions(tmp_path):
    path = tmp_path / "stack.env"
    private_write(path, env_text({"SECRET": "abc$xyz!", "URL": "http://localhost:9000"}))
    assert load_env(path) == {"SECRET": "abc$xyz!", "URL": "http://localhost:9000"}
    assert path.stat().st_mode & 0o777 == 0o600


def test_setup_is_idempotent_and_detects_configuration_drift(tmp_path, monkeypatch):
    # Exercise setup in a temporary tree without root or production UID chowns.
    monkeypatch.setattr(setup, "directory",
                        lambda path, uid, gid, mode: path.mkdir(mode=mode, exist_ok=True))
    monkeypatch.setattr(setup.os, "chown", lambda *args: None)
    root = tmp_path / "datalake"
    args = (root, os.getuid(), os.getgid(), "http://localhost:9000", "http://localhost:8181")
    setup.initialize(*args, "127.0.0.1")
    first = (root / "runtime/stack.env").read_bytes()
    setup.initialize(*args, "127.0.0.1")
    assert (root / "runtime/stack.env").read_bytes() == first
    assert (root / "runtime/root-credentials.json").stat().st_mode & 0o777 == 0o640
    with pytest.raises(ValueError, match="configuration differs"):
        setup.initialize(*args, "0.0.0.0")
    assert (root / "runtime/stack.env").read_bytes() == first


def test_directory_ownership_mismatch_is_not_repaired(tmp_path):
    path = tmp_path / "existing"
    path.mkdir(mode=0o700)
    with pytest.raises(ValueError, match="ownership/mode mismatch"):
        setup.directory(path, os.getuid(), os.getgid(), 0o755)
    assert path.stat().st_mode & 0o777 == 0o700


@pytest.mark.parametrize("uri", ["s3://bucket/", "file:///tmp/repo", "s3://b/a/../x/"])
def test_repository_requires_dedicated_s3_prefix(uri):
    with pytest.raises(ValueError):
        s3_location(uri)


def test_sts_configuration_requires_token_expiration_and_exact_prefix():
    uri = "s3://catalog-data/noaa/gps/ns63/"
    config = {
        "s3.access-key-id": "test", "s3.secret-access-key": "test",
        "s3.session-token": "test", "s3.endpoint": "http://localhost:9000",
        "s3.path-style-access": "true", "client.region": "us-east-1",
        "s3.session-token-expires-at-ms": str(int((time.time() + 3600) * 1000)),
    }
    response = {"storage-access-configs": [{"prefix": uri, "config": config}]}
    assert access_config(response, uri) is config
    with pytest.raises(ValueError, match="repository root"):
        access_config(response, uri + "elsewhere/")
    config["s3.session-token"] = ""
    with pytest.raises(ValueError, match="s3.session-token"):
        access_config(response, uri)
    config["s3.session-token"] = "test"
    config["s3.session-token-expires-at-ms"] = "1"
    with pytest.raises(ValueError, match="expired"):
        access_config(response, uri)


@pytest.mark.skipif(not shutil.which("docker"), reason="Docker Compose CLI not installed")
def test_compose_syntax_without_starting_services():
    compose = Path(__file__).resolve().parents[1] / "compose.yml"
    env = {**os.environ, "POSTGRES_PASSWORD": "syntax-only", "RUSTFS_ACCESS_KEY": "syntax-only",
           "RUSTFS_SECRET_KEY": "syntax-only"}
    subprocess.run(["docker", "compose", "--env-file", "/dev/null", "-f", str(compose),
                    "config", "--quiet"], env=env, check=True, capture_output=True)


@pytest.mark.skipif(not shutil.which("docker"), reason="Docker Compose CLI not installed")
@pytest.mark.parametrize("overrides,expected", [
    ({}, ("900", "60")),
    ({"POLARIS_STORAGE_CREDENTIAL_DURATION_SECONDS": "1800",
      "POLARIS_STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS": "120"}, ("1800", "120")),
])
def test_compose_credential_lifetime_defaults_and_overrides(overrides, expected):
    compose = Path(__file__).resolve().parents[1] / "compose.yml"
    env = {k: v for k, v in os.environ.items() if not k.startswith("POLARIS_STORAGE_CREDENTIAL_")}
    env.update(POSTGRES_PASSWORD="syntax-only", RUSTFS_ACCESS_KEY="syntax-only",
               RUSTFS_SECRET_KEY="syntax-only", **overrides)
    result = subprocess.run(
        ["docker", "compose", "--env-file", "/dev/null", "-f", str(compose),
         "config", "--format", "json"], env=env, check=True, capture_output=True, text=True,
    )
    settings = json.loads(result.stdout)["services"]["polaris"]["environment"]
    assert settings['polaris.features."STORAGE_CREDENTIAL_DURATION_SECONDS"'] == expected[0]
    assert settings['polaris.features."STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS"'] == expected[1]
