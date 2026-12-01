import json
import pickle
import threading
import time
from dataclasses import replace
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

import icechunk
import numpy as np
import pytest
import zarr

from noaa_particle_data.integrations import (
    IcechunkSource,
    PolarisConfig,
    PolarisError,
    PolarisProvider,
    RepositoryDescriptor,
)
from noaa_particle_data.integrations.polaris import DELEGATION_HEADER, S3CredentialProvider


@pytest.fixture
def catalog_server(monkeypatch):
    """Exercise real stdlib HTTP against a FILE/S3-shaped catalog, without Polaris."""
    for name in ("POLARIS_TOKEN", "POLARIS_CLIENT_ID", "POLARIS_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("POLARIS_CLIENT_ID", "test-client")
    monkeypatch.setenv("POLARIS_CLIENT_SECRET", "oauth-secret-never-serialize")
    state: dict[str, Any] = {
        "requests": [], "tokens": 0, "vends": 0, "location": "s3://bucket/repo/",
        "expires_ms": int((time.time() + 3600) * 1000), "status": 200,
        "refresh": "polaris/v1/cat/namespaces/climate%1Fgps/icechunk-repositories/ns63/credentials"
                   "?access-mode=read",
    }

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def send_json(self, value, status=200):
            body = json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
            state["requests"].append((self.path, dict(self.headers), form))
            state["tokens"] += 1
            self.send_json({"access_token": f"bearer-secret-{state['tokens']}",
                            "expires_in": state.get("token_lifetime", 3600),
                            "token_type": "Bearer"})

        def do_GET(self):
            state["requests"].append((self.path, dict(self.headers), None))
            if state["status"] != 200:
                self.send_json({"error": "server-might-echo-a-secret"}, state["status"])
                return
            if state.pop("reject_once", False):
                self.send_json({}, 401)
                return
            parsed = urlsplit(self.path)
            if parsed.path.endswith("icechunk-repositories"):
                second = "pageToken" in parse_qs(parsed.query)
                self.send_json({"identifiers": [{"namespace": ["climate", "gps"],
                                                  "name": "ns64" if second else "ns63"}],
                                "next-page-token": None if second else "more + /"})
                return
            config = {
                "s3.access-key-id": f"vended-key-{state['vends']}",
                "s3.secret-access-key": "vended-secret-never-serialize",
                "s3.session-token": "session-secret-never-serialize",
                "s3.session-token-expires-at-ms": str(state["expires_ms"]),
                "client.region": "us-east-1", "s3.endpoint": "http://localhost:9000",
                "s3.path-style-access": "true",
                "client.refresh-credentials-endpoint": state["refresh"],
            }
            configs = [] if state["location"].startswith("file:") else [
                {"prefix": state.get("prefix", state["location"]), "config": config},
            ]
            if state.get("empty_configs"):
                configs = []
            body: dict[str, Any] = {"storage-access-configs": configs}
            if parsed.path.endswith("/credentials"):
                state["vends"] += 1
            else:
                body["repository"] = {"name": "ns63", "location": state["location"],
                                      "properties": {"owner": "science"}}
            self.send_json(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    config = PolarisConfig(f"http://127.0.0.1:{server.server_port}/api/catalog",
                           "test-realm", "cat", ("climate", "gps"))
    try:
        yield state, PolarisProvider(config)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_auth_list_pagination_and_repository_wire_contract(catalog_server):
    state, provider = catalog_server
    assert provider.list_repositories(page_size=1) == ["ns63", "ns64"]
    descriptor = provider.resolve_repository("ns63")
    assert state["tokens"] == 1
    assert descriptor.properties == {"owner": "science"}
    assert descriptor.s3.force_path_style
    assert descriptor.s3.region == "us-east-1"
    assert descriptor.credentials_url.startswith(provider.config.catalog_base_url + "/polaris/v1/")
    assert state["requests"][0][0] == "/api/catalog/v1/oauth/tokens"
    assert state["requests"][0][2] == {
        "grant_type": ["client_credentials"], "client_id": ["test-client"],
        "client_secret": ["oauth-secret-never-serialize"], "scope": ["PRINCIPAL_ROLE:ALL"],
    }
    path, headers, _ = state["requests"][-1]
    assert path == ("/api/catalog/polaris/v1/cat/namespaces/climate%1Fgps/"
                    "icechunk-repositories/ns63?access-mode=read")
    lower = {key.lower(): value for key, value in headers.items()}
    assert lower[DELEGATION_HEADER.lower()] == "vended-credentials"
    assert lower["polaris-realm"] == "test-realm"
    assert lower["authorization"] == "Bearer bearer-secret-1"
    assert parse_qs(urlsplit(state["requests"][2][0]).query)["pageToken"] == ["more + /"]


def test_callback_refreshes_runtime_auth_and_never_serializes_secrets(catalog_server, monkeypatch):
    state, provider = catalog_server
    descriptor = provider.resolve_repository("ns63")
    callback = S3CredentialProvider(descriptor)
    for value in (provider, descriptor, callback):
        serialized = pickle.dumps(value)
        assert b"bearer-secret-" not in serialized
        assert b"never-serialize" not in serialized
        assert "never-serialize" not in repr(value)
    callback = pickle.loads(pickle.dumps(callback))
    first = callback()
    assert first.expires_after == datetime.fromtimestamp(state["expires_ms"] / 1000, UTC)
    assert first.access_key_id == "vended-key-0"
    monkeypatch.setenv("POLARIS_TOKEN", "rotated-runtime-token")
    second = callback()
    assert second.access_key_id == "vended-key-1"
    assert state["requests"][-1][1]["Authorization"] == "Bearer rotated-runtime-token"
    assert state["tokens"] == 2
    assert state["vends"] == 2


def test_native_storage_receives_callback_not_static_credentials(catalog_server, monkeypatch):
    _, provider = catalog_server
    descriptor = provider.resolve_repository("ns63")
    arguments = {}
    native_storage = icechunk.s3_storage

    def capture(**kwargs):
        arguments.update(kwargs)
        return native_storage(**kwargs)

    monkeypatch.setattr(icechunk, "s3_storage", capture)
    monkeypatch.setattr(icechunk.Repository, "open", lambda storage: storage)
    storage = descriptor.open_repository()
    assert isinstance(storage, icechunk.Storage)
    assert arguments["bucket"] == "bucket"
    assert arguments["prefix"] == "repo"
    assert arguments["allow_http"] is True
    assert arguments["force_path_style"] is True
    assert arguments["endpoint_url"] == "http://localhost:9000"
    assert isinstance(arguments["get_credentials"], S3CredentialProvider)
    assert arguments["scatter_initial_credentials"] is False
    assert "access_key_id" not in arguments


def test_refresh_rejects_expired_credentials_and_replaced_repository(catalog_server):
    state, provider = catalog_server
    descriptor = provider.resolve_repository("ns63")
    state["expires_ms"] = int((time.time() - 1) * 1000)
    with pytest.raises(PolarisError, match="expired"):
        provider.load_credentials(descriptor)
    state["location"] = "s3://bucket/replacement/"
    with pytest.raises(PolarisError, match="repository root"):
        provider.load_credentials(descriptor)


def test_no_fallback_to_ambient_s3_credentials(catalog_server):
    state, provider = catalog_server
    state["empty_configs"] = True
    with pytest.raises(PolarisError, match="vended configuration"):
        provider.resolve_repository("ns63")


def test_token_expiry_401_retry_and_error_redaction(catalog_server):
    state, provider = catalog_server
    state["token_lifetime"] = 0
    provider.resolve_repository("ns63")
    provider.resolve_repository("ns63")
    assert state["tokens"] == 2
    state["reject_once"] = True
    provider.resolve_repository("ns63")
    assert state["tokens"] == 4
    state["status"] = 403
    with pytest.raises(PolarisError) as error:
        provider.resolve_repository("ns63")
    assert error.value.status == 403
    assert "secret" not in str(error.value)
    assert state["tokens"] == 5  # No 403 retry.


def test_file_resolution_reads_native_repository(catalog_server, tmp_path):
    state, provider = catalog_server
    direct = RepositoryDescriptor.local(tmp_path / "repository with spaces")
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(
        str(tmp_path / "repository with spaces")))
    session = repo.writable_session("main")
    group = zarr.group(session.store)
    group.create_array("ticks", data=np.array([2**60 + 1, 2**60 + 2], dtype="int64"),
                       dimension_names=("time",), chunks=(1,))
    snapshot = session.commit("fixture")
    state["location"] = direct.location
    descriptor = provider.resolve_repository("ns63")
    source = IcechunkSource.pin(descriptor, group="/")
    assert source.snapshot_id == snapshot
    plan = source.plan()
    assert [batch["ticks"].tolist() for part in plan.partitions()
            for batch in plan.numpy_batches(part)] == [[2**60 + 1], [2**60 + 2]]
    assert state["vends"] == 0


@pytest.mark.parametrize("endpoint", [
    "https://another-host/api/catalog/polaris/v1/credentials",
    "../management/credentials", "/polaris/v1/credentials",
    "polaris/v1/credentials?access-mode=read-write",
    "polaris/v1/credentials?token=secret",
])
def test_refresh_url_cannot_escape_base_or_change_access(catalog_server, endpoint):
    _, provider = catalog_server
    with pytest.raises(ValueError):
        provider.config.refresh_url(endpoint)


def test_config_url_encoding_and_secret_rejection(catalog_server):
    _, provider = catalog_server
    config = replace(provider.config, catalog="cat/a", namespace=("nested.name", "space here"))
    assert "cat%2Fa/namespaces/nested.name%1Fspace%20here/" in config.repositories_url
    assert config.repository_url("repo/a b").endswith("repo%2Fa%20b")
    with pytest.raises(ValueError, match="without credentials"):
        replace(config, catalog_base_url="https://user:secret@example.org/api/catalog")
    with pytest.raises(ValueError, match="environment variable names"):
        replace(config, client_secret_env="literal:secret")
    with pytest.raises(ValueError, match="absolute local"):
        RepositoryDescriptor("file://other-host/repository")
