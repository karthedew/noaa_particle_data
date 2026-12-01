"""Small shared HTTP/config helpers. No service startup or filesystem initialization."""

import hashlib
import json
import os
import re
import shlex
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import ClassVar
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

RUNTIME = Path(os.environ.get("NOAA_DEPLOYMENT_RUNTIME", "/data1/datalake/runtime"))
SIDECARS = Path("/data1/noaa/gps_energetic_particle_data/icechunk/catalog")
OWNER = {"managed-by": "noaa-local-pilot"}
DELEGATION = {"Polaris-Icechunk-Repository-Access-Delegation": "vended-credentials"}


def load_env(path):
    result = {}
    for line in Path(path).read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        key, value = line.split("=", 1)
        parts = shlex.split(value)
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", key) or len(parts) != 1:
            raise ValueError("Invalid runtime env file")
        result[key] = parts[0]
    return result


def env_text(values):
    # Single quotes are accepted by both shell and Compose dotenv, without interpolation.
    if any("'" in str(v) or "\n" in str(v) for v in values.values()):
        raise ValueError("Configuration values must not contain quotes or newlines")
    return "".join(f"{k}='{v}'\n" for k, v in values.items())


def private_write(path, content, *, mode=0o600):
    """Atomic private replacement; the parent must already exist and be private."""
    path = Path(path)
    if path.is_symlink():
        raise ValueError("Refusing a symlink for runtime state")
    fd, temporary = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, mode)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def segment(name):
    return quote(name, safe="")


def namespace_levels(config):
    """The levels of NAMESPACE, which separates nested levels with '/', such as gps/particle."""
    levels = config["NAMESPACE"].split("/")
    if any(not re.fullmatch(r"[a-z][a-z0-9_-]*", level) for level in levels):
        raise ValueError("Invalid namespace")
    return levels


def namespace_segment(levels):
    # Polaris separates the levels of a namespace in a path with the unit separator.
    return quote("\x1f".join(levels), safe="")


def realm(config):
    return config.get("POLARIS_REALM", "POLARIS")


def repository_path(config, name):
    return (
        f"/api/catalog/polaris/v1/{segment(config['CATALOG'])}/namespaces/"
        f"{namespace_segment(namespace_levels(config))}/icechunk-repositories/{segment(name)}"
    )


def location(config, name):
    if not re.fullmatch(r"[a-z][a-z0-9_-]*", name):
        raise ValueError("Invalid repository name")
    namespace = "/".join(namespace_levels(config))
    return f"s3://{config['S3_BUCKET']}/{config['CATALOG']}/{namespace}/{name}/"


def s3_location(uri):
    parsed = urlsplit(uri)
    prefix = parsed.path.lstrip("/")
    if (parsed.scheme != "s3" or not parsed.netloc or not prefix or parsed.query
            or parsed.fragment or any(p in (".", "..", "") for p in prefix.rstrip("/").split("/"))):
        raise ValueError("Expected a dedicated s3://bucket/repository/ prefix")
    return parsed.netloc, prefix.rstrip("/") + "/"


class ApiError(RuntimeError):
    def __init__(self, method, path, status):
        self.status = status
        # Never include response bodies, tokens, headers or submitted credentials.
        super().__init__(f"Polaris {method} {path}: HTTP {status}")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Polaris:
    def __init__(self, url, client_id, secret, scope="PRINCIPAL_ROLE:ALL", realm="POLARIS"):
        self.url = url.rstrip("/")
        self.client_id, self.secret, self.scope, self.realm = client_id, secret, scope, realm
        self.token, self.deadline = None, 0
        self.opener = build_opener(NoRedirect())

    def _send(self, method, path, data=None, headers=None):
        if not path.startswith("/") or path.startswith("//"):
            raise ValueError("HTTP path must be relative to the configured Polaris origin")
        request = Request(self.url + path, data=data, method=method, headers={
            "Polaris-Realm": self.realm, "Accept": "application/json", **(headers or {}),
        })
        try:
            with self.opener.open(request, timeout=60) as response:
                body = response.read()
                return json.loads(body) if body else {}
        except HTTPError as error:
            raise ApiError(method, path, error.code) from None
        except URLError:
            raise RuntimeError("Cannot connect to the configured Polaris endpoint") from None

    def authenticate(self):
        response = self._send("POST", "/api/catalog/v1/oauth/tokens", urlencode({
            "grant_type": "client_credentials", "client_id": self.client_id,
            "client_secret": self.secret, "scope": self.scope,
        }).encode(), {"Content-Type": "application/x-www-form-urlencoded"})
        self.token = response["access_token"]
        self.deadline = time.monotonic() + max(1, int(response.get("expires_in", 300)) - 30)

    def request(self, method, path, body=None, headers=None):
        for attempt in range(2):
            if not self.token or time.monotonic() >= self.deadline:
                self.authenticate()
            try:
                return self._send(method, path, json.dumps(body).encode() if body else None, {
                    "Authorization": f"Bearer {self.token}", "Content-Type": "application/json",
                    **(headers or {}),
                })
            except ApiError as error:
                if error.status != 401 or attempt:
                    raise
                self.token = None
        raise AssertionError("Unreachable")


def root_client(config, runtime=RUNTIME):
    credentials = json.loads((runtime / "root-credentials.json").read_text())[realm(config)]
    return Polaris(config["POLARIS_URL"], credentials["client-id"], credentials["client-secret"],
                   realm=realm(config))


def reader_client(runtime=RUNTIME):
    config = load_env(runtime / "reader.env")
    return Polaris(config["POLARIS_URL"], config["POLARIS_CLIENT_ID"],
                   config["POLARIS_CLIENT_SECRET"], config["POLARIS_SCOPE"],
                   realm=realm(config))


def access_config(response, uri):
    matches = [c["config"] for c in response.get("storage-access-configs", [])
               if c.get("prefix", "").rstrip("/") == uri.rstrip("/")]
    if len(matches) != 1:
        raise ValueError("Expected one vended storage configuration for the repository root")
    config = matches[0]
    for key in ("s3.access-key-id", "s3.secret-access-key", "s3.session-token", "s3.endpoint",
                "s3.session-token-expires-at-ms", "client.region"):
        if not config.get(key):
            raise ValueError(f"Missing vended configuration key: {key}")
    if str(config.get("s3.path-style-access")).lower() != "true":
        raise ValueError("This pilot requires path-style S3 access")
    if int(config["s3.session-token-expires-at-ms"]) <= time.time() * 1000:
        raise ValueError("Polaris returned expired STS credentials")
    return config


def native_credentials(config):
    import icechunk

    return icechunk.S3StaticCredentials(
        access_key_id=config["s3.access-key-id"], secret_access_key=config["s3.secret-access-key"],
        session_token=config["s3.session-token"],
        expires_after=datetime.fromtimestamp(
            int(config["s3.session-token-expires-at-ms"]) / 1000, UTC,
        ),
    )


@dataclass(frozen=True)
class ReaderCredentialRefresh:
    """Picklable Icechunk callback; serialize paths/settings, never OAuth or STS secrets."""

    runtime: Path
    refresh_path: str
    uri: str
    endpoint: str
    region: str
    calls: ClassVar[int] = 0
    last_expiry_ms: ClassVar[int] = 0
    last_session_fingerprint: ClassVar[str] = ""
    last_obtained_at: ClassVar[float] = 0

    def __call__(self):
        response = reader_client(self.runtime).request("GET", self.refresh_path)
        current = access_config(response, self.uri)
        if current["s3.endpoint"] != self.endpoint or current["client.region"] != self.region:
            raise ValueError("Storage configuration changed during refresh; reopen repository")
        type(self).calls += 1
        type(self).last_expiry_ms = int(current["s3.session-token-expires-at-ms"])
        type(self).last_session_fingerprint = hashlib.sha256(
            current["s3.access-key-id"].encode(),
        ).hexdigest()
        type(self).last_obtained_at = time.time()
        return native_credentials(current)


def s3_client(config):
    try:
        import boto3
        from botocore.config import Config
    except ImportError:
        raise RuntimeError("Install deployment-only boto3; see deployment/README.md") from None
    return boto3.client(
        "s3", endpoint_url=config["S3_ENDPOINT"], region_name=config["S3_REGION"],
        aws_access_key_id=config["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=config["RUSTFS_SECRET_KEY"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      request_checksum_calculation="when_required",
                      response_checksum_validation="when_required"),
    )


def admin_storage(config, uri):
    import icechunk

    bucket, prefix = s3_location(uri)
    return icechunk.s3_storage(
        bucket=bucket, prefix=prefix, region=config["S3_REGION"],
        endpoint_url=config["S3_ENDPOINT"], allow_http=config["S3_ENDPOINT"].startswith("http://"),
        force_path_style=True, access_key_id=config["RUSTFS_ACCESS_KEY"],
        secret_access_key=config["RUSTFS_SECRET_KEY"],
    )
