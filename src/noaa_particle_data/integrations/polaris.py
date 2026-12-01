"""Read-only Polaris Icechunk repository discovery and native storage access.

Descriptors contain connection information, never access tokens or vended keys.
Authentication is resolved from the environment of the process doing the I/O.
"""

from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, quote, unquote, urlencode, urljoin, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

import icechunk

DELEGATION_HEADER = "Polaris-Icechunk-Repository-Access-Delegation"


class PolarisError(RuntimeError):
    """A catalog request failed. Response bodies and credentials are not echoed."""

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


def _http_url(value: str) -> str:
    parts = urlsplit(value)
    if (parts.scheme not in {"http", "https"} or not parts.netloc or parts.username
            or parts.password or parts.query or parts.fragment):
        raise ValueError("Expected an HTTP(S) URL without credentials, query, or fragment")
    return value.rstrip("/")


def parse_namespace(value: str) -> tuple[str, ...]:
    """The levels of a namespace setting: slash-separated, or a JSON list of names."""
    if value.startswith("["):
        return tuple(json.loads(value))
    return tuple(value.split("/"))


@dataclass(frozen=True)
class PolarisConfig:
    """Public connection settings; auth fields name environment variables, not secrets.

    A string namespace is ONE level. Use a tuple for nested namespaces (dots in
    names are literal); `parse_namespace` reads the slash-separated form that settings
    use, such as "gps/particle". The base URL includes /api/catalog, not /polaris/v1.
    """

    catalog_base_url: str
    realm: str
    catalog: str
    namespace: tuple[str, ...] | str
    token_env: str = "POLARIS_TOKEN"
    client_id_env: str = "POLARIS_CLIENT_ID"
    client_secret_env: str = "POLARIS_CLIENT_SECRET"
    token_url: str | None = None
    scope: str = "PRINCIPAL_ROLE:ALL"
    realm_header: str = "Polaris-Realm"
    timeout: float = 30.0

    def __post_init__(self) -> None:
        object.__setattr__(self, "catalog_base_url", _http_url(self.catalog_base_url))
        namespace = (self.namespace,) if isinstance(self.namespace, str) else tuple(self.namespace)
        if not namespace or any(not isinstance(part, str) or not part or "\x1f" in part
                                for part in namespace):
            raise ValueError("namespace must contain nonempty levels without the unit separator")
        object.__setattr__(self, "namespace", namespace)
        if not self.realm or not self.catalog or self.timeout <= 0:
            raise ValueError("realm, catalog, and a positive timeout are required")
        for name in (self.token_env, self.client_id_env, self.client_secret_env):
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                raise ValueError("Auth settings must be environment variable names")
        if self.token_url is not None:
            _http_url(urljoin(self.catalog_base_url + "/", self.token_url))

    @property
    def repositories_url(self) -> str:
        namespace = quote("\x1f".join(self.namespace), safe="")
        return (f"{self.catalog_base_url}/polaris/v1/{quote(self.catalog, safe='')}/"
                f"namespaces/{namespace}/icechunk-repositories")

    def repository_url(self, name: str) -> str:
        if not name:
            raise ValueError("repository name is required")
        return f"{self.repositories_url}/{quote(name, safe='')}"

    def refresh_url(self, endpoint: str) -> str:
        """Resolve a catalog-relative refresh URL, retaining read-only access."""
        url = urljoin(self.catalog_base_url + "/", endpoint)
        base, parsed = urlsplit(self.catalog_base_url), urlsplit(url)
        if (parsed.scheme != base.scheme or parsed.netloc != base.netloc
                or not parsed.path.startswith(base.path.rstrip("/") + "/")
                or parsed.fragment or parsed.username or parsed.password):
            raise ValueError("Credential refresh URL must be under the catalog base URL")
        query = parse_qsl(parsed.query, keep_blank_values=True)
        if any(key != "access-mode" or value != "read" for key, value in query):
            raise ValueError("Credential refresh URL must request only read access")
        return urlunsplit(parsed._replace(query=urlencode({"access-mode": "read"})))


@dataclass(frozen=True)
class S3Settings:
    region: str | None = None
    endpoint_url: str | None = None
    force_path_style: bool = False

    def __post_init__(self) -> None:
        if self.endpoint_url is not None:
            object.__setattr__(self, "endpoint_url", _http_url(self.endpoint_url))

    @classmethod
    def from_config(cls, config: dict[str, str]) -> S3Settings:
        endpoint = config.get("s3.endpoint")
        path_style = config.get("s3.path-style-access", "false").lower()
        if path_style not in {"true", "false"}:
            raise ValueError("Invalid s3.path-style-access")
        return cls(config.get("client.region"), endpoint, path_style == "true")


@dataclass(frozen=True)
class RepositoryDescriptor:
    """Serializable identity/location and public storage settings for one repository."""

    location: str
    name: str = ""
    properties: dict[str, str] = field(default_factory=dict, repr=False)
    polaris: PolarisConfig | None = None
    s3: S3Settings | None = None
    credentials_url: str | None = None

    def __post_init__(self) -> None:
        parts = urlsplit(self.location)
        if parts.query or parts.fragment or parts.username or parts.password:
            raise ValueError("Repository locations cannot contain credentials, query, or fragment")
        if parts.scheme == "file":
            if parts.netloc not in {"", "localhost"} or not parts.path.startswith("/"):
                raise ValueError("FILE locations must refer to an absolute local filesystem path")
        elif parts.scheme == "s3":
            if not parts.netloc or not self.polaris or not self.name or self.s3 is None:
                raise ValueError("S3 descriptors require Polaris identity and storage settings")
            if self.credentials_url is not None:
                object.__setattr__(self, "credentials_url",
                                   self.polaris.refresh_url(self.credentials_url))
        else:
            raise ValueError("Only file:// and Polaris-vended s3:// repositories are supported")

    @classmethod
    def local(cls, path: str | Path) -> RepositoryDescriptor:
        """Build a FILE descriptor without a live catalog (also useful for fixtures)."""
        return cls(Path(path).expanduser().resolve().as_uri())

    def open_repository(self) -> icechunk.Repository:
        parts = urlsplit(self.location)
        if parts.scheme == "file":
            storage = icechunk.local_filesystem_storage(unquote(parts.path))
        else:
            assert self.s3 is not None and self.polaris is not None
            settings = self.s3
            storage = icechunk.s3_storage(
                bucket=parts.netloc,
                prefix=unquote(parts.path).lstrip("/").removesuffix("/"),
                region=settings.region,
                endpoint_url=settings.endpoint_url,
                allow_http=bool(settings.endpoint_url and settings.endpoint_url.startswith("http://")),
                force_path_style=settings.force_path_style,
                get_credentials=S3CredentialProvider(self),
                scatter_initial_credentials=False,
            )
        return icechunk.Repository.open(storage)


class _NoRedirects(HTTPRedirectHandler):
    # Never forward an Authorization header or OAuth form to a redirect target.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class PolarisProvider:
    """Small stdlib-HTTP client for list, resolve, and read credential refresh."""

    def __init__(self, config: PolarisConfig):
        self.config = config
        self._token: str | None = None
        self._token_deadline = 0.0

    def __getstate__(self) -> dict:
        return {"config": self.config}

    def __setstate__(self, state: dict) -> None:
        self.__init__(state["config"])

    def _http(self, url: str, *, token: str | None = None,
              form: dict[str, str] | None = None, delegation: bool = False) -> dict[str, Any]:
        headers = {"Accept": "application/json", self.config.realm_header: self.config.realm}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if delegation:
            headers[DELEGATION_HEADER] = "vended-credentials"
        data = None
        if form is not None:
            headers["Content-Type"] = "application/x-www-form-urlencoded"
            data = urlencode(form).encode()
        request = Request(url, data=data, headers=headers)
        opener = build_opener(_NoRedirects())
        try:
            with opener.open(request, timeout=self.config.timeout) as response:
                result = json.load(response)
        except HTTPError as exc:
            status = exc.code
            exc.close()
            raise PolarisError(f"Polaris request failed (HTTP {status})", status) from None
        except (URLError, TimeoutError, OSError):
            raise PolarisError("Unable to reach Polaris") from None
        except (ValueError, UnicodeError):
            raise PolarisError("Polaris returned invalid JSON") from None
        if not isinstance(result, dict):
            raise PolarisError("Polaris returned a non-object response")
        return result

    def _access_token(self, *, refresh: bool = False) -> str:
        # A caller-managed bearer token can rotate between requests. OAuth is used
        # only when the bearer environment variable is absent/empty.
        external = os.environ.get(self.config.token_env)
        if external:
            return external
        if not refresh and self._token and time.monotonic() < self._token_deadline:
            return self._token
        client_id = os.environ.get(self.config.client_id_env)
        client_secret = os.environ.get(self.config.client_secret_env)
        if not client_id or not client_secret:
            raise PolarisError("Set the configured token or client ID/secret environment vars")
        url = urljoin(self.config.catalog_base_url + "/",
                      self.config.token_url or "v1/oauth/tokens")
        started = time.monotonic()
        result = self._http(url, form={
            "grant_type": "client_credentials", "client_id": client_id,
            "client_secret": client_secret, "scope": self.config.scope,
        })
        token = result.get("access_token")
        if not isinstance(token, str) or not token:
            raise PolarisError("OAuth response is missing access_token")
        if result.get("token_type", "bearer").lower() != "bearer":
            raise PolarisError("Only OAuth bearer tokens are supported")
        lifetime = float(result.get("expires_in", 0))
        self._token = token
        self._token_deadline = started + max(0, lifetime - min(30, lifetime / 10))
        return token

    def _get(self, url: str, *, delegation: bool = False) -> dict[str, Any]:
        try:
            return self._http(url, token=self._access_token(), delegation=delegation)
        except PolarisError as exc:
            if exc.status != 401:
                raise
        # Re-read runtime auth and retry once; revoked privileges (403) fail immediately.
        return self._http(url, token=self._access_token(refresh=True), delegation=delegation)

    def list_repositories(self, *, page_size: int = 100) -> list[str]:
        if page_size <= 0:
            raise ValueError("page_size must be positive")
        names: list[str] = []
        seen_tokens: set[str] = set()
        query = {"pageSize": str(page_size)}
        while True:
            result = self._get(self.config.repositories_url + "?" + urlencode(query))
            for identifier in result.get("identifiers", []):
                if tuple(identifier["namespace"]) != tuple(self.config.namespace):
                    raise PolarisError("List response contains an unexpected namespace")
                names.append(identifier["name"])
            next_token = result.get("next-page-token")
            if not next_token:
                return names
            if next_token in seen_tokens:
                raise PolarisError("Polaris repeated a pagination token")
            seen_tokens.add(next_token)
            query["pageToken"] = next_token

    def resolve_repository(self, name: str) -> RepositoryDescriptor:
        result = self._get(self.config.repository_url(name) + "?access-mode=read", delegation=True)
        repository = result["repository"]
        if repository["name"] != name:
            raise PolarisError("Resolved repository name does not match the request")
        location = repository["location"]
        properties = dict(repository.get("properties") or {})
        if urlsplit(location).scheme == "file":
            return RepositoryDescriptor(location, name, properties, self.config)
        config = _storage_config(result, location)
        refresh = config.get("client.refresh-credentials-endpoint",
                             self.config.repository_url(name) + "/credentials?access-mode=read")
        return RepositoryDescriptor(
            location, name, properties, self.config, S3Settings.from_config(config),
            refresh,
        )

    def load_credentials(self, descriptor: RepositoryDescriptor) -> icechunk.S3StaticCredentials:
        """Refresh by identity, checking that the granted prefix still matches the pin."""
        if descriptor.polaris != self.config or descriptor.s3 is None:
            raise ValueError("Descriptor does not belong to this S3 provider")
        endpoint = (descriptor.credentials_url
                    or self.config.repository_url(descriptor.name) + "/credentials")
        result = self._get(self.config.refresh_url(endpoint), delegation=True)
        config = _storage_config(result, descriptor.location)
        if S3Settings.from_config(config) != descriptor.s3:
            raise PolarisError("S3 connection settings changed; resolve a new descriptor")
        try:
            expiry_ms = int(config["s3.session-token-expires-at-ms"])
            expiry = datetime.fromtimestamp(expiry_ms / 1000, UTC)
            access_key = config["s3.access-key-id"]
            secret_key = config["s3.secret-access-key"]
            session_token = config["s3.session-token"]
        except (KeyError, TypeError, ValueError, OverflowError):
            raise PolarisError("Incomplete or invalid vended S3 credentials") from None
        if expiry <= datetime.now(UTC):
            raise PolarisError("Polaris returned expired S3 credentials")
        if not all(isinstance(v, str) and v for v in (access_key, secret_key, session_token)):
            raise PolarisError("Incomplete vended S3 credentials")
        return icechunk.S3StaticCredentials(
            access_key_id=access_key, secret_access_key=secret_key,
            session_token=session_token, expires_after=expiry,
        )


def _storage_config(response: dict[str, Any], location: str) -> dict[str, str]:
    configs = [entry["config"] for entry in response.get("storage-access-configs", [])
               if entry["prefix"] == location]
    if len(configs) != 1:
        raise PolarisError("Expected exactly one vended configuration for the repository root")
    return configs[0]


@dataclass(frozen=True)
class S3CredentialProvider:
    """Native Icechunk callback: picklable public settings, fresh auth on every call."""

    descriptor: RepositoryDescriptor

    def __call__(self) -> icechunk.S3StaticCredentials:
        assert self.descriptor.polaris is not None
        return PolarisProvider(self.descriptor.polaris).load_credentials(self.descriptor)
