import marimo

__generated_with = "0.25.2"
app = marimo.App(width="full", app_title="Polaris → Icechunk → Zarr")


@app.cell
def _():
    import json
    from datetime import UTC, datetime
    from urllib.error import HTTPError
    from urllib.parse import quote, urlencode, urlsplit
    from urllib.request import HTTPRedirectHandler, Request, build_opener

    import icechunk
    import marimo as mo
    import numpy as np
    import zarr

    from noaa_particle_data.notebook_config import load_polaris_config

    polaris_env = load_polaris_config("reader")

    return (
        HTTPError,
        HTTPRedirectHandler,
        Request,
        UTC,
        build_opener,
        datetime,
        icechunk,
        json,
        mo,
        np,
        polaris_env,
        quote,
        urlencode,
        urlsplit,
        zarr,
    )


@app.cell
def _(mo):
    mo.md("""
    # Polaris → native Icechunk → Zarr

    **Polaris registers a repository root and delegates storage access.** Icechunk
    owns branches, immutable release tags, snapshots and transactions. Zarr owns
    array/group schemas. Registration does not create a native repository.

    This walkthrough uses explicit HTTP requests and native Python APIs. Start with
    the two-tag `native-fixture` from `deployment/README.md`; after the verified
    mirror, set `POLARIS_REPOSITORY=ns63` to explore NOAA releases the same way.
    Credentials are read from the environment and are never displayed below.
    """)
    return


@app.cell
def _(mo, polaris_env, quote):
    mo.stop(
        not all(polaris_env.get(k) for k in ("POLARIS_CLIENT_ID", "POLARIS_CLIENT_SECRET")),
        mo.md("Configure the reader credentials_file in `polaris.config.toml` "
              "after deployment bootstrap."),
    )
    polaris_url = polaris_env.get("POLARIS_URL", "http://localhost:8181").rstrip("/")
    catalog = polaris_env.get("POLARIS_CATALOG", "noaa")
    # Nested namespace levels are separated by "/" in the setting and by the unit separator
    # in the request path.
    namespace = polaris_env.get("POLARIS_NAMESPACE", "gps/particle")
    repository_name = polaris_env.get("POLARIS_REPOSITORY", "native-fixture")
    _namespace_segment = quote("\x1f".join(namespace.split("/")), safe="")
    repository_path = (
        f"/api/catalog/polaris/v1/{quote(catalog, safe='')}/namespaces/"
        f"{_namespace_segment}/icechunk-repositories/{quote(repository_name, safe='')}"
    )
    mo.md(f"## 1. Ask Polaris for `{catalog}.{namespace}.{repository_name}`\n\n"
          f"`GET {polaris_url}{repository_path}?access-mode=read`\n\n"
          "Header: `Polaris-Icechunk-Repository-Access-Delegation: vended-credentials`.")
    return catalog, namespace, polaris_url, repository_name, repository_path


@app.cell
def _(
    arrays,
    catalog,
    json,
    mo,
    namespace,
    polaris_get,
    quote,
    repository_name,
    tag_input,
    urlencode,
):
    # Polaris is a registry, not a data index: "searching" means discovering registered
    # repositories via the REST API, then browsing Zarr metadata inside a pinned snapshot.
    def _rows_from(_payload, _keys):
        for _key in _keys:
            if isinstance(_payload, dict) and _key in _payload:
                return _payload[_key]
        return _payload if isinstance(_payload, list) else []

    def _flatten(_item):
        if isinstance(_item, dict):
            _ns = _item.get("namespace", namespace)
            _ns = ".".join(_ns) if isinstance(_ns, list) else str(_ns)
            return {"namespace": _ns, "name": str(_item.get("name", _item.get("repository", _item))),
                    "location": str(_item.get("location", ""))}
        return {"namespace": namespace, "name": str(_item), "location": ""}

    # 1) Namespaces in the catalog (standard Iceberg REST endpoint).
    try:
        _ns_payload = polaris_get(f"/api/catalog/v1/{quote(catalog, safe='')}/namespaces")
        _namespace_rows = [{"namespace": ".".join(_n) if isinstance(_n, list) else str(_n)}
                           for _n in _rows_from(_ns_payload, ["namespaces"])]
    except RuntimeError as _error:
        _namespace_rows = [{"namespace": f"unavailable ({_error})"}]

    # 2) Icechunk repositories registered in the namespace (follows page tokens).
    _list_path = (f"/api/catalog/polaris/v1/{quote(catalog, safe='')}/namespaces/"
                  f"{quote(namespace, safe='')}/icechunk-repositories")
    _repo_rows, _token = [], None
    try:
        while True:
            _payload = polaris_get(_list_path + (f"?{urlencode({'pageToken': _token})}" if _token else ""))
            _repo_rows += [_flatten(_r) for _r in _rows_from(_payload, ["repositories", "identifiers", "icechunk-repositories"])]
            _token = _payload.get("next-page-token") if isinstance(_payload, dict) else None
            if not _token:
                break
    except RuntimeError as _error:
        _repo_rows = [{"namespace": namespace, "name": f"listing unavailable ({_error})", "location": ""}]

    # 3) Searchable Zarr metadata (paths, shapes, attributes) at the pinned snapshot.
    _array_rows = [{"path": _name, "shape": str(_arr.shape), "dtype": str(_arr.dtype),
                    "attributes": json.dumps(dict(_arr.attrs), default=str)[:200]}
                   for _name, _arr in sorted(arrays.items())]

    mo.vstack([
        mo.md("""
    ## 7. Searching for data

    Polaris stores **registrations only** (name → repository root + delegated access), so
    search happens in two layers:

    1. **Discover** repositories with `GET .../namespaces` and
       `GET .../namespaces/{ns}/icechunk-repositories` (shown below).
    2. **Browse content** by opening a repository and walking Zarr group members and
       attributes at an immutable tag (step 4). Polaris has no array-level search index.

    Use the search box on each table to filter.
    """),
        mo.md(f"### Namespaces in `{catalog}`"),
        mo.ui.table(_namespace_rows, selection=None),
        mo.md(f"### Icechunk repositories in `{catalog}.{namespace}`"),
        mo.ui.table(_repo_rows, selection=None),
        mo.md(f"### Zarr arrays in `{repository_name}` @ tag `{tag_input.value}`"),
        mo.ui.table(_array_rows, selection=None, pagination=True, page_size=12),
    ])
    return


@app.cell
def _(
    HTTPError,
    HTTPRedirectHandler,
    Request,
    build_opener,
    json,
    polaris_env,
    polaris_url,
    urlencode,
):
    # HTTP only: deliberately no source-reader or catalog-client wrapper.
    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    def polaris_get(path, delegation=False):
        """Get a fresh OAuth token, then issue the visible repository HTTP request."""
        if not path.startswith("/api/catalog/") or ".." in path:
            raise ValueError("Unexpected Polaris API path")
        opener = build_opener(NoRedirect())
        realm = polaris_env.get("POLARIS_REALM", "POLARIS")
        token_request = Request(
            polaris_url + "/api/catalog/v1/oauth/tokens",
            data=urlencode({
                "grant_type": "client_credentials",
                "client_id": polaris_env["POLARIS_CLIENT_ID"],
                "client_secret": polaris_env["POLARIS_CLIENT_SECRET"],
                "scope": polaris_env.get("POLARIS_SCOPE", "PRINCIPAL_ROLE:noaa_reader"),
            }).encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded", "Polaris-Realm": realm},
            method="POST",
        )
        try:
            with opener.open(token_request, timeout=30) as response:
                token = json.load(response)["access_token"]
            headers = {"Authorization": f"Bearer {token}", "Polaris-Realm": realm}
            if delegation:
                headers["Polaris-Icechunk-Repository-Access-Delegation"] = "vended-credentials"
            request = Request(polaris_url + path, headers=headers, method="GET")
            with opener.open(request, timeout=30) as response:
                return json.load(response)
        except HTTPError as error:
            # Do not expose response bodies or auth headers in notebook output.
            raise RuntimeError(f"Polaris HTTP {error.code}; check deployment and reader grants") \
                from None

    return (polaris_get,)


@app.cell
def _(mo, polaris_get, repository_path, urlsplit):
    _response = polaris_get(repository_path + "?access-mode=read", delegation=True)
    repository = _response["repository"]  # New API: repository, not an Iceberg table.
    repository_uri = repository["location"]
    _matches = [entry["config"] for entry in _response["storage-access-configs"]
                if entry["prefix"] == repository_uri]
    if len(_matches) != 1:
        raise ValueError("Expected exactly one delegated configuration for this repository")
    storage_config = _matches[0]
    _uri = urlsplit(repository_uri)
    if _uri.scheme != "s3" or not _uri.netloc or not _uri.path.strip("/"):
        raise ValueError("This walkthrough expects a dedicated S3 repository root")
    bucket, prefix = _uri.netloc, _uri.path.lstrip("/")
    mo.md(f"**Registered root:** `{repository_uri}`\n\n"
          "The response also carries temporary STS credentials and an expiry, kept private. "
          "There are no release schemas or tag-to-snapshot mappings stored in this registration.")
    return bucket, prefix, repository_uri, storage_config


@app.cell
def _(
    UTC,
    datetime,
    icechunk,
    polaris_get,
    repository_path,
    repository_uri,
    storage_config,
):
    refresh_relative = storage_config["client.refresh-credentials-endpoint"]
    refresh_path = "/api/catalog/" + refresh_relative.lstrip("/")
    if refresh_path != repository_path + "/credentials?access-mode=read":
        raise ValueError("Unexpected refresh endpoint")

    def get_credentials():
        # Called explicitly below. Icechunk 2.3.1 pickles automatic callbacks with stdlib
        # pickle, so notebook-local functions cannot be passed as get_credentials callbacks.
        # OAuth is renewed by polaris_get; tokens are never embedded in notebook files.
        response = polaris_get(refresh_path)
        configs = [entry["config"] for entry in response["storage-access-configs"]
                   if entry["prefix"] == repository_uri]
        if len(configs) != 1:
            raise ValueError("Missing repository-scoped credentials")
        config = configs[0]
        for key in ("s3.endpoint", "client.region", "s3.path-style-access"):
            if config[key] != storage_config[key]:
                raise ValueError("Storage configuration changed; reopen the repository")
        if not config.get("s3.session-token"):
            raise ValueError("Expected real temporary STS credentials")
        expiry = datetime.fromtimestamp(int(config["s3.session-token-expires-at-ms"]) / 1000, UTC)
        if expiry <= datetime.now(UTC):
            raise ValueError("Expired credentials")
        return icechunk.S3StaticCredentials(
            access_key_id=config["s3.access-key-id"],
            secret_access_key=config["s3.secret-access-key"],
            session_token=config["s3.session-token"], expires_after=expiry,
        )

    return (get_credentials,)


@app.cell
def _(bucket, get_credentials, icechunk, mo, prefix, storage_config):
    mo.md("""
    ## 2. Open the native repository

    `s3_storage(...)` receives the bucket, key prefix, client-visible endpoint and
    temporary STS credentials. `Repository.open(...)` reads native Icechunk
    metadata directly from RustFS. It will fail if registration exists but no native
    data has been initialized or mirrored yet. Step 6 explicitly renews credentials
    using the advertised HTTP endpoint and reopens the same pinned snapshot.
    """)
    _credentials = get_credentials()
    storage = icechunk.s3_storage(
        bucket=bucket, prefix=prefix,
        endpoint_url=storage_config["s3.endpoint"], region=storage_config["client.region"],
        allow_http=storage_config["s3.endpoint"].startswith("http://"),
        force_path_style=str(storage_config["s3.path-style-access"]).lower() == "true",
        access_key_id=_credentials.access_key_id,
        secret_access_key=_credentials.secret_access_key,
        session_token=_credentials.session_token, expires_after=_credentials.expires_after,
    )
    native_repository = icechunk.Repository.open(storage)
    return (native_repository,)


@app.cell
def _(mo, native_repository):
    _tags = sorted(native_repository.list_tags())
    mo.stop(not _tags, mo.md("This native repository has no immutable release tags yet."))
    tag_input = mo.ui.dropdown(_tags, value=_tags[-1], label="Native release tag")
    mo.vstack([
        mo.md("## 3. Resolve an immutable tag in Icechunk"),
        mo.ui.table([{"tag": tag, "snapshot_id": native_repository.lookup_tag(tag)}
                     for tag in _tags], selection=None),
        tag_input,
    ])
    return (tag_input,)


@app.cell
def _(mo, native_repository, tag_input, zarr):
    readonly_session = native_repository.readonly_session(tag=str(tag_input.value))
    group = zarr.open_group(store=readonly_session.store, mode="r")
    mo.md(f"## 4. Inspect Zarr at snapshot `{readonly_session.snapshot_id}`\n\n"
          "A read-only session pins the snapshot. Changing a branch later cannot change this view. "
          "Switch fixture tags to see `flux` grow from two to three channels and `quality` appear.")
    return group, readonly_session


@app.cell
def _(group, mo, zarr):
    arrays = {name: node for name, node in group.members(max_depth=None)
              if isinstance(node, zarr.Array)}
    mo.stop(not arrays, mo.md("No arrays at this snapshot."))
    array_input = mo.ui.dropdown(sorted(arrays), value=sorted(arrays)[0], label="Zarr array")
    mo.vstack([
        mo.ui.table([{"path": name, "shape": str(array.shape), "dtype": str(array.dtype),
                      "chunks": str(array.chunks)} for name, array in sorted(arrays.items())],
                    selection=None, pagination=True, page_size=12),
        array_input,
    ])
    return array_input, arrays


@app.cell
def _(array_input, arrays, mo, np):
    _array = arrays[str(array_input.value)]
    _selection = tuple(slice(0, min(4, size)) for size in _array.shape)
    _sample = np.asarray(_array[_selection])
    mo.vstack([
        mo.md("## 5. Read a bounded sample\n\n"
              "Slicing happens before materialization. Zarr fetches only the touched chunks "
              "through the Icechunk session; Polaris is not in the array-byte data path."),
        mo.plain(_sample),
    ])
    return


@app.cell
def _(
    array_input,
    arrays,
    bucket,
    get_credentials,
    icechunk,
    mo,
    np,
    prefix,
    readonly_session,
    storage_config,
    zarr,
):
    _renewed = get_credentials()  # Explicit GET of the advertised /credentials?access-mode=read.
    _renewed_storage = icechunk.s3_storage(
        bucket=bucket, prefix=prefix, endpoint_url=storage_config["s3.endpoint"],
        region=storage_config["client.region"],
        allow_http=storage_config["s3.endpoint"].startswith("http://"), force_path_style=True,
        access_key_id=_renewed.access_key_id, secret_access_key=_renewed.secret_access_key,
        session_token=_renewed.session_token, expires_after=_renewed.expires_after,
    )
    _renewed_repo = icechunk.Repository.open(_renewed_storage)
    _renewed_session = _renewed_repo.readonly_session(snapshot_id=readonly_session.snapshot_id)
    _renewed_group = zarr.open_group(_renewed_session.store, mode="r")
    _before = arrays[str(array_input.value)]
    _after = _renewed_group[str(array_input.value)]
    _selection = tuple(slice(0, min(4, size)) for size in _before.shape)
    np.testing.assert_array_equal(_before[_selection], _after[_selection])
    mo.md("""
    ## 6. Explicit HTTP credential refresh, same native snapshot

    The advertised credentials endpoint was requested again and its credentials
    successfully read the same snapshot and array sample. Polaris may return a cached
    STS session while it remains valid. This does **not** demonstrate waiting for expiry.

    This notebook uses explicit refresh/reopen so every native operation is visible.
    For automatic refresh, Icechunk 2.3.1 needs an **importable, picklable callable**,
    as used by `deployment.smoke`. Rerun the opening cells if this interactive view
    outlives its temporary credentials.
    """)
    return


if __name__ == "__main__":
    app.run()
