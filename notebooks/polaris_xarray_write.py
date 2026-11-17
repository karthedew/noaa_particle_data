import marimo

__generated_with = "0.25.2"
app = marimo.App(
    width="full",
    app_title="Create and update xarray data through Polaris",
)


@app.cell
def _():
    import json
    import re
    from datetime import UTC, datetime
    from urllib.error import HTTPError
    from urllib.parse import quote, urlencode, urlsplit
    from urllib.request import HTTPRedirectHandler, Request, build_opener
    from uuid import uuid4

    import icechunk
    import marimo as mo
    import numpy as np
    import xarray as xr
    import zarr

    from noaa_particle_data.notebook_config import load_polaris_config

    polaris_env = load_polaris_config("writer")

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
        re,
        urlencode,
        urlsplit,
        uuid4,
        xr,
        zarr,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    # Create and update an xarray dataset on S3

    **Polaris registration → read-write STS credentials → Icechunk writable session
    → `Dataset.to_zarr()` → commit → immutable version.**

    This example uses a small synthetic particle dataset. A Polaris **repository**
    contains the xarray dataset in the Zarr group
    `observations`. Registering the location does not initialize the native repository.
    Xarray writes through `session.store`; `session.commit()` publishes those writes.

    1. Inspect the initial dataset, then click **Create v1**.
    2. Inspect the proposed update, then click **Commit v2**.
    3. Compare both tags to see the original values and the updated schema.

    Configure the writer profile in `polaris.config.toml` after
    `python -m deployment.bootstrap_writer`; no shell wrapper is needed.
    The writer has create/read/write permissions in `noaa.xarray_demo`.
    A new notebook session chooses a fresh demo name. Set `POLARIS_REPOSITORY` to
    reopen a prior demo; repeated execution reuses its verified v1/v2 tags.
    """)
    return


@app.cell
def _(mo):
    # Opt-in headless execution: marimo export html ... -- --run-writes
    execute_writes = "run-writes" in mo.cli_args()
    return (execute_writes,)


@app.cell
def _(mo, polaris_env, quote, re, uuid4):
    mo.stop(not all(polaris_env.get(k) for k in ("POLARIS_CLIENT_ID", "POLARIS_CLIENT_SECRET")),
            mo.md("Run `python -m deployment.bootstrap_writer`, then configure the writer "
                  "credentials_file in `polaris.config.toml`."))
    polaris_url = polaris_env.get("POLARIS_URL", "http://localhost:8181").rstrip("/")
    catalog = polaris_env.get("POLARIS_CATALOG", "noaa")
    namespace = polaris_env.get("POLARIS_NAMESPACE", "xarray_demo")
    repository_name = polaris_env.get("POLARIS_REPOSITORY", f"xarray-demo-{uuid4().hex[:12]}")
    if not re.fullmatch(r"xarray-demo-[a-z0-9-]+", repository_name):
        raise ValueError("Use an xarray-demo-... repository name for this example")
    namespace_path = (
        f"/api/catalog/v1/{quote(catalog, safe='')}/namespaces/{quote(namespace, safe='')}"
    )
    repositories_path = (
        f"/api/catalog/polaris/v1/{quote(catalog, safe='')}/namespaces/"
        f"{quote(namespace, safe='')}/icechunk-repositories"
    )
    repository_path = f"{repositories_path}/{quote(repository_name, safe='')}"
    mo.md(f"**Demo identity:** `{catalog}.{namespace}.{repository_name}`")
    return (
        namespace_path,
        polaris_url,
        repositories_path,
        repository_name,
        repository_path,
    )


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
    class PolarisRequestError(RuntimeError):
        def __init__(self, status):
            self.status = status
            super().__init__(f"Polaris returned HTTP {status}")

    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    def polaris_request(method, path, body=None, *, delegation=False):
        """Visible HTTP transport; obtain a fresh OAuth token for each operation."""
        opener = build_opener(NoRedirect())
        realm = polaris_env.get("POLARIS_REALM", "POLARIS")
        token_request = Request(
            polaris_url + "/api/catalog/v1/oauth/tokens",
            data=urlencode({
                "grant_type": "client_credentials",
                "client_id": polaris_env["POLARIS_CLIENT_ID"],
                "client_secret": polaris_env["POLARIS_CLIENT_SECRET"],
                "scope": polaris_env.get("POLARIS_SCOPE", "PRINCIPAL_ROLE:noaa_xarray_writer"),
            }).encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded", "Polaris-Realm": realm},
        )
        try:
            with opener.open(token_request, timeout=30) as response:
                token = json.load(response)["access_token"]
            headers = {"Authorization": f"Bearer {token}", "Polaris-Realm": realm,
                       "Content-Type": "application/json"}
            if delegation:
                headers["Polaris-Icechunk-Repository-Access-Delegation"] = "vended-credentials"
            request = Request(polaris_url + path, method=method, headers=headers,
                              data=None if body is None else json.dumps(body).encode())
            with opener.open(request, timeout=30) as response:
                payload = response.read()
                return json.loads(payload) if payload else {}
        except HTTPError as error:
            raise PolarisRequestError(error.code) from None

    return PolarisRequestError, polaris_request


@app.cell
def _(mo, namespace_path, polaris_request, repositories_path, repository_name):
    _namespace = polaris_request("GET", namespace_path)
    print(_namespace)
    repository_uri = _namespace["properties"]["location"].rstrip("/") + f"/{repository_name}/"
    _listing = polaris_request("GET", repositories_path)
    mo.vstack([
        mo.md(f"## 1. Discover the namespace\n\nNew repository location: `{repository_uri}`"),
        mo.ui.table(_listing.get("identifiers", []), selection=None),
    ])
    return (repository_uri,)


@app.cell
def _(np, xr):
    initial = xr.Dataset(
        data_vars={"flux": (("obs", "energy"), np.arange(24, dtype="float64").reshape(8, 3) + 1,
                            {"units": "cm^-2 s^-1 sr^-1 MeV^-1"})},
        coords={
            "obs": np.arange(8, dtype="int64"),
            "energy": ("energy", np.array([0.1, 0.5, 1.0]), {"units": "MeV"}),
            "time_gps_ns": ("obs", np.int64(1_167_264_017_000_000_000)
                            + np.arange(8, dtype="int64") * 1_000_000_000),
        },
        attrs={"example": "polaris-xarray-write-v1", "processing_version": "v1"},
    )
    initial
    return (initial,)


@app.cell
def _(mo):
    create_button = mo.ui.run_button(label="Create v1: register, vend, write, commit")
    create_button
    return (create_button,)


@app.cell
def _(
    PolarisRequestError,
    create_button,
    execute_writes,
    mo,
    polaris_request,
    repositories_path,
    repository_name,
    repository_path,
    repository_uri,
):
    mo.stop(not (create_button.value or execute_writes))
    registration = {
        "name": repository_name, "location": repository_uri,
        "properties": {"example": "polaris-xarray-write-v1"},
    }
    try:
        _existing = polaris_request("GET", repository_path)["repository"]
    except PolarisRequestError as _error:
        if _error.status != 404:
            raise
        # Register the storage root. Native Icechunk creation is a separate step below.
        _existing = polaris_request("POST", repositories_path, registration)["repository"]
    if (_existing["location"].rstrip("/") != repository_uri.rstrip("/")
            or _existing["properties"].get("example") != registration["properties"]["example"]):
        raise ValueError("Existing registration is not this xarray demo")
    registered_uri = _existing["location"]
    mo.md(f"## 2. Register the repository\n\n`POST {repositories_path}`\n\n"
          f"Registered `{registered_uri}`. The same registration will serve both versions.")
    return (registered_uri,)


@app.cell
def _(
    UTC,
    datetime,
    icechunk,
    mo,
    polaris_request,
    registered_uri,
    repository_path,
    urlsplit,
):
    # Explicit READ-WRITE delegation. The original reader principal cannot request this.
    _response = polaris_request("GET", repository_path + "?access-mode=read-write", delegation=True)
    _configs = [entry["config"] for entry in _response["storage-access-configs"]
                if entry["prefix"].rstrip("/") == registered_uri.rstrip("/")]
    if len(_configs) != 1:
        raise ValueError("Expected one repository-scoped storage configuration")
    _config = _configs[0]
    credential_expiry = datetime.fromtimestamp(
        int(_config["s3.session-token-expires-at-ms"]) / 1000, UTC,
    )
    if not _config.get("s3.session-token") or credential_expiry <= datetime.now(UTC):
        raise ValueError("Expected unexpired, temporary STS credentials")
    _location = urlsplit(registered_uri)
    if _location.scheme != "s3":
        raise ValueError("This example writes to S3 storage")
    storage = icechunk.s3_storage(
        bucket=_location.netloc, prefix=_location.path.strip("/"),
        endpoint_url=_config["s3.endpoint"], region=_config["client.region"],
        allow_http=_config["s3.endpoint"].startswith("http://"),
        force_path_style=str(_config["s3.path-style-access"]).lower() == "true",
        access_key_id=_config["s3.access-key-id"],
        secret_access_key=_config["s3.secret-access-key"],
        session_token=_config["s3.session-token"], expires_after=credential_expiry,
    )
    refresh_path = "/api/catalog/" + _config["client.refresh-credentials-endpoint"].lstrip("/")
    if refresh_path != repository_path + "/credentials?access-mode=read-write":
        raise ValueError("Expected the repository's read-write credential refresh endpoint")
    mo.md(f"## 3. Vend temporary S3 write credentials\n\n"
          f"`GET {repository_path}?access-mode=read-write`\n\n"
          f"STS expires **{credential_expiry.isoformat()}**. "
          "Key values are kept out of cell output.")
    return refresh_path, storage


@app.cell
def _(icechunk, initial, mo, storage, xr):
    repo = (icechunk.Repository.open(storage) if icechunk.Repository.exists(storage)
            else icechunk.Repository.create(storage))
    if "v1" in repo.list_tags():
        first_snapshot = repo.lookup_tag("v1")
    else:
        _session = repo.writable_session("main")
        # compute=True (default) finishes the writes before the Icechunk commit.
        # mode='w' replaces this group in the writable session, not earlier snapshots.
        initial.to_zarr(
            _session.store, group="observations", mode="w", zarr_format=3,
            consolidated=False,
            encoding={"flux": {"chunks": (4, 3), "_FillValue": None},
                      "energy": {"_FillValue": None}},
        )
        first_snapshot = _session.commit("Create observations with xarray (v1)")
        repo.create_tag("v1", first_snapshot)
    first_session = repo.readonly_session(tag="v1")
    first = xr.open_zarr(
        first_session.store, group="observations", consolidated=False, chunks=None,
        mask_and_scale=False, decode_times=False, decode_timedelta=False,
    ).load()
    xr.testing.assert_identical(first, initial)
    mo.vstack([mo.md(f"## 4. Write and commit v1\n\nSnapshot: `{first_snapshot}`"), first])
    return first, first_snapshot


@app.cell
def _(first, mo, np, xr):
    updated = first.copy(deep=True).drop_encoding()
    updated["flux"] = first["flux"] * 1.1
    updated["flux"].attrs = dict(first["flux"].attrs)
    updated["quality"] = xr.DataArray(
        np.array([0, 0, 1, 0, 0, 1, 0, 0], dtype="uint8"), dims="obs",
        attrs={"description": "0=good, 1=review"},
    )
    updated.attrs["processing_version"] = "v2"
    mo.vstack([
        mo.md("## 5. Prepare an update\n\nApply a 1.1 flux calibration and add `quality(obs)`. "
              "This changes both values and the dataset schema."), updated,
    ])
    return (updated,)


@app.cell
def _(mo):
    update_button = mo.ui.run_button(label="Commit v2: refresh credentials and write update")
    update_button
    return (update_button,)


@app.cell
def _(
    UTC,
    datetime,
    execute_writes,
    first_snapshot,
    icechunk,
    mo,
    polaris_request,
    refresh_path,
    registered_uri,
    update_button,
    updated,
    urlsplit,
):
    mo.stop(not (update_button.value or execute_writes))
    # Fetch credentials again so this step also works after pausing between notebook steps.
    _response = polaris_request("GET", refresh_path)
    _configs = [entry["config"] for entry in _response["storage-access-configs"]
                if entry["prefix"].rstrip("/") == registered_uri.rstrip("/")]
    if len(_configs) != 1:
        raise ValueError("Expected repository-scoped credentials on refresh")
    _config = _configs[0]
    _expiry = datetime.fromtimestamp(int(_config["s3.session-token-expires-at-ms"]) / 1000, UTC)
    if not _config.get("s3.session-token") or _expiry <= datetime.now(UTC):
        raise ValueError("Expected fresh temporary write credentials")
    _location = urlsplit(registered_uri)
    update_storage = icechunk.s3_storage(
        bucket=_location.netloc, prefix=_location.path.strip("/"),
        endpoint_url=_config["s3.endpoint"], region=_config["client.region"],
        allow_http=_config["s3.endpoint"].startswith("http://"),
        force_path_style=str(_config["s3.path-style-access"]).lower() == "true",
        access_key_id=_config["s3.access-key-id"],
        secret_access_key=_config["s3.secret-access-key"],
        session_token=_config["s3.session-token"], expires_after=_expiry,
    )
    updated_repo = icechunk.Repository.open(update_storage)
    if "v2" in updated_repo.list_tags():
        second_snapshot = updated_repo.lookup_tag("v2")
    else:
        _session = updated_repo.writable_session("main")
        if _session.snapshot_id != first_snapshot:
            raise ValueError("Main has advanced outside this demo; inspect its history first")
        updated.to_zarr(
            _session.store, group="observations", mode="w", zarr_format=3,
            consolidated=False,
            encoding={"flux": {"chunks": (4, 3), "_FillValue": None},
                      "energy": {"_FillValue": None}, "quality": {"chunks": (4,)}},
        )
        second_snapshot = _session.commit("Calibrate flux and add quality with xarray (v2)")
        updated_repo.create_tag("v2", second_snapshot)
    mo.md(f"## 6. Commit the update\n\nSnapshot: `{second_snapshot}`. "
          "The repository location and Polaris registration are unchanged.")
    return second_snapshot, updated_repo


@app.cell
def _(
    first_snapshot,
    initial,
    mo,
    second_snapshot,
    updated,
    updated_repo,
    xr,
    zarr,
):
    old_session = updated_repo.readonly_session(tag="v1")
    new_session = updated_repo.readonly_session(tag="v2")
    old = xr.open_zarr(old_session.store, group="observations", consolidated=False, chunks=None,
                      mask_and_scale=False, decode_times=False, decode_timedelta=False).load()
    new = xr.open_zarr(new_session.store, group="observations", consolidated=False, chunks=None,
                      mask_and_scale=False, decode_times=False, decode_timedelta=False).load()
    xr.testing.assert_identical(old, initial)
    xr.testing.assert_identical(new, updated)
    assert first_snapshot != second_snapshot
    assert updated_repo.lookup_branch("main") == second_snapshot
    assert "quality" not in old and "quality" in new
    _old_arrays = set(zarr.open_group(old_session.store, mode="r")["observations"].array_keys())
    _new_arrays = set(zarr.open_group(new_session.store, mode="r")["observations"].array_keys())
    mo.vstack([
        mo.md("## 7. Verify both versions\n\n**Verified:** v1 retains its original values; "
              "v2 has the calibrated values and the new quality array. GPS ticks are still int64. "
              f"Added Zarr arrays: `{sorted(_new_arrays - _old_arrays)}`."),
        mo.ui.table([
            {"tag": _tag, "snapshot_id": _sid, "variables": ", ".join(_ds.data_vars),
             "first_flux": float(_ds.flux.values[0, 0])}
            for _tag, _sid, _ds in (("v1", first_snapshot, old), ("v2", second_snapshot, new))
        ], selection=None),
        mo.ui.table([
            {"snapshot": _s.id, "parent": _s.parent_id, "message": _s.message}
            for _s in updated_repo.ancestry(branch="main")
        ], selection=None),
    ])
    return


if __name__ == "__main__":
    app.run()
