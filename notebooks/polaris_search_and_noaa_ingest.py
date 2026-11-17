import marimo

__generated_with = "0.25.2"
app = marimo.App(width="full", app_title="Polaris search and NOAA ingestion")


@app.cell
def _():
    import marimo as mo

    return (mo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Find satellites in Polaris → create an Icechunk archive from NOAA

    Follow the cells below. **One launch command**, from this project's directory:
    ```bash
    uv run --locked --group notebooks marimo edit notebooks/polaris_search_and_noaa_ingest.py
    ```
    The existing local Polaris/RustFS deployment and bootstrapped reader are prerequisites for Part A (see `deployment/README.md`). Part B needs only the project dependencies and downloaded raw files. The walkthrough uses ordinary Python and explicit HTTP calls; set `run_ingest = True` in step 6 when ready to create the archive.

    **The map:** Polaris discovers registered repository names and locations → Icechunk discovers versions → Zarr discovers variables. There is no satellite or array full-text search endpoint here. Listings show what your principal can see, not every satellite NOAA has ever flown. HTTP status and JSON are printed below, with credentials redacted.
    """)
    return


@app.cell
def _():
    import json
    import re
    from datetime import UTC, datetime
    from pathlib import Path
    from urllib.error import HTTPError
    from urllib.parse import quote, urlencode, urlsplit
    from urllib.request import HTTPRedirectHandler, Request, build_opener

    import icechunk
    import xarray as xr
    import zarr

    from noaa_particle_data.notebook_config import load_polaris_config

    # This cell also supplies all imports needed if you skip directly to Part B.
    print('CHECKPOINT: Python dependencies loaded')
    return (
        HTTPError,
        HTTPRedirectHandler,
        Path,
        Request,
        UTC,
        build_opener,
        datetime,
        icechunk,
        json,
        load_polaris_config,
        quote,
        re,
        urlencode,
        urlsplit,
        xr,
        zarr,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## A. I don't know which satellites are available
    ### 1. Connect once; make the HTTP visible
    Settings come from the `reader` profile in `polaris.config.toml`; `POLARIS_*` environment variables override it. Credentials come from the private file referenced there. The catalog is `noaa`; we discover namespaces and repositories rather than assuming a satellite name. This helper obtains a fresh OAuth token for each GET so you can pause between cells. It prints response bodies without displaying OAuth or S3 keys.
    """)
    return


@app.cell
def _(
    HTTPError,
    HTTPRedirectHandler,
    Request,
    build_opener,
    json,
    load_polaris_config,
    urlencode,
):
    config = load_polaris_config("reader")
    base = config.get('POLARIS_URL', 'http://localhost:8181').rstrip('/')
    catalog = config.get('POLARIS_CATALOG', 'noaa')

    def redacted(value):
        if isinstance(value, dict):
            return {k: ('<redacted>' if k.lower() in {
                'access_token', 'refresh_token', 'client_secret',
                's3.access-key-id', 's3.secret-access-key', 's3.session-token',
            } else redacted(v)) for k, v in value.items()}
        if isinstance(value, list):
            return [redacted(v) for v in value]
        return value

    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    def http_json(path, *, data=None, headers=None):
        request = Request(base + path, data=data, headers={
            'Polaris-Realm': config.get('POLARIS_REALM', 'POLARIS'), **(headers or {}),
        })
        try:
            with build_opener(NoRedirect()).open(request, timeout=30) as response:
                payload = json.load(response)
                print(f'{request.get_method()} {request.full_url} → HTTP {response.status}')
        except HTTPError as error:
            print(f'{request.get_method()} {request.full_url} → HTTP {error.code}')
            raise
        print(json.dumps(redacted(payload), indent=2))
        return payload

    def get(path, *, delegation=False):
        token = http_json('/api/catalog/v1/oauth/tokens', data=urlencode({
            'grant_type': 'client_credentials',
            'client_id': config['POLARIS_CLIENT_ID'],
            'client_secret': config['POLARIS_CLIENT_SECRET'],
            'scope': config.get('POLARIS_SCOPE', 'PRINCIPAL_ROLE:noaa_reader'),
        }).encode(), headers={'Content-Type': 'application/x-www-form-urlencoded'})
        headers = {'Authorization': f"Bearer {token['access_token']}"}
        if delegation:
            headers['Polaris-Icechunk-Repository-Access-Delegation'] = 'vended-credentials'
        return http_json(path, headers=headers)

    def listing(path, key, **params):
        rows = []
        while True:
            page = get(path + ('?' + urlencode(params) if params else ''))
            rows.extend(page[key])
            token = page.get('next-page-token')
            if not token:
                return rows
            params['pageToken'] = token

    print('CHECKPOINT: configured catalog', catalog, 'at', base)
    return catalog, get, listing


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 2. List namespaces, then repositories, then filter names
    The two list endpoints use different prefixes: standard `/v1/…/namespaces`, and the custom `/polaris/v1/…/icechunk-repositories`. Both are paginated. Nested namespaces use the REST unit-separator encoding. `ns63` is a NOAA satellite name; `native-fixture` is a test repository. Change `query` to narrow the discovered NOAA names.
    """)
    return


@app.cell
def _(HTTPError, catalog, json, listing, quote, re):
    namespace_path = f"/api/catalog/v1/{quote(catalog, safe='')}/namespaces"
    namespaces = listing(namespace_path, 'namespaces')
    pending = list(namespaces)
    seen = set()
    repositories = []
    while pending:
        _ns = pending.pop(0)
        if tuple(_ns) in seen:
            continue
        seen.add(tuple(_ns))
        encoded = quote('\x1f'.join(_ns), safe='')
        _path = f"/api/catalog/polaris/v1/{quote(catalog, safe='')}/namespaces/{encoded}/icechunk-repositories"
        try:
            repositories.extend(listing(_path, 'identifiers'))
            pending.extend(listing(namespace_path, 'namespaces', parent='\x1f'.join(_ns)))
        except HTTPError as error:
            if error.code != 403:
                raise
            print('Namespace visible but listing forbidden; skipping:', _ns)
    query = ''  # e.g. '63'; empty means every visible NOAA satellite
    satellites = [r for r in repositories if re.fullmatch('ns\\d+', r['name'])]
    matches = [r for r in satellites if query.lower() in r['name'].lower()]
    print('CHECKPOINT: registered repositories:', len(repositories))
    print('Matching NOAA satellites:', json.dumps(matches, indent=2))
    if not matches:
        print('No matching registered satellites. Try an empty query; check reader grants or ingest raw data in Part B.')
    return (matches,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 3. Pick a satellite; discover its releases
    Choose an entry from `matches`. The load response gives a storage location and temporary read credentials, not the arrays themselves. Native Icechunk reads then go directly to S3. Credentials expire (about 15 minutes in this pilot); rerun this cell and the next one if you return later.
    """)
    return


@app.cell
def _(UTC, catalog, datetime, get, icechunk, json, matches, quote, urlsplit):
    if not matches:
        raise ValueError('No matching satellite; adjust the preceding search first')
    selected = matches[0]  # change this after inspecting the listing
    _ns = quote('\x1f'.join(selected['namespace']), safe='')
    _path = f"/api/catalog/polaris/v1/{quote(catalog, safe='')}/namespaces/{_ns}/icechunk-repositories/{quote(selected['name'], safe='')}"
    loaded = get(_path + '?access-mode=read', delegation=True)
    uri = loaded['repository']['location']
    configs = [entry['config'] for entry in loaded['storage-access-configs'] if entry['prefix'] == uri]
    if len(configs) != 1:
        raise ValueError('Expected one repository-scoped credential configuration')
    storage_config = configs[0]
    location = urlsplit(uri)
    if location.scheme != 's3':
        raise ValueError('This example expects an S3-backed repository')
    expires = datetime.fromtimestamp(int(storage_config['s3.session-token-expires-at-ms']) / 1000, UTC)
    repo = icechunk.Repository.open(icechunk.s3_storage(
        bucket=location.netloc, prefix=location.path.lstrip('/'),
        endpoint_url=storage_config['s3.endpoint'], region=storage_config['client.region'],
        allow_http=storage_config['s3.endpoint'].startswith('http://'),
        force_path_style=str(storage_config['s3.path-style-access']).lower() == 'true',
        access_key_id=storage_config['s3.access-key-id'],
        secret_access_key=storage_config['s3.secret-access-key'],
        session_token=storage_config['s3.session-token'], expires_after=expires,
    ))
    tags = sorted(repo.list_tags())
    print('CHECKPOINT: opened', selected, 'at', uri, '; credentials expire', expires)
    print('Tags:', json.dumps({tag: repo.lookup_tag(tag) for tag in tags}, indent=2))
    print('Branches:', sorted(repo.list_branches()))
    return repo, tags


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 4. Search variables within a release, then read a tiny sample
    Tags and schemas belong to Icechunk snapshots, not Polaris. Change `tag` and `variable_query` below. This searches Zarr array names and attributes using metadata only. A group like `data/file_year_2014/schema_000` is one xarray-compatible dataset; schema ordinals are local to each release. Only the final slice reads array values.
    """)
    return


@app.cell
def _(json, repo, tags, xr, zarr):
    tag = 'source-v1.10r2' if 'source-v1.10r2' in tags else tags[-1]
    variable_query = 'electron'
    session = repo.readonly_session(tag=tag)
    root = zarr.open_group(session.store, mode='r')
    hits = []
    for name, array in root.members(max_depth=None):
        if isinstance(array, zarr.Array) and name.startswith('data/'):
            text = name + ' ' + json.dumps(dict(array.attrs), default=str)
            if variable_query.lower() in text.lower():
                hits.append(name)
                print(name, 'shape=', array.shape, 'dtype=', array.dtype,
                      'units=', array.attrs.get('UNITS', array.attrs.get('units')))
    print('CHECKPOINT: pinned snapshot', session.snapshot_id, '; matching arrays:', len(hits))
    if hits:
        group, variable = hits[0].rsplit('/', 1)
        ds = xr.open_zarr(session.store, group=group, chunks=None, consolidated=False,
                          mask_and_scale=False, decode_times=False, decode_timedelta=False)
        sample = ds[[variable]].isel({dim: slice(0, 3) for dim in ds[variable].dims}).load()
        print(sample)
        print('Sample values:', sample[variable].values)
    else:
        print('Try variable_query = "" to list all data arrays in this snapshot.')
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## B. Create a new Icechunk repository from raw NOAA data
    ### 5. Discover the raw satellites and releases first
    This part can run independently after the imports cell. It uses the already-downloaded LANL GPS energetic-particle ASCII archive (including gzip), laid out as `raw/version_v1.10r2/ns63/*.ascii*`. It does not download source data. **Available raw satellites can differ from the registered Polaris satellites.**

    Choose one satellite/release to start. A fresh store root makes a new archive, even if that satellite already exists elsewhere. The default below is separate from the existing production archive.
    """)
    return


@app.cell
def _(Path, json, re):
    from noaa_particle_data.source import RELEASES, discover

    raw_root = Path('/data1/noaa/gps_energetic_particle_data/raw')
    store_root = Path('/data1/noaa/gps_energetic_particle_data/icechunk_walkthrough')
    available = {}
    for release in RELEASES:
        for directory in sorted((raw_root / f'version_{release}').glob('ns*')):
            if directory.is_dir() and re.fullmatch(r'ns\d+', directory.name):
                count = sum(1 for _ in directory.glob('*.ascii*'))
                if count:
                    available.setdefault(directory.name, {})[release] = count
    print('Raw satellite → release → file count:')
    print(json.dumps(available, indent=2))

    satellite, release = 'ns63', 'v1.10r2'  # edit using the inventory above
    files = discover(raw_root, release, satellite)
    repository_path = store_root / satellite
    print('CHECKPOINT:', len(files), 'files;', sum(f.path.stat().st_size for f in files), 'source bytes')
    print('First:', files[0].relative_path, '\nLast:', files[-1].relative_path)
    print('Destination:', repository_path, '; already exists:', repository_path.exists())
    return raw_root, release, repository_path, satellite, store_root


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 6. Ingest and validate — one call
    **Set `run_ingest = True` below to write the destination archive.** A full release can take time and substantial disk space. The importer preserves source values, fill metadata, exact GPS timestamps and provenance, commits a candidate, and compares every stored record with the raw source before publishing `source-<release>` and advancing `main`.

    Watch the printed JSON checkpoints: `wrote_partition` → `validating_committed_snapshot` → `validated_partition` → `published_release`. A completed unchanged release prints `existing_release` on rerun. For more releases, call the same function for each available release in `RELEASES` order (oldest to newest), using the same destination. No separate create, commit or tag commands are needed.
    """)
    return


@app.cell
def _(json, mo, raw_root, release, satellite, store_root):
    from noaa_particle_data.archive import ingest_release

    run_ingest = False
    mo.stop(not run_ingest, "Set run_ingest = True to create and validate the archive.")
    result = ingest_release(raw_root, store_root, satellite, release)
    print('CHECKPOINT: ingestion finished', json.dumps(result, indent=2, default=str))
    return (result,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 7. Reopen the published snapshot and inspect real data
    This is a native Icechunk repository, not a directory to pass directly to `xr.open_zarr`. Open a session first. Discover dataset paths rather than hard-coding a year/schema. `chunks=None` keeps backend reads lazy; slice before loading.
    """)
    return


@app.cell
def _(icechunk, release, repository_path, result, satellite, store_root, xr, zarr):
    print('CHECKPOINT: ingestion completed for snapshot', result['snapshot_id'])
    new_repo = icechunk.Repository.open(icechunk.local_filesystem_storage(str(repository_path)))
    new_session = new_repo.readonly_session(tag=f'source-{release}')
    new_root = zarr.open_group(new_session.store, mode='r')
    print('CHECKPOINT: published tags', sorted(new_repo.list_tags()))
    print('Snapshot:', new_session.snapshot_id)
    print(new_root.tree(level=3, plain=True))
    groups = sorted(name for name, node in new_root.members(max_depth=None)
                    if isinstance(node, zarr.Group) and name.startswith('data/')
                    and 'schema_id' in node.attrs)
    new_ds = xr.open_zarr(new_session.store, group=groups[0], chunks=None, consolidated=False,
                          mask_and_scale=False, decode_times=False, decode_timedelta=False)
    print(new_ds)
    print(new_ds[['time_gps_ns', 'time_utc_iso', 'source_file_id', 'source_row']].isel(obs=slice(0, 3)).load())
    print('CHECKPOINT: readback succeeded; catalog sidecar:', store_root / 'catalog' / f'{satellite}.json')
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## How does my new archive become searchable in Polaris?
    You now have a **local, validated Icechunk repository**. It will not appear in Part A yet. Publication to this deployment has two additional operations:

    1. **Mirror the complete native repository** to a fresh S3 prefix, preserving `repo`, chunks, manifests, snapshots, transactions and history. Copying only an xarray dataset would discard the other versions. Verify the mirror while source writers are stopped/locked.
    2. **Register that S3 location** with Polaris in a namespace where the publisher has write permission and readers have list/read permission. Registration alone neither uploads data nor creates native Icechunk storage. After publication, rerun Part A's listing.

    The existing operator workflow is documented in `deployment/README.md`, sections 3 and 5. **`deployment.mirror` currently hard-codes the destination satellite `ns63`**, even when `--source` is changed; it is not a generic new-repository publisher. Do not point a new archive at that existing mirror. General publication requires parameterizing the destination (or using the mirror helpers with an explicit fresh location), then registering the matching location. `deployment.bootstrap --sidecars ...` registers conventional `noaa/gps/<satellite>/` locations but does not copy data. The reader credentials used above cannot publish.

    **Recap:** list namespaces → list repositories → choose a tag → search array metadata. For raw NOAA: inspect availability → `ingest_release(...)` → reopen the published tag.
    """)
    return


if __name__ == "__main__":
    app.run()
