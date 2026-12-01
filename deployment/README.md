# Local Polaris + RustFS Icechunk pilot

Run commands from `/home/karl/repo/noaa_particle_data`.

## Live deployment: tested 2026-11-12 UTC (November 11 local)

The stack is running on the original host-local ports. The renamed repository API,
real RustFS STS, repeatable bootstrap, native fixture, full `ns63` mirror, and
reader access have been exercised. PostgreSQL, RustFS and Polaris were restarted
together, then registration, native reads, credential refresh, direct S3 policy
checks, and full mirror verification were repeated.

| Service | Version / endpoint |
| --- | --- |
| Polaris server | Custom **1.9.0-SNAPSHOT**, `http://localhost:8181` |
| Polaris health | `http://localhost:8182/q/health` |
| Swagger UI | **5.34.1**, `http://localhost:8183` |
| Polaris admin | Custom **1.9.0-SNAPSHOT**, one-shot bootstrap, exit 0 |
| RustFS S3 | **1.0.0-beta.8**, `http://localhost:9000` |
| RustFS console | `http://localhost:9001` |
| PostgreSQL | **18.6**, internal `postgres:5432`, no published host port |

**Verification results:**

- Bucket `catalog-data`, catalog `noaa`, namespace `gps`; repositories
  `native-fixture` and `ns63`. Registration/bootstrap ran twice and again after restart.
- Dedicated `noaa-reader` application principal, `noaa_reader` principal/catalog roles.
- Native fixture: two data commits/tags, schema changes, actual S3 chunk objects.
- `ns63`: **18,732 objects / 2,919,817,038 bytes**, byte-for-byte SHA-256 verification;
  **7 branches, 6 tags, 7 reachable snapshots**, and **3,412 snapshot-array schema
  and sample checks**. Source files and all relative managed object keys preserved.
- Reader-vended STS credentials successfully read both repositories and reread
  after requesting the advertised refresh endpoint; Icechunk's picklable callback
  was exercised. Polaris HTTP `read-write` vending returned 403 for the reader.
- **Real expiry lifecycle passed** on `native-fixture`: the original session was
  rejected after its actual expiry, the retained native credential cache invoked
  its callback and acquired a new session, both fixture versions/refs matched, and
  fresh reader credentials returned identical S3 object bytes. No clock mocking or
  artificially shortened expiry was used for this live cycle.
- Direct S3 positive controls: own-prefix GET and LIST succeeded. Negative checks:
  own-prefix PUT and DELETE, sibling-prefix GET and LIST all returned
  **403 AccessDenied**, before and after restart. Only disposable test canaries
  were created/deleted; native repository metadata was not changed by these tests.
- Both fixture and `ns63` Marimo notebooks were executed/exported with real reader
  credentials. The HTML exports passed credential-value/JWT leakage checks.

**Credential-lifecycle follow-up:** this pilot now uses **900-second STS sessions**
and a **60-second credential cache**, overriding Polaris's upstream 3600/1800-second
defaults. A freshly vended session was observed with **899.677 seconds remaining**.
The real expiry-cycle result is recorded separately in
`runtime/smoke-native-fixture-expiry.json` and the private
`smoke-native-fixture-expiry-rustfs.log`; an ordinary immediate-refresh smoke may
still reuse a valid cached session.

Successful confirmatory cycle (all timestamps **2026-11-12 UTC**):

| Observation | Actual result |
| --- | --- |
| Session lifetime remaining when loaded | **899.106 seconds** |
| Wait began | **01:17:54.072** |
| Original/native-cached session expiry | **01:32:53** |
| Original static-reader S3 request after expiry | **01:32:58.003**, rejected with **400 InvalidRequest** |
| Automatic native callback obtained a new session | **01:32:58.024**, **1** callback after expiry |
| New native/fresh-reader session expiry | **01:47:58** |
| Array/ref and fresh S3 byte equality | **Passed** |
| Total wait-and-validation duration | **904.002 seconds** |

Only Polaris was recreated to apply the settings. PostgreSQL and RustFS retained
their container IDs and original start times. The generated secret files were not
rewritten. The bounded follow-up suite passed **60 tests**, plus Ruff and ty.

**Pinned-backend compatibility:** RustFS beta.8 returns HTTP **400 `InvalidRequest`**
for expired STS-key validation rather than AWS's `ExpiredToken`. The initial real
cycle renewed native credentials and preserved arrays/refs, but the standard-only
error matcher rejected that response; its log is preserved as
`smoke-native-fixture-expiry.log`. The follow-up matcher recognizes only the pinned
backend's known constant key-validation messages, with successful original reads
before expiry and fresh-session reads afterward. It never accepts an arbitrary 400.

The S3 checks establish those tested operations/prefix boundaries on this pinned
RustFS build, not a comprehensive IAM or multi-tenant security audit.

## Swagger UI

Open **http://localhost:8183**. The top dropdown selects either:

- **Polaris catalog + Icechunk repositories**, including `/icechunk-repositories`.
- **Polaris management**, covering catalogs, principals, roles, and grants.

The service uses `swaggerapi/swagger-ui:v5.34.1`, bound to loopback. A same-origin
Nginx proxy forwards `/api/` to `polaris:8181` and sets `Polaris-Realm: POLARIS`.
This makes **Try it out** work without enabling CORS on Polaris. The UI does not
preload credentials and does not persist authorization across browser refreshes.

Generate a short-lived Polaris access token using the existing reader environment:

```bash
bash deployment/with-reader.sh .venv/bin/python -m deployment.swagger token
```

Click **Authorize**, paste that token into **BearerAuth** without a `Bearer ` prefix,
then authorize and close the dialog. To list repositories, expand the GET operation
ending in `/icechunk-repositories`, click **Try it out**, set `prefix=noaa` and
`namespace=gps`, and execute. This flow was verified in a real browser with HTTP 200.
For demo writes, use `with-writer.sh` instead and namespace `xarray_demo`. The chosen
principal's existing authorization applies; management changes require appropriate
management privileges.

To prepare or refresh the local documents and start the service:

```bash
uv run --locked --group deployment python -m deployment.swagger prepare
bash deployment/compose.sh pull swagger-ui
bash deployment/compose.sh up -d --no-deps --wait swagger-ui
```

Prepare reads the sibling `polaris` checkout; override it with `--polaris-root PATH`.
It writes public documentation files to `/data1/datalake/runtime/swagger/`, which is
the only runtime directory mounted into this UI. It adapts the local copies' server
URLs to `/api/catalog` and `/api/management/v1` and exposes bearer-token authorization,
preserving anonymous operations such as token acquisition. The source OpenAPI files
in the Polaris checkout are not edited. After changing those specifications, rerun
`prepare` and reload the browser.

The UI service uses Compose profile `docs`: explicit `up ... swagger-ui` starts it;
`--profile docs up` includes it in a full-stack start after preparation. Set
`SWAGGER_PORT` in `stack.env` to change the default 8183 port. The documents are also
available directly at `/specs/catalog.json` and `/specs/management.json` on that port.

## Dependencies and images

Docker 27.2.1 / Compose 2.29.2, Python 3.14, Icechunk 2.3.1, Zarr 3 and NumPy were
used. `boto3` is now locked in the project's **`deployment` dependency group**
(tested version 1.44.1). Marimo is in `notebooks`; pytest/ruff/ty are in `dev`.

```bash
# --inexact preserves other installed optional groups, including the coordinator's Spark tools.
uv sync --frozen --group deployment --group notebooks --group dev --inexact
```

Operational/test commands below use `.venv/bin/python` so no implicit environment
sync removes other groups. An equivalent locked, non-syncing uv invocation is
`uv run --frozen --no-sync --group deployment python -m deployment.smoke`.

The coordinator built and verified these local images after the Polaris merge/rename:

| Local image | Image ID |
| --- | --- |
| `noaa/polaris:icechunk-local` | `sha256:625a1c6090b4bc63025d7175b502606f5fd254a3ed4526f1a9a5818d518ce571` |
| `noaa/polaris-admin-tool:icechunk-local` | `sha256:7741821609212a68d779897d3fc377b33e8562adf5ee670834af46bfa3f96506` |

Both also carry the corresponding `apache/...:1.9.0-SNAPSHOT` and `:latest` tags.
Compose uses only the explicit local tags, with `pull_policy: never`.
For a later **intentional** rebuild (Java 21 and Make required):

```bash
make -C /home/karl/repo/polaris build-server build-admin
docker image inspect apache/polaris:latest apache/polaris-admin-tool:latest \
  --format '{{.RepoTags}} {{.Id}} {{.Created}} {{.Config.User}}'
# Verify fresh build IDs/timestamps before applying the local deployment tags.
docker tag apache/polaris:latest noaa/polaris:icechunk-local
docker tag apache/polaris-admin-tool:latest noaa/polaris-admin-tool:icechunk-local
```

The Makefile's server/admin targets build images by default. Their application
properties specify group `apache`, names `polaris` / `polaris-admin-tool`, and
additional tag `latest`. Public image digests observed at deployment:

- PostgreSQL 18.6: `sha256:e3d24f6906d0760bf4da0dae872415391ededefad23fd471c47dc53b0ddf3c42`
- RustFS beta.8: `sha256:fa19210ac4697c79d7ccca1ec9b0eb91aebacc6691991ffb14014bb3c67e6cc3`

## 1. Host directories and generated credentials

Approved host root: **`/data1/datalake`**, not `/data1/catalog`.
The operator is UID/GID **1000:1000**. Since passwordless sudo is unavailable,
initialization used this one-shot root container, with the project mounted read-only:

```bash
ls -ld /data1 /home/karl/repo/noaa_particle_data
docker run --rm --user 0:0 --network none --read-only \
  --env PYTHONDONTWRITEBYTECODE=1 \
  --mount type=bind,src=/home/karl/repo/noaa_particle_data,dst=/work,readonly \
  --mount type=bind,src=/data1,dst=/data1 --workdir /work \
  python:3.14-slim@sha256:9aaa474097d094040649f2162a627c0049b408f52138d980916788d80f04802f \
  python -m deployment.setup --uid 1000 --gid 1000
```

The setup script creates only its deployment subtree and fails on unexpected
existing directory ownership/modes; it never recursively changes existing data.

| Host path | Container location / owner |
| --- | --- |
| `/data1/datalake/object-store/rustfs` | `/data`, `10001:10001`, mode 0750 |
| `/data1/datalake/polaris/postgres` | `/var/lib/postgresql`, `999:999`, mode 0700 |
| `/data1/datalake/runtime` | Operator-owned, mode 0700; outside the checkout |

PostgreSQL 18's PGDATA is `/var/lib/postgresql/18/docker`. RustFS beta.8 runs as
`10001:10001`; Debian PostgreSQL as `999:999`; Polaris admin as `10000:10001`.
These were used explicitly rather than changing ownership of unrelated host data.

Generated files:

- `stack.env` (0600): random database/RustFS secrets and deployment settings.
- `root-credentials.json` (0640, operator owner/group 10001): random Polaris root
  secret. Only this file is bind-mounted read-only into the admin container; the
  enclosing host runtime directory is private.
- `reader-credentials.json`, `reader.env` (0600): generated reader application
  credentials, created by HTTP bootstrap. Give the provider **only reader config**.

Setup preserves secrets on reruns and rejects configuration drift/partial state.
The runtime has a deny-all `.gitignore`; deployment-local env/runtime/credential
files are also ignored. Tools avoid printing tokens, secrets, or API response bodies.

### Host versus worker endpoints

Default clients use `http://localhost:8181` and `http://localhost:9000`, published
only on loopback. Polaris's internal storage **and STS** endpoint is separately
`http://rustfs:9000`. A worker container's `localhost` is not the host.

Before a new deployment intended for LAN/container readers, pass setup
`--public-s3 http://YOUR-HOST:9000 --polaris-url http://YOUR-HOST:8181
--bind-address 0.0.0.0` using a reachable hostname/IP. For an existing catalog,
coordinate endpoint changes explicitly; bootstrap rejects a mismatch.
`S3_PUBLIC_ENDPOINT` is vended to readers; `S3_ENDPOINT` is for host-side transfer
tools and may differ. `S3_INTERNAL_ENDPOINT` stays internal to the Compose network.

Other non-secret settings in `stack.env`: `S3_PORT`, `RUSTFS_CONSOLE_PORT`,
`POLARIS_PORT`, `POLARIS_HEALTH_PORT`, `BIND_ADDRESS`, and both local image tags.
Keep advertised URLs consistent with port bindings. A nondefault root requires
`NOAA_DEPLOYMENT_RUNTIME` or the Python tools' `--runtime` option.

## 2. Start and explicitly bootstrap the database/realm

```bash
bash deployment/compose.sh config --quiet
bash deployment/compose.sh pull postgres rustfs
bash deployment/compose.sh up -d --wait postgres rustfs
bash deployment/compose.sh exec -T postgres psql -U postgres -d POLARIS \
  -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/10-polaris-schema.sql
bash deployment/compose.sh up -d --wait polaris
# Separately tested idempotent admin invocation:
bash deployment/compose.sh run --rm --no-deps polaris-bootstrap
```

The SQL runs on initial empty PGDATA and is safe to invoke again. The custom admin
tool runs `bootstrap --credentials-file=...` before server startup, skipping an
existing realm. Both components use **relational-jdbc**, database `POLARIS`, JDBC
`currentSchema=polaris_schema`. HTTP authentication below detects root-secret drift.
The admin image emitted an ignored Mongo health configuration warning; JDBC realm
bootstrap and its idempotent rerun both exited 0.

Configuration follows the Polaris repository's `guides/rustfs/docker-compose.yml`,
`guides/assets/postgres/{docker-compose-postgres.yml,create-polaris-schema.sql}`, and
`guides/jdbc/{docker-compose.yml,docker-compose-bootstrap-db.yml}`.
Use `config --quiet`: expanded Compose output contains runtime secrets.

### Local-pilot STS lifetime and cache

Compose exposes these optional non-secret variables:

| Compose variable | Polaris feature | Local default |
| --- | --- | --- |
| `POLARIS_STORAGE_CREDENTIAL_DURATION_SECONDS` | `STORAGE_CREDENTIAL_DURATION_SECONDS` | **900 seconds** |
| `POLARIS_STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS` | `STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS` | **60 seconds** |

Use a lifetime of **at least 900 seconds**, the AWS-compatible AssumeRole minimum,
and a cache duration shorter than the credential lifetime. Overrides can be supplied
in the shell or as additional non-secret settings in `stack.env`. Existing generated
secrets and setup's root/configuration matching do not need to be rewritten: the
Compose defaults apply when these optional variables are absent.
These settings govern newly vended sessions; already-issued STS credentials retain
their original expiry.

Apply these settings to **only the owned Polaris server** (no database, RustFS or
admin-bootstrap restart):

```bash
bash deployment/compose.sh config --quiet
bash deployment/compose.sh up -d --no-deps --force-recreate --wait polaris
```

The smoke prints the actual returned expiry and remaining lifetime without keys.
Do not infer the granted duration solely from Compose configuration; existing cached
sessions or a backend's STS duration rules can affect the observed remaining time.

## 3. Idempotent registration and reader access

```bash
.venv/bin/python -m deployment.bootstrap \
  --sidecars /data1/noaa/gps_energetic_particle_data/icechunk/catalog --fixture
# Repeat the same command to verify idempotence.
```

This verifies/creates bucket ownership/region, catalog, namespace, principal, roles,
bindings, grants and repository locations. It rejects differing owned settings,
extra reader grants/bindings, conflicting identities and locations. Lost saved
reader credentials require explicit recovery, not an automatic secret rotation.

The catalog's `catalog_admin` is attached to root's `service_admin` role for content
bootstrap. The application reader gets catalog `CATALOG_READ_CONFIG` and
`NAMESPACE_LIST`, plus namespace `NAMESPACE_READ_PROPERTIES`, `TABLE_LIST`,
`TABLE_READ_PROPERTIES`, and `TABLE_READ_DATA` in `gps`. **Shared `TABLE_*` grants
are intentional** for Icechunk repositories too.

Storage uses `pathStyleAccess=true`, `kmsUnavailable=true`, `stsUnavailable=false`.
Credential vending is enabled and the credential-subscoping bypass is explicitly
false. RustFS STS uses the server's generated S3 credentials without an AWS role ARN.
KMS statements are disabled as required by the pinned RustFS integration.

Sidecars supply satellite identities only, mapping `ns63` to
`s3://catalog-data/noaa/gps/ns63/`. Registration does not initialize native storage
or copy changing release/tag/schema metadata into Polaris. Static ownership
properties identify resources managed by this setup.

### Provider/notebook environment and HTTP contract

`/data1/datalake/runtime/reader.env` contains:

| Variable | Value / meaning |
| --- | --- |
| `POLARIS_URL` | `http://localhost:8181`; append `/api/catalog` for catalog API base |
| `POLARIS_REALM` | `POLARIS` by default; set `POLARIS_REALM` in `stack.env` to bootstrap another realm |
| `POLARIS_CLIENT_ID`, `POLARIS_CLIENT_SECRET` | Generated dedicated application credentials |
| `POLARIS_SCOPE` | `PRINCIPAL_ROLE:noaa_reader` |
| `POLARIS_CATALOG`, `POLARIS_NAMESPACE` | `noaa`, `gps`; nested namespace levels are separated by `/`, e.g. `gps/particle` |
| `POLARIS_REPOSITORY` | `native-fixture`; override with `ns63` for NOAA |

- Token endpoint: `/api/catalog/v1/oauth/tokens`, client credentials flow.
- Load: `/api/catalog/polaris/v1/noaa/namespaces/gps/icechunk-repositories/<name>?access-mode=read`.
- Delegation header: `Polaris-Icechunk-Repository-Access-Delegation: vended-credentials`.
- Feature: `ENABLE_ICECHUNK_REPOSITORIES`; response field: **`repository`**.
- Renewal: repository path + `/credentials?access-mode=read`. The advertised
  `client.refresh-credentials-endpoint` is relative to `/api/catalog/`.
- Match `storage-access-configs[].prefix` to the repository root; `s3.endpoint`
  is the client-visible endpoint. There is no old table-API fallback.

## 4. Native fixture, real STS, and direct policy checks

```bash
.venv/bin/python -m deployment.fixture --initialize
.venv/bin/python -m deployment.smoke
.venv/bin/python -m deployment.smoke --repository ns63
.venv/bin/python -m deployment.policy_check
# Real expiry lifecycle, approximately 15 minutes with this pilot's defaults:
.venv/bin/python -m deployment.smoke --wait-for-expiry
```

Fixture initialization refuses unrelated nonempty storage and verifies an existing
fixture on reruns. Two native data commits/tags, `source-v1`/`source-v2`, change
`flux` from `(6, 2)` to `(6, 3)` and add `quality`. Chunk inlining is disabled.
Icechunk also has an initial empty snapshot with no Zarr root group.

The smoke uses reader-vended credentials for real array reads, then follows the
advertised renewal URL and reads again. Icechunk 2.3.1 pickles credential callbacks
with **standard pickle**: `ReaderCredentialRefresh` is an importable callable that
serializes only paths/settings, reads application credentials at invocation time,
and never serializes OAuth/STS secrets. A nested local callback does not work.

`--wait-for-expiry` retains the original reader session in a **static boto3 client**
and positively reads the native `repo` object before waiting. It holds the same
native `s3_storage` object/callback across the maximum observed session expiry,
plus a five-second clock margin. After waiting it:

1. Requests the same S3 object with the original credentials and requires an
   expiration denial (`ExpiredToken`, `ExpiredTokenException`, `RequestExpired`,
   or the pinned RustFS `InvalidRequest` key-validation response described below),
   not a missing object or generic policy/signature error.
2. Forces uncached native I/O through the retained storage object, verifies the
   automatic callback ran, and requires a different session with a future expiry.
3. Checks both fixture versions/arrays and all refs still match the original reads.
4. Calls the advertised renewal endpoint and verifies a fresh static boto3 client
   can read exactly the same native object bytes.

A bounded pre-expiry control also confirmed that reopening a repository with the
same native storage object reuses its cached credentials (callback count **1 → 1**).
The expiry test therefore exercises renewal of a retained native credential cache,
not just initial authentication with a newly constructed storage client.

The original boto3 client has explicit reader key/secret/session-token values, so
environment/root credentials and automatic SDK refresh cannot mask expiry. Reports
contain timestamps, booleans and backend error codes, never credentials. Callback
identity comparison uses an in-memory fingerprint; it is not written to reports.
In the report, top-level `refreshed_session_changed` describes the immediate
**pre-expiry** refresh. The actual lifecycle result is under `expiry_lifecycle`:
`native_session_changed=true`, `fresh_session_changed=true`, and `passed=true`.

RustFS beta.8's [`check_key_valid` / `check_claims_from_token` implementation](https://github.com/rustfs/rustfs/blob/1.0.0-beta.8/rustfs/src/auth.rs)
uses `InvalidRequest` with `check key failed` or `invalid access key is temp and expired`
for this path. The matcher requires HTTP 400, that code, and one of those exact
constant messages. Disabled accounts, mismatched tokens, signatures, missing objects,
and other `InvalidRequest` messages fail. Only categorical flags/error codes are
recorded, never arbitrary response text or credentials. Before/fresh-after positive
controls are mandatory for interpreting this backend-specific denial as expiry.

For an asynchronous run with a private log (first verify the runtime directory):

```bash
ls -ld /data1/datalake/runtime
(umask 077 && exec env PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -u \
  -m deployment.smoke --repository native-fixture --wait-for-expiry \
  > /data1/datalake/runtime/smoke-native-fixture-expiry-rustfs.log 2>&1) &
```

`policy_check` explicitly uses the vended key/secret/session token in boto3. Admin
credentials create random disposable canaries only as positive existence controls
and for cleanup. It checks own-prefix GET/LIST, denies PUT/DELETE, and denies GET/LIST
under a lookalike sibling prefix. Only `403 AccessDenied`/`Forbidden` counts as
denial; expired credentials, missing objects, and server errors do not pass.
Unexpected success fails the command without changing grants or enforcement.

## 5. Whole-repository `ns63` mirror and verification

```bash
# Inventory only; no S3 writes:
.venv/bin/python -m deployment.mirror
# Explicit copy; completed successfully for this deployment:
.venv/bin/python -m deployment.mirror --copy
# Full read-only S3 verification, also completed after the owned-stack restart:
.venv/bin/python -m deployment.mirror --verify-only
```

Source: `/data1/noaa/gps_energetic_particle_data/icechunk/ns63`. Native keys include
`repo`, `chunks/`, `manifests/`, `snapshots/`, `transactions/`, and `overwritten/`.
Icechunk 2.3.1 has no built-in copy API. Copying a current Zarr view would lose history.

The script opens the source read-only and holds a shared lock on the importer's
existing `.locks/ns63.lock`. Stop noncooperating writers/GC too. It rejects virtual
chunks, which need separate external-data handling, and copies **every file** to
its exact relative S3 key, including overwritten/unreferenced managed objects.
All transfers use S3 API calls, never RustFS's backing directory. Multipart upload
bounds memory; streaming full-object GET/SHA-256 checks verify bytes. `repo` is
published last. Native readback checks all refs/ancestry, reachable metadata, and
bounded beginning/middle/end samples for every array, then rehashes the source.

A conditional manifest under `noaa/_deployment/mirrors/` claims an initially empty
target **outside the native root**. Unclaimed occupied targets, changed manifests,
unexpected keys, and changed bytes fail. Identical partial transfers can resume;
concurrent target writers are unsupported. This is a frozen exact mirror, not a
destructive continuous sync. Keep readers off incomplete transfers.

Recorded logs/reports (all under `/data1/datalake/runtime`):

- `mirror-copy.log`: initial full-copy and verification result.
- `mirror-after-restart.log`, `mirror-ns63.json`: full post-restart verification.
- `smoke-native-fixture.json`, `smoke-ns63.json`: read/refresh coverage, no credentials.
- `smoke-native-fixture-expiry.json`, `smoke-native-fixture-expiry-rustfs.log`: separate
  real expiry-cycle evidence; ordinary smoke reruns do not overwrite this report.
- `smoke-native-fixture-expiry.log`: retained first-cycle evidence showing the
  standard-only error-code mismatch despite successful native renewal.
- `s3-policy-report.json`: direct S3 positive/negative results.

## 6. Native HTTP → Icechunk → Zarr notebook

```bash
bash deployment/with-reader.sh .venv/bin/python -m marimo edit notebooks/polaris_icechunk.py
bash deployment/with-reader.sh env POLARIS_REPOSITORY=ns63 \
  .venv/bin/python -m marimo edit notebooks/polaris_icechunk.py

# These execute the notebook with real reader credentials and save private HTML exports:
bash deployment/with-reader.sh .venv/bin/python -m marimo export html \
  notebooks/polaris_icechunk.py -o /data1/datalake/runtime/polaris-fixture.html --force
bash deployment/with-reader.sh env POLARIS_REPOSITORY=ns63 \
  .venv/bin/python -m marimo export html notebooks/polaris_icechunk.py \
  -o /data1/datalake/runtime/polaris-ns63.html --force
.venv/bin/python -m deployment.check_exports \
  /data1/datalake/runtime/polaris-fixture.html /data1/datalake/runtime/polaris-ns63.html
```

The educational notebook shows explicit OAuth/Polaris HTTP, `s3_storage`,
`Repository.open`, native tags, `readonly_session`, `zarr.open_group`, schemas and
bounded samples, with no NOAA/provider reader wrapper. It explicitly renews over
HTTP and reopens the **same pinned snapshot**, avoiding an unpicklable notebook-local
automatic callback. Rerun opening cells if the interactive session outlives its STS
credentials. Exports are checked for known credential values and JWT-shaped strings.

## Xarray create/update notebook and demo writer

The write tutorial uses a separate namespace, principal, and role:
`noaa.xarray_demo`, `noaa-xarray-writer`, and `noaa_xarray_writer`.
Provision these after the ordinary catalog bootstrap:

```bash
uv run --locked python -m deployment.bootstrap_writer
bash deployment/with-writer.sh uv run --locked --group notebooks \
  marimo edit notebooks/polaris_xarray_write.py
```

Writer credentials are generated by Polaris, saved in the private runtime directory,
and loaded from `writer.env`. The role has namespace-scoped create, metadata-read,
data-read and data-write privileges. The shared `TABLE_*` vocabulary applies to
Icechunk repositories too. It has no data-write grant on `noaa.gps`.

The notebook's two run buttons register/create `v1`, then write/commit `v2` using
freshly vended `access-mode=read-write` credentials. It shows `xr.Dataset.to_zarr`
writing through `writable_session.store` and verifies both versions with
`xr.open_zarr(readonly_session.store)`. The second version changes flux values and
adds a quality variable. Registration persists at one location while native
Icechunk tags/snapshots preserve the two datasets.

Each fresh notebook session generates a new `xarray-demo-...` name. An explicit
`POLARIS_REPOSITORY=xarray-demo-...` reopens a previous demo and verifies/reuses
the two tags. For automation, `marimo export html ... -- --run-writes` explicitly
executes both buttons' operations. The opt-in write test creates a small demo
repository, verifies both versions and repeat execution, and checks that this
writer cannot obtain write credentials for `noaa.gps.ns63`:

```bash
NOAA_LIVE_WRITE_TESTS=1 bash deployment/with-writer.sh \
  uv run --locked --group notebooks python -m pytest tests/test_live_xarray_write.py -q
```

## 7. Offline checks and owned-stack durability

```bash
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest deployment/tests -q
.venv/bin/ruff check deployment notebooks/polaris_icechunk.py
.venv/bin/ty check deployment notebooks/polaris_icechunk.py
.venv/bin/python -m marimo check notebooks/polaris_icechunk.py
bash -n deployment/compose.sh deployment/with-reader.sh

# Tested restart sequence; affects only this Compose project's three long-running services:
bash deployment/compose.sh restart --timeout 30 postgres rustfs polaris
bash deployment/compose.sh up -d --wait polaris
.venv/bin/python -m deployment.bootstrap \
  --sidecars /data1/noaa/gps_energetic_particle_data/icechunk/catalog --fixture
.venv/bin/python -m deployment.fixture
.venv/bin/python -m deployment.smoke
.venv/bin/python -m deployment.smoke --repository ns63
.venv/bin/python -m deployment.policy_check
.venv/bin/python -m deployment.mirror --verify-only
bash deployment/compose.sh ps -a
```

Offline tests use dummy Compose values and temporary native repositories, not host
data/services. The live commands above are separate integration checks. The
coordinator handles the final integrated provider/Spark read with the reader config.

`bash deployment/compose.sh down` preserves bind-mounted data. Back up database,
object-store data and runtime credentials together. No bulk cleanup/delete command
is provided, and no unrelated containers or host paths are part of this stack.
