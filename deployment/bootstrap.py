"""Idempotent S3 bucket, Polaris access, and location-only repository registration."""

import argparse
import json
import re
from pathlib import Path

from deployment.common import (
    OWNER,
    RUNTIME,
    SIDECARS,
    ApiError,
    Polaris,
    env_text,
    load_env,
    location,
    namespace_levels,
    namespace_segment,
    private_write,
    realm,
    repository_path,
    root_client,
    s3_client,
    segment,
)

MANAGEMENT = "/api/management/v1"
READER = "noaa-reader"
ROLE = "noaa_reader"


def require_match(actual, expected, context):
    """Compare owned fields, permitting server-assigned IDs, timestamps and versions."""
    if not isinstance(actual, dict):
        raise ValueError(f"Existing resource mismatch: {context}")
    for key, value in expected.items():
        if isinstance(value, dict):
            require_match(actual.get(key, {}), value, f"{context}.{key}")
        elif key == "location" and isinstance(value, str):
            if actual.get(key, "").rstrip("/") != value.rstrip("/"):
                raise ValueError(f"Existing resource mismatch: {context}.{key}")
        elif actual.get(key) != value:
            # Values can be secrets: report the field, never its value.
            raise ValueError(f"Existing resource mismatch: {context}.{key}")


def optional_get(api, path):
    try:
        return api.request("GET", path)
    except ApiError as error:
        if error.status != 404:
            raise
        return None


def ensure(api, path, collection, body, expected, response_key=None):
    existing = optional_get(api, path)
    if existing is None:
        try:
            api.request("POST", collection, body)
        except ApiError as error:
            if error.status != 409:
                raise
        existing = api.request("GET", path)
    if response_key:
        if response_key not in existing:
            raise ValueError(f"API contract mismatch: expected '{response_key}' in {path}")
        existing = existing[response_key]
    require_match(existing, expected, path)
    return existing


def grants(api, path, desired, *, exact=True):
    current = api.request("GET", path)["grants"]
    if exact and any(g not in desired for g in current):
        raise ValueError(f"Unexpected grants on managed reader role: {path}")
    for grant in desired:
        if grant not in current:
            api.request("PUT", path, {"grant": grant})
    after = api.request("GET", path)["grants"]
    if any(g not in after for g in desired) or (exact and any(g not in desired for g in after)):
        raise ValueError("Grant reconciliation failed")


def role_binding(api, path, role, key, *, exact=True):
    existing = {r["name"] for r in api.request("GET", path)["roles"]}
    if exact and existing - {role}:
        raise ValueError(f"Unexpected role binding: {path}")
    if role not in existing:
        api.request("PUT", path, {key: {"name": role}})
    after = {r["name"] for r in api.request("GET", path)["roles"]}
    if role not in after or (exact and after != {role}):
        raise ValueError("Role binding reconciliation failed")


def ensure_bucket(s3, config):
    bucket = config["S3_BUCKET"]
    # ListBuckets proves ownership; HeadBucket alone is ambiguous on an existing bucket.
    owned = {b["Name"] for b in s3.list_buckets()["Buckets"]}
    if bucket not in owned:
        args = {"Bucket": bucket}
        if config["S3_REGION"] != "us-east-1":
            args["CreateBucketConfiguration"] = {"LocationConstraint": config["S3_REGION"]}
        s3.create_bucket(**args)
    region = s3.get_bucket_location(Bucket=bucket).get("LocationConstraint") or "us-east-1"
    if region != config["S3_REGION"]:
        raise ValueError("Existing bucket region mismatch")


def catalog_definition(config):
    root = f"s3://{config['S3_BUCKET']}/{config['CATALOG']}/"
    return {
        "name": config["CATALOG"], "type": "INTERNAL",
        "properties": {
            **OWNER, "default-base-location": root,
            "polaris.config.allow.client-specified.table.location": "true",
            "polaris.config.enable.credential.vending": "true",
            "polaris.config.allow.overlapping.table.location": "false",
            "polaris.config.allow.unstructured.table.location": "false",
        },
        "storageConfigInfo": {
            "storageType": "S3", "allowedLocations": [root],
            "endpoint": config["S3_PUBLIC_ENDPOINT"],
            "endpointInternal": config["S3_INTERNAL_ENDPOINT"],
            "stsEndpoint": config["S3_INTERNAL_ENDPOINT"],
            "region": config["S3_REGION"], "pathStyleAccess": True,
            "kmsUnavailable": True, "stsUnavailable": False,
        },
    }


def discovered_satellites(sidecars):
    result = []
    if not sidecars.is_dir():
        raise ValueError("NOAA sidecar directory does not exist")
    for path in sorted(sidecars.glob("*.json")):
        data = json.loads(path.read_text())
        name = data.get("satellite", "")
        if not re.fullmatch(r"ns[0-9]+", name) or path.stem != name:
            raise ValueError(f"Satellite identity mismatch in {path.name}")
        result.append(name)
    return result


def register(api, config, name):
    expected = {"name": name, "location": location(config, name), "properties": OWNER}
    path = repository_path(config, name)
    # No delegation header: registration does not initialize or mutate native storage.
    ensure(api, path, path.rsplit("/", 1)[0], expected, expected, "repository")


def ensure_reader(api, config, runtime):
    path = f"{MANAGEMENT}/principals/{READER}"
    principal = optional_get(api, path)
    credentials_path = runtime / "reader-credentials.json"
    expected = {"name": READER, "properties": OWNER}
    if principal is None:
        if credentials_path.exists():
            raise ValueError("Reader state exists but principal is missing; inspect before retry")
        response = api.request("POST", f"{MANAGEMENT}/principals", {"principal": expected})
        private_write(credentials_path, json.dumps(response["credentials"]) + "\n")
        principal = api.request("GET", path)
    require_match(principal, expected, "reader principal")
    if not credentials_path.exists():
        raise ValueError("Reader exists but its saved credentials are missing; recover explicitly")
    credentials = json.loads(credentials_path.read_text())
    require_match(principal, {"clientId": credentials["clientId"]}, "reader identity")
    env = {
        "POLARIS_URL": config["POLARIS_URL"], "POLARIS_REALM": realm(config),
        "POLARIS_CLIENT_ID": credentials["clientId"],
        "POLARIS_CLIENT_SECRET": credentials["clientSecret"],
        "POLARIS_SCOPE": f"PRINCIPAL_ROLE:{ROLE}",
        "POLARIS_CATALOG": config["CATALOG"], "POLARIS_NAMESPACE": config["NAMESPACE"],
        "POLARIS_REPOSITORY": "native-fixture",
    }
    return env


def bootstrap(api, config, runtime, names):
    catalog = segment(config["CATALOG"])
    cat_path = f"{MANAGEMENT}/catalogs/{catalog}"
    definition = catalog_definition(config)
    ensure(api, cat_path, f"{MANAGEMENT}/catalogs", {"catalog": definition}, definition)
    # Root's service_admin is a management role; explicitly attach catalog content access.
    grants(api, f"{cat_path}/catalog-roles/catalog_admin/grants",
           [{"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}], exact=False)
    role_binding(api, f"{MANAGEMENT}/principal-roles/service_admin/catalog-roles/{catalog}",
                 "catalog_admin", "catalogRole", exact=False)
    namespace_path = f"/api/catalog/v1/{catalog}/namespaces"
    levels = namespace_levels(config)
    # A nested namespace needs its parents first. Let Polaris assign each path structurally,
    # then check it matches the plan.
    for depth in range(1, len(levels) + 1):
        prefix = levels[:depth]
        ns_location = f"s3://{config['S3_BUCKET']}/{config['CATALOG']}/{'/'.join(prefix)}/"
        ensure(api, namespace_path + "/" + namespace_segment(prefix), namespace_path,
               {"namespace": prefix, "properties": OWNER},
               {"namespace": prefix, "properties": {**OWNER, "location": ns_location}})

    reader_env = ensure_reader(api, config, runtime)
    principal_role = f"{MANAGEMENT}/principal-roles/{ROLE}"
    role = {"name": ROLE, "properties": OWNER}
    ensure(api, principal_role, f"{MANAGEMENT}/principal-roles", {"principalRole": role},
           {**role, "federated": False})
    catalog_role = f"{cat_path}/catalog-roles/{ROLE}"
    ensure(api, catalog_role, f"{cat_path}/catalog-roles", {"catalogRole": role}, role)
    desired: list[dict] = [{"type": "catalog", "privilege": p}
                          for p in ("CATALOG_READ_CONFIG", "NAMESPACE_LIST")]
    desired += [{"type": "namespace", "namespace": levels, "privilege": p}
                for p in ("NAMESPACE_READ_PROPERTIES", "TABLE_LIST", "TABLE_READ_PROPERTIES",
                          "TABLE_READ_DATA")]
    grants(api, catalog_role + "/grants", desired)
    role_binding(api, principal_role + f"/catalog-roles/{catalog}", ROLE, "catalogRole")
    role_binding(api, f"{MANAGEMENT}/principals/{READER}/principal-roles", ROLE, "principalRole")
    for name in names:
        register(api, config, name)
    # Authenticate on every run: detects changed/lost credentials, including realm mismatches.
    Polaris(reader_env["POLARIS_URL"], reader_env["POLARIS_CLIENT_ID"],
            reader_env["POLARIS_CLIENT_SECRET"], reader_env["POLARIS_SCOPE"],
            realm=realm(config)).authenticate()
    private_write(runtime / "reader.env", env_text(reader_env))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, default=RUNTIME)
    parser.add_argument("--sidecars", type=Path, help=f"Discover satellites, e.g. {SIDECARS}")
    parser.add_argument("--fixture", action="store_true", help="Register native-fixture location")
    args = parser.parse_args()
    names = discovered_satellites(args.sidecars) if args.sidecars else []
    if args.fixture:
        names.append("native-fixture")
    config = load_env(args.runtime / "stack.env")
    api = root_client(config, args.runtime)
    api.authenticate()
    ensure_bucket(s3_client(config), config)
    bootstrap(api, config, args.runtime, names)
    print(f"Bootstrap verified; {len(names)} repository locations registered.")
    print(f"Reader environment saved privately to {args.runtime / 'reader.env'}")


if __name__ == "__main__":
    main()
