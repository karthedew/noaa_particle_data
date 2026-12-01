"""Provision the xarray notebook's writer in a dedicated demo namespace."""

import argparse
import json
from pathlib import Path

from deployment.bootstrap import (
    MANAGEMENT,
    ensure,
    grants,
    optional_get,
    require_match,
    role_binding,
)
from deployment.common import (
    RUNTIME,
    Polaris,
    env_text,
    load_env,
    private_write,
    root_client,
    segment,
)

WRITER = "noaa-xarray-writer"
ROLE = "noaa_xarray_writer"
NAMESPACE = "xarray_demo"
OWNER = {"managed-by": "noaa-xarray-write-demo"}


def bootstrap_writer(api, config, runtime):
    catalog = segment(config["CATALOG"])
    catalog_path = f"{MANAGEMENT}/catalogs/{catalog}"
    # The ordinary datalake bootstrap creates the catalog and its storage integration.
    api.request("GET", catalog_path)
    namespaces = f"/api/catalog/v1/{catalog}/namespaces"
    ensure(api, namespaces + "/" + NAMESPACE, namespaces,
           {"namespace": [NAMESPACE], "properties": OWNER},
           {"namespace": [NAMESPACE], "properties": {
               **OWNER,
               "location": f"s3://{config['S3_BUCKET']}/{config['CATALOG']}/{NAMESPACE}/",
           }})

    principal_path = f"{MANAGEMENT}/principals/{WRITER}"
    credentials_path = runtime / "writer-credentials.json"
    principal = optional_get(api, principal_path)
    expected = {"name": WRITER, "properties": OWNER}
    if principal is None:
        if credentials_path.exists():
            raise ValueError("Saved writer credentials exist without their principal")
        response = api.request("POST", f"{MANAGEMENT}/principals", {"principal": expected})
        private_write(credentials_path, json.dumps(response["credentials"]) + "\n")
        principal = api.request("GET", principal_path)
    require_match(principal, expected, "writer principal")
    if not credentials_path.exists():
        raise ValueError("Writer exists but saved credentials are missing; recover explicitly")
    credentials = json.loads(credentials_path.read_text())
    require_match(principal, {"clientId": credentials["clientId"]}, "writer identity")

    principal_role = f"{MANAGEMENT}/principal-roles/{ROLE}"
    catalog_role = f"{catalog_path}/catalog-roles/{ROLE}"
    role = {"name": ROLE, "properties": OWNER}
    ensure(api, principal_role, f"{MANAGEMENT}/principal-roles", {"principalRole": role},
           {**role, "federated": False})
    ensure(api, catalog_role, f"{catalog_path}/catalog-roles", {"catalogRole": role}, role)
    desired: list[dict] = [{"type": "catalog", "privilege": p}
                           for p in ("CATALOG_READ_CONFIG", "NAMESPACE_LIST")]
    desired += [{"type": "namespace", "namespace": [NAMESPACE], "privilege": p}
                for p in ("NAMESPACE_READ_PROPERTIES", "TABLE_LIST", "TABLE_CREATE",
                          "TABLE_READ_PROPERTIES", "TABLE_READ_DATA", "TABLE_WRITE_DATA")]
    grants(api, catalog_role + "/grants", desired)
    role_binding(api, principal_role + f"/catalog-roles/{catalog}", ROLE, "catalogRole")
    role_binding(api, principal_path + "/principal-roles", ROLE, "principalRole")
    Polaris(config["POLARIS_URL"], credentials["clientId"], credentials["clientSecret"],
            f"PRINCIPAL_ROLE:{ROLE}").authenticate()
    private_write(runtime / "writer.env", env_text({
        "POLARIS_URL": config["POLARIS_URL"],
        "POLARIS_REALM": config.get("POLARIS_REALM", "POLARIS"),
        "POLARIS_CLIENT_ID": credentials["clientId"],
        "POLARIS_CLIENT_SECRET": credentials["clientSecret"],
        "POLARIS_SCOPE": f"PRINCIPAL_ROLE:{ROLE}",
        "POLARIS_CATALOG": config["CATALOG"], "POLARIS_NAMESPACE": NAMESPACE,
    }))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, default=RUNTIME)
    args = parser.parse_args()
    config = load_env(args.runtime / "stack.env")
    bootstrap_writer(root_client(config, args.runtime), config, args.runtime)
    print(f"Writer ready in {config['CATALOG']}.{NAMESPACE}; environment: "
          f"{args.runtime / 'writer.env'}")


if __name__ == "__main__":
    main()
