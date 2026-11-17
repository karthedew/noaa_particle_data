"""Prepare local Swagger specs, or print a token using the selected principal's environment."""

import argparse
import copy
import json
import os
from pathlib import Path

from deployment.common import RUNTIME, Polaris, private_write

HTTP_METHODS = {"get", "put", "post", "delete", "options", "head", "patch", "trace"}


def local_spec(document, server):
    """Adapt routing/auth documentation for the local proxy, preserving public operations."""
    result = copy.deepcopy(document)
    result["servers"] = [{"url": server, "description": "Local Polaris via Swagger UI proxy"}]
    result.setdefault("components", {})["securitySchemes"] = {
        "BearerAuth": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT",
                       "description": "Paste a Polaris access token (without the Bearer prefix)."},
    }
    operations = [result]
    for item in result["paths"].values():
        operations.extend(value for key, value in item.items() if key in HTTP_METHODS)
    for operation in operations:
        if "security" in operation:
            # [] and {} retain their OpenAPI anonymous-access meanings, notably for OAuth.
            security = []
            for requirement in operation["security"]:
                mapped = {"BearerAuth": []} if requirement else {}
                if mapped not in security:
                    security.append(mapped)
            operation["security"] = security
    return result


def prepare(polaris_root, output):
    import yaml

    sources = (
        ("catalog", "spec/generated/bundled-polaris-catalog-service.yaml", "/api/catalog"),
        ("management", "spec/polaris-management-service.yml", "/api/management/v1"),
    )
    rendered = {}
    for name, relative_path, server in sources:
        document = yaml.safe_load((polaris_root / relative_path).read_text())
        rendered[name] = local_spec(document, server)
    output.mkdir(mode=0o755, exist_ok=True)
    output.chmod(0o755)
    for name, document in rendered.items():
        private_write(output / f"{name}.json", json.dumps(document, indent=2, default=str) + "\n",
                      mode=0o644)
    print(f"Prepared catalog and management OpenAPI documents in {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    setup = commands.add_parser("prepare", help="Generate local copies of the specifications")
    setup.add_argument("--polaris-root", type=Path,
                       default=Path(__file__).resolve().parents[2] / "polaris")
    setup.add_argument("--output", type=Path, default=RUNTIME / "swagger")
    commands.add_parser("token", help="Print a token for the selected reader/writer principal")
    args = parser.parse_args()
    if args.command == "prepare":
        prepare(args.polaris_root, args.output)
    else:
        api = Polaris(os.environ["POLARIS_URL"], os.environ["POLARIS_CLIENT_ID"],
                      os.environ["POLARIS_CLIENT_SECRET"], os.environ["POLARIS_SCOPE"],
                      os.environ.get("POLARIS_REALM", "POLARIS"))
        api.authenticate()
        print(api.token)


if __name__ == "__main__":
    main()
