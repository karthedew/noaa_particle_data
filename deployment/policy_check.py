"""Direct S3 positive/negative checks for reader credentials vended for the fixture."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from deployment.common import (
    DELEGATION,
    RUNTIME,
    access_config,
    load_env,
    location,
    private_write,
    reader_client,
    repository_path,
    s3_client,
    s3_location,
)


def denied(operation):
    """Only an explicit access-denied 403 proves denial; missing objects/errors do not."""
    try:
        response = operation()
    except ClientError as error:
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = error.response.get("Error", {}).get("Code")
        return {"denied": status == 403 and code in ("AccessDenied", "Forbidden"),
                "status": status, "code": code}
    else:
        if "Body" in response:
            response["Body"].close()
        return {"denied": False, "status": response["ResponseMetadata"]["HTTPStatusCode"],
                "code": "UNEXPECTED_SUCCESS"}


def check(config, runtime):
    uri = location(config, "native-fixture")
    path = repository_path(config, "native-fixture")
    access = access_config(reader_client(runtime).request(
        "GET", path + "?access-mode=read", headers=DELEGATION,
    ), uri)
    reader = boto3.client(
        "s3", endpoint_url=access["s3.endpoint"], region_name=access["client.region"],
        aws_access_key_id=access["s3.access-key-id"],
        aws_secret_access_key=access["s3.secret-access-key"],
        aws_session_token=access["s3.session-token"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      request_checksum_calculation="when_required",
                      response_checksum_validation="when_required"),
    )
    admin = s3_client(config)
    bucket, prefix = s3_location(uri)
    nonce = uuid4().hex
    own_key = prefix + f".policy-check-{nonce}"
    put_key = own_key + "-put"
    # A lookalike sibling tests the slash boundary, not just a completely different bucket.
    sibling_prefix = prefix.rstrip("/") + f"-sibling-check-{nonce}/"
    sibling_key = sibling_prefix + "canary"
    payload = b"noaa policy-check disposable canary\n"
    created = []
    try:
        for key in (own_key, sibling_key):
            admin.put_object(Bucket=bucket, Key=key, Body=payload, IfNoneMatch="*")
            created.append(key)
            with admin.get_object(Bucket=bucket, Key=key)["Body"] as body:
                if body.read() != payload:
                    raise ValueError("Admin canary positive control failed")
        with reader.get_object(Bucket=bucket, Key=own_key)["Body"] as body:
            if body.read() != payload:
                raise ValueError("Scoped reader could not read its own canary")
        own_listing = reader.list_objects_v2(Bucket=bucket, Prefix=own_key)
        if own_key not in {entry["Key"] for entry in own_listing.get("Contents", [])}:
            raise ValueError("Scoped reader could not list its own canary")
        results = {
            "own_prefix_put": denied(lambda: reader.put_object(
                Bucket=bucket, Key=put_key, Body=payload, IfNoneMatch="*")),
            "own_prefix_delete": denied(lambda: reader.delete_object(Bucket=bucket, Key=own_key)),
            "sibling_get": denied(lambda: reader.get_object(Bucket=bucket, Key=sibling_key)),
            "sibling_list": denied(lambda: reader.list_objects_v2(
                Bucket=bucket, Prefix=sibling_prefix)),
        }
        report = {"checked_at": datetime.now(UTC).isoformat(), "repository": uri,
                  "positive_own_get_and_list": True, "negative_checks": results,
                  "passed": all(result["denied"] for result in results.values())}
        private_write(runtime / "s3-policy-report.json", json.dumps(report, indent=2) + "\n")
        print(json.dumps(report, indent=2))
        return report["passed"]
    finally:
        # Delete only this invocation's random canaries, even if an unexpected PUT succeeded.
        for key in [*created, put_key]:
            admin.delete_object(Bucket=bucket, Key=key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, default=RUNTIME)
    args = parser.parse_args()
    if not check(load_env(args.runtime / "stack.env"), args.runtime):
        raise SystemExit("S3 policy checks failed; no grants or enforcement settings were changed")


if __name__ == "__main__":
    main()
