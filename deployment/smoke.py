"""Live reader-principal HTTP -> real STS -> native Icechunk/Zarr smoke check."""

import argparse
import hashlib
import json
import time
from datetime import UTC, datetime
from pathlib import Path

import boto3
import icechunk
import numpy as np
import zarr
from botocore.config import Config
from botocore.exceptions import ClientError

from deployment.common import (
    DELEGATION,
    RUNTIME,
    ApiError,
    ReaderCredentialRefresh,
    access_config,
    load_env,
    location,
    native_credentials,
    private_write,
    reader_client,
    repository_path,
    s3_location,
)
from deployment.native import refs, verify_fixture


def utc_timestamp(seconds):
    return datetime.fromtimestamp(seconds, UTC).isoformat()


def vended_s3_client(access, credentials=None):
    """Static reader session only: boto3 cannot fall back to root/env or refresh this client."""
    credentials = credentials or native_credentials(access)
    return boto3.client(
        "s3", endpoint_url=access["s3.endpoint"], region_name=access["client.region"],
        aws_access_key_id=credentials.access_key_id,
        aws_secret_access_key=credentials.secret_access_key,
        aws_session_token=credentials.session_token,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      retries={"max_attempts": 0}, connect_timeout=10, read_timeout=30),
    )


def read_object_digest(client, bucket, key):
    with client.get_object(Bucket=bucket, Key=key)["Body"] as body:
        return hashlib.file_digest(body, "sha256").hexdigest()


def expired_session_denial(client, bucket, key, expires_at):
    """Check a formerly working session after expiry; never accept arbitrary HTTP errors."""
    if time.time() <= expires_at:
        raise ValueError("Original STS session has not reached its declared expiry")
    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except ClientError as error:
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = error.response.get("Error", {}).get("Code")
        standard = status in (400, 401, 403) and code in (
            "ExpiredToken", "ExpiredTokenException", "RequestExpired",
        )
        # Pinned RustFS beta.8 auth.rs maps an expired STS key to InvalidRequest.
        # Accept only its known constant messages, with the positive before/fresh-after
        # controls in smoke(); never log an arbitrary backend response message.
        message = error.response.get("Error", {}).get("Message", "")
        rustfs_sts_denial = status == 400 and code == "InvalidRequest" and message in (
            "check key failed", "invalid access key is temp and expired",
        )
        return {"denied": standard or rustfs_sts_denial,
                "standard_expiration_code": standard,
                "rustfs_sts_key_validation_denial": rustfs_sts_denial,
                "http_status": status, "code": code,
                "checked_at": utc_timestamp(time.time())}
    else:
        response["Body"].close()
        return {"denied": False,
                "http_status": response["ResponseMetadata"]["HTTPStatusCode"],
                "code": "UNEXPECTED_SUCCESS", "checked_at": utc_timestamp(time.time())}


def validate_native_renewal(calls_before, session_before, expiry_before):
    if ReaderCredentialRefresh.calls <= calls_before:
        raise ValueError("Expected automatic credentials callback after STS expiry")
    if ReaderCredentialRefresh.last_session_fingerprint == session_before:
        raise ValueError("Native callback returned the original session after expiry")
    if ReaderCredentialRefresh.last_expiry_ms / 1000 <= max(time.time(), expiry_before):
        raise ValueError("Native callback returned stale/expired credentials")


def smoke(api, config, name, wait_for_expiry=False, runtime=RUNTIME):
    path, uri = repository_path(config, name), location(config, name)
    loaded = api.request("GET", path + "?access-mode=read", headers=DELEGATION)
    if loaded.get("repository", {}).get("location") != uri:
        raise ValueError("Repository API/registration location mismatch")
    first = access_config(loaded, uri)
    original_expiry = int(first["s3.session-token-expires-at-ms"]) / 1000
    observed_ttl = round(original_expiry - time.time(), 3)
    print(f"Original vended STS session: {observed_ttl}s remaining; "
          f"expires {utc_timestamp(original_expiry)}", flush=True)
    refresh_path = "/api/catalog/" + first["client.refresh-credentials-endpoint"].lstrip("/")
    if refresh_path != path + "/credentials?access-mode=read":
        raise ValueError("Unexpected credential refresh path")
    bucket, prefix = s3_location(uri)
    refresh = ReaderCredentialRefresh(runtime, refresh_path, uri,
                                      first["s3.endpoint"], first["client.region"])
    initial_calls = ReaderCredentialRefresh.calls

    def storage(credentials=None):
        options = {"get_credentials": refresh} if credentials is None else {
            "access_key_id": credentials.access_key_id,
            "secret_access_key": credentials.secret_access_key,
            "session_token": credentials.session_token,
            "expires_after": credentials.expires_after,
        }
        return icechunk.s3_storage(
            bucket=bucket, prefix=prefix, region=first["client.region"],
            endpoint_url=first["s3.endpoint"], allow_http=first["s3.endpoint"].startswith("http://"),
            force_path_style=True, **options,
        )

    # Actually exercise the credentials in the original delegated load response.
    def probe(repository):
        if name == "native-fixture":
            verify_fixture(repository)
        tags = sorted(repository.list_tags())
        if not tags:
            raise ValueError("Expected at least one native source tag")
        group = zarr.open_group(repository.readonly_session(tag=tags[-1]).store, mode="r")
        arrays = {path: node for path, node in group.members(max_depth=None)
                  if isinstance(node, zarr.Array)}
        if not arrays:
            raise ValueError("Expected native Zarr arrays")
        array = arrays[sorted(arrays)[0]]
        return np.asarray(array[tuple(slice(0, min(2, n)) for n in array.shape)])

    original = icechunk.Repository.open(storage(native_credentials(first)))
    before, sample = refs(original), probe(original)
    # Then exercise the documented refresh URL and Icechunk's refreshable credentials callback.
    refreshing_storage = storage()
    repo = icechunk.Repository.open(refreshing_storage)
    np.testing.assert_array_equal(probe(repo), sample)
    renewed = refresh()
    reopened = icechunk.Repository.open(storage(renewed))
    if refs(reopened) != before:
        raise ValueError("Native refs changed across credential refresh")
    np.testing.assert_array_equal(probe(reopened), sample)
    lifecycle = None
    if wait_for_expiry:
        # Positive control uses the ORIGINAL reader session and an existing immutable-test root.
        original_s3 = vended_s3_client(first)
        key = prefix + "repo"
        original_digest = read_object_digest(original_s3, bucket, key)
        count = ReaderCredentialRefresh.calls
        session_before = ReaderCredentialRefresh.last_session_fingerprint
        callback_expiry = ReaderCredentialRefresh.last_expiry_ms / 1000
        # Cover all sessions already installed/observed, plus five seconds of clock margin.
        expiry = max(original_expiry, callback_expiry, renewed.expires_after.timestamp())
        wait_started = time.time()
        print(f"Waiting until {utc_timestamp(expiry + 5)} "
              f"({max(0, expiry + 5 - wait_started):.1f}s) for real STS expiration...", flush=True)
        time.sleep(max(0, expiry + 5 - time.time()))
        expired = expired_session_denial(original_s3, bucket, key, original_expiry)
        original_s3.close()
        print(f"Expired original session result: {json.dumps(expired)}", flush=True)
        calls_after_wait = ReaderCredentialRefresh.calls
        # Reuse the SAME Storage object/callback across expiry. Repository.open forces
        # uncached I/O; recreating s3_storage here would only test a new initial login.
        repo = icechunk.Repository.open(refreshing_storage)
        np.testing.assert_array_equal(probe(repo), sample)
        if refs(repo) != before:
            raise ValueError("Native refs changed across real credential expiry")
        validate_native_renewal(count, session_before, callback_expiry)
        native_calls = ReaderCredentialRefresh.calls - calls_after_wait
        total_native_calls = ReaderCredentialRefresh.calls - count
        native_expiry = ReaderCredentialRefresh.last_expiry_ms / 1000
        native_obtained_at = ReaderCredentialRefresh.last_obtained_at
        # Explicit advertised-endpoint renewal, then a direct S3 positive control on SAME key.
        fresh = refresh()
        fresh_s3 = vended_s3_client(first, fresh)
        try:
            if read_object_digest(fresh_s3, bucket, key) != original_digest:
                raise ValueError("Fresh STS session returned different native repository bytes")
        finally:
            fresh_s3.close()
        if fresh.access_key_id == first["s3.access-key-id"]:
            raise ValueError("Advertised refresh endpoint returned the original expired session")
        lifecycle = {
            "wait_started_at": utc_timestamp(wait_started),
            "wait_elapsed_seconds": round(time.time() - wait_started, 3),
            "original_expires_at": utc_timestamp(original_expiry),
            "native_cached_expires_at": utc_timestamp(callback_expiry),
            "expired_original_s3": expired,
            "automatic_callback_calls_after_expiry": native_calls,
            "automatic_callback_calls_during_wait_and_read": total_native_calls,
            "native_callback_obtained_at": utc_timestamp(native_obtained_at),
            "native_renewed_expires_at": utc_timestamp(native_expiry),
            "native_session_changed": True, "native_arrays_and_refs_equal": True,
            "fresh_session_changed": True, "fresh_s3_read_equal": True,
            "fresh_expires_at": fresh.expires_after.isoformat(),
            "completed_at": utc_timestamp(time.time()), "passed": expired["denied"],
        }
    # This checks Polaris authorization, not S3 policy isolation.
    try:
        api.request("GET", path + "/credentials?access-mode=read-write")
    except ApiError as error:
        if error.status != 403:
            raise
    else:
        raise ValueError("Reader principal unexpectedly received write credentials")
    changed = renewed.access_key_id != first["s3.access-key-id"]
    report = {"repository": name, "refs": before,
              "original_observed_ttl_seconds": observed_ttl,
              "original_expires_at": utc_timestamp(original_expiry),
              "refresh_callback_calls": ReaderCredentialRefresh.calls - initial_calls,
              "refreshed_session_changed": changed, "real_expiration_wait_tested": wait_for_expiry,
              "expiry_lifecycle": lifecycle, "passed": lifecycle is None or lifecycle["passed"]}
    if report["passed"]:
        print(f"PASS: {name}: STS reads, refresh, native arrays, HTTP write-vending denial.")
    print(f"Refresh coverage: {json.dumps({k: v for k, v in report.items() if k != 'refs'})}")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, default=RUNTIME)
    parser.add_argument("--repository", default="native-fixture")
    parser.add_argument("--wait-for-expiry", action="store_true")
    args = parser.parse_args()
    config = load_env(args.runtime / "stack.env")
    report = smoke(reader_client(args.runtime), config, args.repository,
                   args.wait_for_expiry, args.runtime)
    suffix = "-expiry" if args.wait_for_expiry else ""
    private_write(args.runtime / f"smoke-{args.repository}{suffix}.json",
                  json.dumps(report, indent=2) + "\n")
    if not report["passed"]:
        raise SystemExit("Credential expiry lifecycle failed; see the private report")


if __name__ == "__main__":
    main()
