import io

import pytest

from deployment import smoke
from deployment.common import ReaderCredentialRefresh

ClientError = pytest.importorskip("botocore.exceptions").ClientError


@pytest.mark.parametrize("status,code,expected", [
    (400, "ExpiredToken", True), (403, "ExpiredToken", True),
    (401, "ExpiredTokenException", True), (403, "RequestExpired", True),
    (403, "AccessDenied", False), (404, "NoSuchKey", False),
    (403, "SignatureDoesNotMatch", False), (500, "ExpiredToken", False),
])
def test_expiration_requires_specific_backend_evidence(monkeypatch, status, code, expected):
    monkeypatch.setattr(smoke.time, "time", lambda: 100)

    class Client:
        def get_object(self, **kwargs):
            assert kwargs == {"Bucket": "catalog-data", "Key": "noaa/gps/native-fixture/repo"}
            raise ClientError({"ResponseMetadata": {"HTTPStatusCode": status},
                               "Error": {"Code": code, "Message": "never expose this body"}},
                              "GetObject")

    result = smoke.expired_session_denial(
        Client(), "catalog-data", "noaa/gps/native-fixture/repo", expires_at=90,
    )
    assert result["denied"] is expected
    assert result["code"] == code
    assert "never expose" not in str(result)


def test_expiration_check_cannot_run_early(monkeypatch):
    monkeypatch.setattr(smoke.time, "time", lambda: 89)
    with pytest.raises(ValueError, match="has not reached"):
        smoke.expired_session_denial(None, "bucket", "repo", expires_at=90)


@pytest.mark.parametrize("message,expected", [
    ("check key failed", True), ("invalid access key is temp and expired", True),
    ("ErrAccessKeyDisabled", False), ("invalid token3", False),
    ("malformed request", False), ("check key failed: secret-value", False),
])
def test_rustfs_expiry_mapping_is_narrow_and_never_logs_body(monkeypatch, message, expected):
    monkeypatch.setattr(smoke.time, "time", lambda: 100)

    class Client:
        def get_object(self, **kwargs):
            raise ClientError({"ResponseMetadata": {"HTTPStatusCode": 400}, "Error": {
                "Code": "InvalidRequest", "Message": message,
            }}, "GetObject")

    result = smoke.expired_session_denial(Client(), "bucket", "repo", expires_at=90)
    assert result["denied"] is expected
    assert result["rustfs_sts_key_validation_denial"] is expected
    assert not result["standard_expiration_code"]
    assert message not in str(result)


def test_backend_accepting_expired_session_is_failure(monkeypatch):
    monkeypatch.setattr(smoke.time, "time", lambda: 100)
    body = io.BytesIO(b"repo bytes")

    class Client:
        def get_object(self, **kwargs):
            return {"Body": body, "ResponseMetadata": {"HTTPStatusCode": 200}}

    result = smoke.expired_session_denial(Client(), "bucket", "repo", expires_at=90)
    assert not result["denied"]
    assert result["code"] == "UNEXPECTED_SUCCESS"
    assert body.closed


@pytest.mark.parametrize("calls,session,expiry_ms,error", [
    (1, "new-session-fingerprint", 150_000, "Expected automatic"),
    (2, "old-session-fingerprint", 150_000, "original session"),
    (2, "new-session-fingerprint", 90_000, "stale/expired"),
    (2, "new-session-fingerprint", 150_000, None),
])
def test_native_callback_must_really_renew(monkeypatch, calls, session, expiry_ms, error):
    monkeypatch.setattr(smoke.time, "time", lambda: 105)
    monkeypatch.setattr(ReaderCredentialRefresh, "calls", calls)
    monkeypatch.setattr(ReaderCredentialRefresh, "last_session_fingerprint", session)
    monkeypatch.setattr(ReaderCredentialRefresh, "last_expiry_ms", expiry_ms)
    if error:
        with pytest.raises(ValueError, match=error):
            smoke.validate_native_renewal(1, "old-session-fingerprint", 100)
    else:
        smoke.validate_native_renewal(1, "old-session-fingerprint", 100)


def test_original_boto_client_uses_fixed_reader_credentials_not_environment(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "forbidden-environment-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "forbidden-environment-secret")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "forbidden-environment-token")
    access = {
        "s3.endpoint": "http://localhost:9000", "client.region": "us-east-1",
        "s3.access-key-id": "reader-original-key", "s3.secret-access-key": "reader-original-secret",
        "s3.session-token": "reader-original-token", "s3.session-token-expires-at-ms": "100000",
    }
    client = smoke.vended_s3_client(access)
    try:
        # Inspect the actual signer: a refreshable/environment provider would invalidate this test.
        credentials = client._request_signer._credentials
        assert credentials.method == "explicit"
        frozen = credentials.get_frozen_credentials()
        assert frozen.access_key == "reader-original-key"
        assert frozen.secret_key == "reader-original-secret"
        assert frozen.token == "reader-original-token"
    finally:
        client.close()
