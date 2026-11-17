import io

import pytest
from botocore.exceptions import ClientError

from deployment.policy_check import denied


@pytest.mark.parametrize("status,code,expected", [
    (403, "AccessDenied", True), (403, "Forbidden", True),
    (404, "NoSuchKey", False), (403, "ExpiredToken", False), (500, "InternalError", False),
])
def test_only_explicit_policy_denial_counts(status, code, expected):
    def operation():
        raise ClientError({"ResponseMetadata": {"HTTPStatusCode": status}, "Error": {"Code": code}},
                          "GetObject")

    assert denied(operation)["denied"] is expected


def test_successful_sibling_read_is_failure_and_body_is_closed():
    body = io.BytesIO(b"canary")
    result = denied(lambda: {"Body": body, "ResponseMetadata": {"HTTPStatusCode": 200}})
    assert result == {"denied": False, "status": 200, "code": "UNEXPECTED_SUCCESS"}
    assert body.closed
