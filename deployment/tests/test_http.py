import io
from email.message import Message
from urllib.error import HTTPError

import pytest

from deployment.common import ApiError, Polaris


def test_http_errors_do_not_disclose_response_body(monkeypatch):
    def fail(request, timeout):
        raise HTTPError(request.full_url, 403, "Forbidden", Message(), io.BytesIO(b"secret-token"))

    api = Polaris("http://localhost:8181", "test-client", "test-secret")
    monkeypatch.setattr(api.opener, "open", fail)
    with pytest.raises(ApiError) as caught:
        api.authenticate()
    assert "secret" not in str(caught.value)
    assert "403" in str(caught.value)


def test_expired_oauth_token_is_renewed_once(monkeypatch):
    api = Polaris("http://localhost:8181", "test-client", "test-secret")
    tokens = []
    headers_seen = []

    def send(method, path, data=None, headers=None):
        if path.endswith("/oauth/tokens"):
            tokens.append(f"token-{len(tokens)}")
            return {"access_token": tokens[-1], "expires_in": 3600}
        assert headers is not None
        headers_seen.append(headers["Authorization"])
        if len(headers_seen) == 1:
            raise ApiError(method, path, 401)
        return {"repository": {"name": "ns63"}}

    monkeypatch.setattr(api, "_send", send)
    result = api.request("GET", "/api/catalog/example")
    assert result["repository"]["name"] == "ns63"
    assert headers_seen == ["Bearer token-0", "Bearer token-1"]


def test_authenticated_requests_cannot_change_origin():
    api = Polaris("http://localhost:8181", "test-client", "test-secret")
    with pytest.raises(ValueError, match="configured Polaris origin"):
        api._send("GET", "//other-host/private")
