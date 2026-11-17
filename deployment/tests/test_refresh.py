import pickle
import time

import icechunk

from deployment import common


def test_native_callback_fetches_credentials_after_unpickling(tmp_path, monkeypatch):
    uri = "s3://catalog-data/noaa/gps/native-fixture/"
    path = ("/api/catalog/polaris/v1/noaa/namespaces/gps/icechunk-repositories/"
            "native-fixture/credentials")
    config = {
        "s3.access-key-id": "test-key", "s3.secret-access-key": "test-secret",
        "s3.session-token": "test-token", "s3.endpoint": "http://localhost:9000",
        "s3.path-style-access": "true", "client.region": "us-east-1",
        "s3.session-token-expires-at-ms": str(int((time.time() + 3600) * 1000)),
    }
    requests = []

    class Api:
        def request(self, method, url):
            requests.append((method, url))
            return {"storage-access-configs": [{"prefix": uri, "config": config}]}

    monkeypatch.setattr(common, "reader_client", lambda runtime: Api())
    callback = common.ReaderCredentialRefresh(tmp_path, path, uri,
                                             "http://localhost:9000", "us-east-1")
    serialized = pickle.dumps(callback)
    assert b"test-secret" not in serialized and b"test-token" not in serialized
    restored = pickle.loads(serialized)
    assert restored().session_token == "test-token"
    # Exercise Icechunk's actual standard-pickle construction, without a network request.
    icechunk.s3_storage(bucket="catalog-data", prefix="noaa/gps/native-fixture/",
                        get_credentials=callback)
    assert requests == [("GET", path)]
