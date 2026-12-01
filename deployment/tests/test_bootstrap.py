import copy
import json

import pytest

from deployment import bootstrap as boot
from deployment.common import ApiError, load_env, location, repository_path


@pytest.fixture
def config():
    return {
        "CATALOG": "noaa", "NAMESPACE": "gps", "S3_BUCKET": "catalog-data",
        "S3_REGION": "us-east-1", "S3_PUBLIC_ENDPOINT": "http://localhost:9000",
        "S3_ENDPOINT": "http://localhost:9000", "S3_INTERNAL_ENDPOINT": "http://rustfs:9000",
        "POLARIS_URL": "http://localhost:8181",
    }


class ManagementApi:
    """In-memory API contract double; tests cover reconciliation and request envelopes."""

    def __init__(self):
        self.resources = {}
        self.writes = []

    def request(self, method, path, body=None, headers=None):
        if method == "GET":
            if path not in self.resources:
                raise ApiError(method, path, 404)
            return copy.deepcopy(self.resources[path])
        self.writes.append((method, path, body, headers))
        assert body is not None
        if method == "PUT":
            if "grant" in body:
                self.resources[path]["grants"].append(body["grant"])
            else:
                self.resources[path]["roles"].append(next(iter(body.values())))
            return {}
        assert method == "POST"
        if path.endswith("/icechunk-repositories"):
            self.resources[path + "/" + body["name"]] = {"repository": body}
        elif path.endswith("/namespaces"):
            value = copy.deepcopy(body)
            # Real namespace endpoints may normalize away the trailing slash.
            value["properties"]["location"] = f"s3://catalog-data/noaa/{body['namespace'][0]}"
            self.resources[path + "/" + body["namespace"][0]] = value
        else:
            kind, value = next(iter(body.items()))
            value = copy.deepcopy(value)
            full = path + "/" + value["name"]
            if kind == "catalog":
                # Merged 1.9 API has no readOnly field; unknown request keys are not echoed.
                value.pop("readOnly", None)
                self.resources[full + "/catalog-roles/catalog_admin/grants"] = {"grants": []}
                self.resources[
                    boot.MANAGEMENT + "/principal-roles/service_admin/catalog-roles/noaa"
                ] = {"roles": []}
            elif kind == "principal":
                value["clientId"] = "generated-client-id"
                self.resources[full + "/principal-roles"] = {"roles": []}
            elif kind == "principalRole":
                value["federated"] = False
                self.resources[full + "/catalog-roles/noaa"] = {"roles": []}
            elif kind == "catalogRole":
                self.resources[full + "/grants"] = {"grants": []}
            self.resources[full] = value
            if kind == "principal":
                return {"principal": value, "credentials": {
                    "clientId": value["clientId"], "clientSecret": "test-only-not-a-real-secret",
                }}
        return {}


def test_full_bootstrap_twice_is_idempotent(config, tmp_path, monkeypatch):
    monkeypatch.setattr(boot.Polaris, "authenticate", lambda self: None)
    api = ManagementApi()
    boot.bootstrap(api, config, tmp_path, ["ns63", "native-fixture"])
    first_writes = list(api.writes)
    first_credentials = (tmp_path / "reader-credentials.json").read_bytes()
    boot.bootstrap(api, config, tmp_path, ["ns63", "native-fixture"])
    assert api.writes == first_writes
    assert (tmp_path / "reader-credentials.json").read_bytes() == first_credentials
    assert (tmp_path / "reader.env").stat().st_mode & 0o777 == 0o600
    assert load_env(tmp_path / "reader.env")["POLARIS_SCOPE"] == "PRINCIPAL_ROLE:noaa_reader"
    for _, path, payload, headers in api.writes:
        if path.endswith("icechunk-repositories"):
            assert set(payload) == {"name", "location", "properties"}
            assert headers is None
        if path.endswith("/grants"):
            assert "grant" in payload


@pytest.mark.parametrize("field,value", [
    ("endpoint", "http://wrong:9000"), ("stsUnavailable", True),
    ("kmsUnavailable", False), ("allowedLocations", ["s3://other/"]),
])
def test_storage_mismatch_fails_without_updates(config, tmp_path, monkeypatch, field, value):
    monkeypatch.setattr(boot.Polaris, "authenticate", lambda self: None)
    api = ManagementApi()
    boot.bootstrap(api, config, tmp_path, [])
    api.resources[boot.MANAGEMENT + "/catalogs/noaa"]["storageConfigInfo"][field] = value
    before = len(api.writes)
    with pytest.raises(ValueError, match="mismatch"):
        boot.bootstrap(api, config, tmp_path, [])
    assert len(api.writes) == before


def test_extra_reader_grant_is_not_silently_adopted(config, tmp_path, monkeypatch):
    monkeypatch.setattr(boot.Polaris, "authenticate", lambda self: None)
    api = ManagementApi()
    boot.bootstrap(api, config, tmp_path, [])
    path = boot.MANAGEMENT + "/catalogs/noaa/catalog-roles/noaa_reader/grants"
    api.resources[path]["grants"].append({"type": "catalog", "privilege": "TABLE_WRITE_DATA"})
    with pytest.raises(ValueError, match="Unexpected grants"):
        boot.bootstrap(api, config, tmp_path, [])


def test_lost_reader_secret_is_not_rotated(config, tmp_path, monkeypatch):
    monkeypatch.setattr(boot.Polaris, "authenticate", lambda self: None)
    api = ManagementApi()
    boot.bootstrap(api, config, tmp_path, [])
    (tmp_path / "reader-credentials.json").unlink()
    with pytest.raises(ValueError, match="credentials are missing"):
        boot.bootstrap(api, config, tmp_path, [])
    assert not any("rotate" in path for _, path, _, _ in api.writes)


def test_registration_rejects_old_api_and_location_mismatch(config):
    api = ManagementApi()
    path = repository_path(config, "ns63")
    api.resources[path] = {"table": {"name": "ns63"}}
    with pytest.raises(ValueError, match="contract mismatch"):
        boot.register(api, config, "ns63")
    api.resources[path] = {"repository": {"name": "ns63", "location": "s3://elsewhere/repo/"}}
    with pytest.raises(ValueError, match="mismatch"):
        boot.register(api, config, "ns63")
    assert not api.writes


def test_sidecars_discover_identity_only(config, tmp_path):
    sidecar = tmp_path / "ns63.json"
    sidecar.write_text(json.dumps({"satellite": "ns63", "releases": {"v1": {"rows": 50}}}))
    names = boot.discovered_satellites(tmp_path)
    assert names == ["ns63"]
    assert location(config, names[0]) == "s3://catalog-data/noaa/gps/ns63/"
    sidecar.write_text('{"satellite": "ns64"}')
    with pytest.raises(ValueError, match="identity mismatch"):
        boot.discovered_satellites(tmp_path)


def test_non_404_error_is_not_treated_as_absence():
    class BrokenApi:
        def request(self, *args):
            raise ApiError("GET", "/catalog", 500)

    with pytest.raises(ApiError):
        boot.optional_get(BrokenApi(), "/catalog")


def test_extra_reader_role_binding_is_rejected(config, tmp_path, monkeypatch):
    monkeypatch.setattr(boot.Polaris, "authenticate", lambda self: None)
    api = ManagementApi()
    boot.bootstrap(api, config, tmp_path, [])
    path = boot.MANAGEMENT + "/principals/noaa-reader/principal-roles"
    api.resources[path]["roles"].append({"name": "service_admin"})
    with pytest.raises(ValueError, match="Unexpected role binding"):
        boot.bootstrap(api, config, tmp_path, [])


def test_bucket_creation_idempotence_and_region_mismatch(config):
    class Buckets:
        names = []
        region = "us-east-1"

        def list_buckets(self):
            return {"Buckets": [{"Name": name} for name in self.names]}

        def create_bucket(self, Bucket):
            assert Bucket not in self.names
            self.names.append(Bucket)

        def get_bucket_location(self, Bucket):
            return {"LocationConstraint": self.region}

    s3 = Buckets()
    boot.ensure_bucket(s3, config)
    boot.ensure_bucket(s3, config)
    assert s3.names == ["catalog-data"]
    s3.region = "us-west-2"
    with pytest.raises(ValueError, match="bucket region mismatch"):
        boot.ensure_bucket(s3, config)


def test_nested_namespace_paths_and_locations():
    from deployment.common import location, namespace_levels, repository_path

    config = {"CATALOG": "noaa", "NAMESPACE": "gps/particle", "S3_BUCKET": "catalog-data"}
    assert namespace_levels(config) == ["gps", "particle"]
    assert location(config, "ns63") == "s3://catalog-data/noaa/gps/particle/ns63/"
    # Polaris separates namespace levels in a path with the unit separator.
    assert repository_path(config, "ns63") == (
        "/api/catalog/polaris/v1/noaa/namespaces/gps%1Fparticle/icechunk-repositories/ns63"
    )
    with pytest.raises(ValueError, match="Invalid namespace"):
        namespace_levels({"NAMESPACE": "gps//particle"})
