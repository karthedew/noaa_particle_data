import pytest

from deployment import bootstrap_writer as writer
from deployment.common import load_env
from deployment.tests.test_bootstrap import ManagementApi


def test_demo_writer_is_idempotent_and_scoped_away_from_archive(tmp_path, monkeypatch):
    monkeypatch.setattr(writer.Polaris, "authenticate", lambda self: None)
    config = {"CATALOG": "noaa", "S3_BUCKET": "catalog-data",
              "POLARIS_URL": "http://localhost:8181"}
    api = ManagementApi()
    api.resources["/api/management/v1/catalogs/noaa"] = {"name": "noaa"}
    writer.bootstrap_writer(api, config, tmp_path)
    first_writes = list(api.writes)
    credentials = (tmp_path / "writer-credentials.json").read_bytes()
    writer.bootstrap_writer(api, config, tmp_path)
    assert api.writes == first_writes
    assert (tmp_path / "writer-credentials.json").read_bytes() == credentials
    env = load_env(tmp_path / "writer.env")
    assert env["POLARIS_NAMESPACE"] == "xarray_demo"
    assert env["POLARIS_SCOPE"] == "PRINCIPAL_ROLE:noaa_xarray_writer"
    assert (tmp_path / "writer.env").stat().st_mode & 0o777 == 0o600
    granted = [body["grant"] for _, path, body, _ in api.writes if path.endswith("/grants")]
    writes = [g for g in granted if g["privilege"] in {"TABLE_CREATE", "TABLE_WRITE_DATA"}]
    assert len(writes) == 2
    assert all(g["type"] == "namespace" and g["namespace"] == ["xarray_demo"] for g in writes)
    assert all(g.get("namespace", []) != ["gps"] for g in granted)
    assert not any("/icechunk-repositories" in path for _, path, _, _ in api.writes)


def test_missing_writer_credentials_do_not_rotate_existing_identity(tmp_path, monkeypatch):
    monkeypatch.setattr(writer.Polaris, "authenticate", lambda self: None)
    config = {"CATALOG": "noaa", "S3_BUCKET": "catalog-data",
              "POLARIS_URL": "http://localhost:8181"}
    api = ManagementApi()
    api.resources["/api/management/v1/catalogs/noaa"] = {"name": "noaa"}
    writer.bootstrap_writer(api, config, tmp_path)
    (tmp_path / "writer-credentials.json").unlink()
    before = list(api.writes)
    with pytest.raises(ValueError, match="saved credentials"):
        writer.bootstrap_writer(api, config, tmp_path)
    assert api.writes == before
