"""Configuration precedence and reader/writer isolation without live services."""

import os

import pytest

from noaa_particle_data.notebook_config import load_polaris_config


@pytest.fixture
def config_file(tmp_path, monkeypatch):
    for key in list(os.environ):
        if key.startswith(("POLARIS_", "ICECHUNK_", "NOAA_DEPLOYMENT_RUNTIME")):
            monkeypatch.delenv(key)
    path = tmp_path / "polaris.config.toml"
    path.write_text('''
[defaults]
POLARIS_CATALOG = "default"
[profiles.reader]
credentials_file = "reader.env"
POLARIS_CATALOG = "reader"
POLARIS_REPOSITORY = "ns63"
[profiles.writer]
credentials_file = "writer.env"
POLARIS_CATALOG = "writer"
''')
    (tmp_path / "reader.env").write_text(
        "POLARIS_CLIENT_ID='reader-id'\nPOLARIS_CLIENT_SECRET='reader secret'\n"
        "POLARIS_REPOSITORY='old-fixture'\n"
    )
    (tmp_path / "writer.env").write_text(
        "POLARIS_CLIENT_ID='writer-id'\nPOLARIS_CLIENT_SECRET='writer secret'\n"
    )
    return path


def test_profiles_and_environment_override(config_file, monkeypatch):
    reader = load_polaris_config("reader", config_file)
    writer = load_polaris_config("writer", config_file)
    assert reader["POLARIS_CLIENT_ID"] == "reader-id"
    assert reader["POLARIS_CLIENT_SECRET"] == "reader secret"
    assert reader["POLARIS_REPOSITORY"] == "ns63"
    assert writer["POLARIS_CLIENT_ID"] == "writer-id"
    assert "POLARIS_REPOSITORY" not in writer
    assert "POLARIS_CLIENT_SECRET" not in os.environ
    monkeypatch.setenv("POLARIS_CATALOG", "override")
    monkeypatch.setenv("POLARIS_CLIENT_SECRET", "override secret")
    result = load_polaris_config("reader", config_file)
    assert result["POLARIS_CATALOG"] == "override"
    assert result["POLARIS_CLIENT_SECRET"] == "override secret"


def test_discovery_from_notebooks_directory(config_file, monkeypatch):
    notebooks = config_file.parent / "notebooks"
    notebooks.mkdir()
    monkeypatch.chdir(notebooks)
    assert load_polaris_config()["POLARIS_CATALOG"] == "reader"


def test_runtime_override_and_missing_credentials(config_file, tmp_path, monkeypatch):
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    monkeypatch.setenv("NOAA_DEPLOYMENT_RUNTIME", str(runtime))
    assert "POLARIS_CLIENT_ID" not in load_polaris_config(path=config_file)
    (runtime / "reader.env").write_text("POLARIS_CLIENT_ID='runtime-reader'\n")
    monkeypatch.setenv("POLARIS_CONFIG_FILE", str(config_file))
    assert load_polaris_config()["POLARIS_CLIENT_ID"] == "runtime-reader"


def test_configuration_errors(config_file):
    with pytest.raises(ValueError, match="Unknown Polaris config profile"):
        load_polaris_config("missing", config_file)
    with pytest.raises(FileNotFoundError):
        load_polaris_config(path=config_file.parent / "missing.toml")
    config_file.write_text('[profiles.reader]\nPOLARIS_URL = 42\n')
    with pytest.raises(ValueError, match="Expected a string"):
        load_polaris_config(path=config_file)
