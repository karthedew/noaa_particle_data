"""Shared Polaris notebook configuration; no network calls or secret logging."""

import os
import shlex
import tomllib
from pathlib import Path


def load_polaris_config(profile: str = "reader", path: str | Path | None = None) -> dict[str, str]:
    """Merge private credentials < TOML defaults < profile < process environment.

    Locate the config from the working directory (including its parents), then
    the source checkout. POLARIS_CONFIG_FILE or an explicit path selects another
    file. Missing private credential files are allowed for environment-only auth.
    """
    selected = path or os.environ.get("POLARIS_CONFIG_FILE")
    if selected:
        config_path = Path(selected).expanduser().resolve()
    else:
        candidates = [parent / "polaris.config.toml"
                      for parent in (Path.cwd(), *Path.cwd().parents)]
        candidates.append(Path(__file__).resolve().parents[2] / "polaris.config.toml")
        config_path = next((candidate for candidate in candidates if candidate.is_file()), None)
        if config_path is None:
            raise FileNotFoundError("Set POLARIS_CONFIG_FILE to your polaris.config.toml")
    with config_path.open("rb") as stream:
        document = tomllib.load(stream)
    defaults = document.get("defaults", {})
    settings = document.get("profiles", {}).get(profile)
    if settings is None:
        raise ValueError(f"Unknown Polaris config profile: {profile}")
    values = {}
    credential_file = settings.get("credentials_file")
    if credential_file:
        credentials = Path(credential_file).expanduser()
        # Retain the deployment wrappers' runtime-directory override.
        if runtime := os.environ.get("NOAA_DEPLOYMENT_RUNTIME"):
            credentials = Path(runtime) / credentials.name
        elif not credentials.is_absolute():
            credentials = config_path.parent / credentials
        if credentials.exists():
            for line in credentials.read_text().splitlines():
                if not line.strip() or line.lstrip().startswith("#"):
                    continue
                key, value = line.split("=", 1)
                parts = shlex.split(value)
                if len(parts) != 1:
                    raise ValueError("Expected one quoted value per credential-file entry")
                # Import auth only: runtime files also contain obsolete demo selections.
                if key in {"POLARIS_CLIENT_ID", "POLARIS_CLIENT_SECRET", "POLARIS_TOKEN"}:
                    values[key] = parts[0]
    for section in (defaults, settings):
        for key, value in section.items():
            if key == "credentials_file":
                continue
            if not key.startswith(("POLARIS_", "ICECHUNK_")) or not isinstance(value, str):
                raise ValueError(f"Expected a string POLARIS_* or ICECHUNK_* setting: {key}")
            values[key] = value
    values.update({key: value for key, value in os.environ.items()
                   if key.startswith(("POLARIS_", "ICECHUNK_"))})
    return values
