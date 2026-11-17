import gzip
import json

import pytest


@pytest.fixture
def source_factory(tmp_path):
    """Small source documents with known values, independent of the production parser."""
    raw = tmp_path / "raw"

    def write(release="v1.09", *, width=2, extra="old_field", stamp="170101", legacy=False):
        folder = raw / f"version_{release}" / "ns63"
        folder.mkdir(parents=True, exist_ok=True)
        filename_version = "v1.10" if release.startswith("v1.10") else release
        path = folder / f"ns63_{stamp}_{filename_version}.ascii"
        if legacy:
            path = path.with_suffix(".ascii.gz")
        specs = [
            ("decimal_day", 1, "days"), ("year", 1, "years"),
            ("svn_number", 1, "none"), ("dropped_data", 1, "none"),
            ("electron_diff_flux_energy", width, "MeV"),
            ("electron_diff_flux", width, "cm^-2sec^-1sr^-1MeV^-1"),
            (extra, 1, "none"),
        ]
        metadata = {"Code_version_used": filename_version}
        column = 0
        for name, count, units in specs:
            field = {"START_COLUMN": column, "DIMENSION": [count], "UNITS": units}
            if not legacy:
                field["FILL_VALUE"] = -1.0
            metadata[name] = field
            column += count
        header = "# Legacy preamble\n" if legacy else ""
        header += "".join(f"#{line}\n" for line in json.dumps(metadata, indent=2).splitlines())
        # Duplicate times are deliberate. Keep one fill energy and a sub-float32 flux.
        row = ["1.000197", "2017", "63", "0"]
        row += ["0.12", "-1"] + ["0.30"] * (width - 2)
        row += ["1e-200", "0"] + ["-1"] * (width - 2)
        row += ["-1"]
        payload = (header + " ".join(row) + "\n" + " ".join(row) + "\n").encode()
        if legacy:
            with gzip.open(path, "wb") as stream:
                stream.write(payload)
        else:
            path.write_bytes(payload)
        return raw, path

    return write
