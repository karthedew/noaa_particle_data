"""Read JSON-headed ASCII (including gzip and legacy comment preambles)."""

import gzip
import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from numpy.typing import NDArray

from .time import convert_times

RELEASES = ("v1.03", "v1.08", "v1.09", "v1.10", "v1.10r1", "v1.10r2")
INTEGER_FIELDS = {"year", "svn_number", "dropped_data", "istat_Lgm", "proton_activity"}
GENERATED_FIELDS = {
    "decimal_day_text", "time_gps_ns", "time_utc_iso", "time_valid", "source_file_id", "source_row"
}
FILENAME = re.compile(r"(?P<satellite>ns\d+)_(?P<date>\d{6})_v[^/]+\.ascii(?:\.gz)?$")


@dataclass
class SourceFile:
    path: Path
    relative_path: str
    file_id: int
    file_year: int


@dataclass
class ParsedFile:
    source: SourceFile
    header: str
    metadata: dict
    fields: dict[str, dict]
    arrays: dict[str, NDArray]
    sha256: str
    rows: int

    @property
    def schema_id(self) -> str:
        """Compatibility within a release; full original headers remain in provenance."""
        layout = {
            name: {
                "width": field["DIMENSION"],
                "units": field.get("UNITS"),
                "fill": field.get("FILL_VALUE"),
                "dtype": str(self.arrays[name].dtype),
            }
            for name, field in self.fields.items()
        }
        return hashlib.sha256(json.dumps(layout, sort_keys=True).encode()).hexdigest()


def discover(raw_root: Path, release: str, satellite: str) -> list[SourceFile]:
    if release not in RELEASES or not re.fullmatch(r"ns\d+", satellite):
        raise ValueError("Expected a supported source release and satellite such as ns63")
    paths = sorted((raw_root / f"version_{release}" / satellite).glob("*.ascii*"))
    result = []
    dates = set()
    for path in paths:
        match = FILENAME.fullmatch(path.name)
        if match is None or match["satellite"] != satellite:
            raise ValueError(f"Unexpected source filename: {path}")
        stamp = match["date"]
        if stamp in dates:
            raise ValueError(f"Multiple source files for the same satellite/week: {path}")
        dates.add(stamp)
        # GPS data begin in 1980; avoid the platform's implicit two-digit-year pivot.
        year = int(stamp[:2])
        year += 1900 if year >= 80 else 2000
        result.append(SourceFile(path, path.relative_to(raw_root).as_posix(), 0, year))
    result.sort(key=lambda item: (item.file_year, item.path.name))
    for file_id, item in enumerate(result):
        item.file_id = file_id
    if not result:
        raise ValueError(f"No source files for {satellite} in {release}")
    return result


def read_source(source: SourceFile) -> ParsedFile:
    before = source.path.stat()
    opener = gzip.open if source.path.suffix == ".gz" else open
    header_lines = []
    tokens: list[str] = []
    with opener(source.path, "rb") as stream:
        first = b""
        for line in stream:
            if line.startswith(b"#") or not line.strip():
                header_lines.append(line)
            else:
                first = line
                break
        header = b"".join(header_lines).decode("utf-8")
        stripped = "".join(
            line[1:] if line.startswith("#") else line for line in header.splitlines(True)
        )
        start = stripped.find("{")
        if start < 0:
            raise ValueError(f"No JSON metadata in {source.path}")
        metadata, _ = json.JSONDecoder().raw_decode(stripped[start:])
        fields = {
            name: field for name, field in metadata.items()
            if isinstance(field, dict) and "START_COLUMN" in field
        }
        if GENERATED_FIELDS.intersection(fields):
            raise ValueError("Source names conflict with archive provenance/time fields")
        if not {"year", "decimal_day"}.issubset(fields):
            raise ValueError(f"Missing source time fields in {source.path}")
        expected = 0
        for field in sorted(fields.values(), key=lambda item: item["START_COLUMN"]):
            dims = field["DIMENSION"]
            if len(dims) != 1 or dims[0] < 1 or field["START_COLUMN"] != expected:
                raise ValueError(f"Noncontiguous/unsupported source column layout: {source.path}")
            expected += dims[0]
        time_column = fields["decimal_day"]["START_COLUMN"]

        def data_lines():
            def capture(line: bytes):
                if not line.strip():
                    return None
                # Only split through the timestamp column; numpy parses the full numeric row.
                tokens.append(line.split(maxsplit=time_column + 1)[time_column].decode("ascii"))
                return line

            if first and (captured := capture(first)) is not None:
                yield captured
            for line in stream:
                if (captured := capture(line)) is not None:
                    yield captured

        table = np.loadtxt(data_lines(), dtype=np.float64, comments=None, ndmin=2)
    if table.shape != (len(tokens), expected) or not tokens:
        raise ValueError(f"Source shape does not match metadata: {source.path}: {table.shape}")
    arrays = {}
    for name, field in fields.items():
        start = field["START_COLUMN"]
        width = field["DIMENSION"][0]
        values = table[:, start] if width == 1 else table[:, start:start + width]
        if name in INTEGER_FIELDS:
            exact = np.isfinite(values) & (values == np.floor(values)) & (abs(values) < 2**53)
            if not np.all(exact):
                raise ValueError(f"Non-exact integer values in {source.path}: {name}")
            values = values.astype(np.int64)
        arrays[name] = values
    arrays.update(convert_times(
        arrays["year"], tokens,
        year_fill=fields["year"].get("FILL_VALUE"),
        day_fill=fields["decimal_day"].get("FILL_VALUE"),
    ))
    arrays["source_file_id"] = np.full(len(tokens), source.file_id, dtype=np.int64)
    arrays["source_row"] = np.arange(len(tokens), dtype=np.int64)
    with source.path.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    after = source.path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise ValueError(f"Source changed during ingestion: {source.path}")
    return ParsedFile(source, header, metadata, fields, arrays, checksum, len(tokens))


def dimension_names(name: str, values: NDArray) -> tuple[str, ...]:
    if values.ndim == 1:
        return ("obs",)
    if name in {"electron_diff_flux", "electron_diff_flux_energy"}:
        axis = "electron_energy_index"
    elif name in {"integral_flux_energy", "integral_flux_instrument"}:
        axis = "integral_energy_index"
    elif name in {"proton_flux_fit", "proton_flux_fit_energy"}:
        axis = "proton_energy_index"
    elif name in {
        "proton_integrated_flux_fit", "proton_integrated_flux_fit_bkg_sub", "proton_fluence_fit"
    }:
        axis = "proton_threshold_index"
    elif "electron" in name and ("counts" in name or "rate" in name or "background" in name):
        axis = "electron_channel"
    elif name == "dtc_counts_electron":
        axis = "electron_channel"
    elif "proton" in name and ("counts" in name or "rate" in name or "background" in name):
        axis = "proton_channel"
    else:
        axis = f"{name}_element"
    return ("obs", axis)
