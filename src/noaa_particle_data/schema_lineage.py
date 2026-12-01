"""Pure comparisons of Zarr array metadata; no repository or array reads.

The comparison scope is deliberately explicit. Observation extents and physical
encoding are separate from variable semantics. Equality here is neither a claim
of scientific compatibility nor a substitute for the original source headers.
"""

import json
from collections.abc import Mapping
from typing import Any

type ArrayMetadata = Mapping[str, Mapping[str, Any]]
type Change = dict[str, Any]

_STORAGE_FIELDS = (
    "zarr_format", "chunk_grid", "chunk_key_encoding", "codecs", "fill_value",
    "storage_transformers",
)
_UNIT_FIELDS = ("units", "UNITS")
_FILL_FIELDS = ("FILL_VALUE", "_FillValue", "missing_value")
_ABSENT = object()


def _key(value: Any) -> str:
    # JSON metadata can use tuples or lists and non-finite float fill values.
    # Canonical text makes both container spelling and NaN comparisons stable.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _views(arrays: ArrayMetadata) -> tuple[dict, dict, dict]:
    semantics, observations, storage = {}, {}, {}
    for name, metadata in sorted(arrays.items()):
        attrs = metadata.get("attributes", {})
        dims = metadata.get("dimension_names")
        shape = metadata.get("shape")
        fields = {key: metadata[key] for key in ("dimension_names", "data_type") if key in metadata}
        if shape is not None:
            # Without dimension names we cannot safely classify any axis as time.
            axes = dims if dims is not None else [None] * len(shape)
            fields["dimension_sizes"] = [
                (axis, dim, size)
                for axis, (dim, size) in enumerate(zip(axes, shape, strict=True))
                if dim != "time"
            ]
            observations[name] = [
                (axis, size) for axis, (dim, size) in enumerate(zip(axes, shape, strict=True))
                if dim == "time"
            ]
        fields["units"] = {key: attrs[key] for key in _UNIT_FIELDS if key in attrs}
        fields["declared_fill"] = {key: attrs[key] for key in _FILL_FIELDS if key in attrs}
        fields["attributes"] = {
            key: value for key, value in attrs.items()
            if key not in (*_UNIT_FIELDS, *_FILL_FIELDS) and not key.startswith("_archive_")
        }
        semantics[name] = fields
        storage[name] = {key: metadata[key] for key in _STORAGE_FIELDS if key in metadata}
    return semantics, observations, storage


def semantic_key(arrays: ArrayMetadata) -> str:
    """Canonical key for the compared semantics, excluding time extents and encoding.

    This is intentionally distinct from the importer's stored source schema_id.
    That fingerprint covers only selected source fields; this key includes all
    stored variables and non-archive attributes, including generated variables.
    """
    return _key(_views(arrays)[0])


def _changes(before: Mapping, after: Mapping, variable: str) -> list[Change]:
    changes = []
    for field in sorted(before.keys() | after.keys()):
        left, right = before.get(field, _ABSENT), after.get(field, _ABSENT)
        if left is _ABSENT or right is _ABSENT or _key(left) != _key(right):
            changes.append({
                "variable": variable, "field": field,
                "before": "<absent>" if left is _ABSENT else left,
                "after": "<absent>" if right is _ABSENT else right,
            })
    return changes


def compare_schemas(before: ArrayMetadata, after: ArrayMetadata) -> dict[str, list[Change]]:
    """Report additions/removals, semantic edits, time-extent changes and encoding separately.

    Missing declarations differ from explicit nulls. Storage fill_value is not a
    source fill declaration. Added/removed variables are inventoried explicitly;
    common variables are compared field by field. No rename inference is made.
    """
    left, left_obs, left_storage = _views(before)
    right, right_obs, right_storage = _views(after)
    result: dict[str, list[Change]] = {
        "variables": [], "dimensions": [], "schema": [], "observations": [], "storage": [],
    }
    for name in sorted(left.keys() ^ right.keys()):
        result["variables"].append({
            "variable": name, "change": "added" if name in right else "removed",
        })
    left_dims = {dim for meta in before.values() for dim in meta.get("dimension_names") or ()}
    right_dims = {dim for meta in after.values() for dim in meta.get("dimension_names") or ()}
    for dim in sorted((left_dims ^ right_dims) - {None}):
        result["dimensions"].append({
            "dimension": dim, "change": "added" if dim in right_dims else "removed",
        })
    for name in sorted(left.keys() & right.keys()):
        result["schema"].extend(_changes(left[name], right[name], name))
        result["observations"].extend(_changes(
            {"time": left_obs[name]} if name in left_obs else {},
            {"time": right_obs[name]} if name in right_obs else {}, name,
        ))
        result["storage"].extend(_changes(left_storage[name], right_storage[name], name))
    return result
