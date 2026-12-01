from copy import deepcopy

import pytest

from noaa_particle_data.schema_lineage import compare_schemas, semantic_key


@pytest.fixture
def metadata():
    return {
        "flux": {
            "shape": (10, 2), "dimension_names": ("time", "energy"), "data_type": "float64",
            "attributes": {"units": "MeV", "FILL_VALUE": -1, "_archive_chunk_sha256": ["old"]},
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": (8, 2)}},
            "codecs": [{"name": "zstd", "configuration": {"level": 3}}], "fill_value": -1,
        },
    }


def test_growth_and_physical_layout_are_not_schema_changes(metadata):
    after = deepcopy(metadata)
    after["flux"]["shape"] = (20, 2)
    after["flux"]["attributes"]["_archive_chunk_sha256"] = ["new", "chunks"]
    after["flux"]["chunk_grid"]["configuration"]["chunk_shape"] = (16, 2)
    after["flux"]["codecs"][0]["configuration"]["level"] = 6
    after["flux"]["fill_value"] = 0
    diff = compare_schemas(metadata, after)
    assert not diff["schema"] and not diff["variables"] and not diff["dimensions"]
    assert diff["observations"] == [
        {"variable": "flux", "field": "time", "before": [(0, 10)], "after": [(0, 20)]},
    ]
    assert {row["field"] for row in diff["storage"]} == {"chunk_grid", "codecs", "fill_value"}
    assert semantic_key(metadata) == semantic_key(after)


@pytest.mark.parametrize(("key", "value", "fields"), [
    ("shape", (10, 3), {"dimension_sizes"}),
    ("dimension_names", ("time", "channel"), {"dimension_names", "dimension_sizes"}),
    ("data_type", "float32", {"data_type"}),
    ("attributes", {"units": "keV", "FILL_VALUE": -1}, {"units"}),
    ("attributes", {"units": "MeV", "FILL_VALUE": -999}, {"declared_fill"}),
    ("attributes", {"units": "MeV", "FILL_VALUE": -1, "description": "new"}, {"attributes"}),
])
def test_semantic_edits(metadata, key, value, fields):
    after = deepcopy(metadata)
    after["flux"][key] = value
    diff = compare_schemas(metadata, after)
    assert {row["field"] for row in diff["schema"]} == fields
    assert not diff["observations"] and not diff["storage"]
    assert semantic_key(metadata) != semantic_key(after)


def test_differing_schemas_report_additions_removals_not_renames(metadata):
    after = {"renamed_flux": deepcopy(metadata["flux"])}
    after["renamed_flux"]["dimension_names"] = ("time", "new_energy")
    diff = compare_schemas(metadata, after)
    assert diff["variables"] == [
        {"variable": "flux", "change": "removed"},
        {"variable": "renamed_flux", "change": "added"},
    ]
    assert diff["dimensions"] == [
        {"dimension": "energy", "change": "removed"},
        {"dimension": "new_energy", "change": "added"},
    ]
    assert not diff["schema"]
    assert len(compare_schemas({}, metadata)["variables"]) == 1
    assert len(compare_schemas(metadata, {})["variables"]) == 1


@pytest.mark.parametrize("field", ["units", "UNITS", "FILL_VALUE", "_FillValue", "missing_value"])
def test_absent_declarations_differ_from_null_and_zero(metadata, field):
    before = deepcopy(metadata)
    before["flux"]["attributes"] = {}
    after = deepcopy(before)
    after["flux"]["attributes"][field] = None
    assert compare_schemas(before, after)["schema"]
    after["flux"]["attributes"][field] = 0
    assert compare_schemas(before, after)["schema"]


def test_unknown_dimensions_do_not_hide_shape_changes(metadata):
    before = deepcopy(metadata)
    del before["flux"]["dimension_names"]
    after = deepcopy(before)
    after["flux"]["shape"] = (20, 2)
    diff = compare_schemas(before, after)
    assert not diff["observations"]
    assert diff["schema"][0]["field"] == "dimension_sizes"
    after["flux"]["dimension_names"] = ("time", "energy")
    assert any(row["before"] == "<absent>" for row in compare_schemas(before, after)["schema"])


def test_metadata_container_spelling_and_nan_are_stable(metadata):
    metadata["flux"]["attributes"]["FILL_VALUE"] = float("nan")
    after = deepcopy(metadata)
    after["flux"]["shape"] = [10, 2]
    after["flux"]["dimension_names"] = ["time", "energy"]
    after["flux"]["attributes"]["FILL_VALUE"] = float("nan")
    assert not any(compare_schemas(metadata, after).values())
    assert semantic_key(metadata) == semantic_key(after)


def test_comparison_does_not_mutate_metadata(metadata):
    original = deepcopy(metadata)
    semantic_key(metadata)
    compare_schemas(metadata, {})
    assert metadata == original
