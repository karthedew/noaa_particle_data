"""Opt-in write tutorial validation against the local Polaris/RustFS deployment."""

import os
from uuid import uuid4

import pytest

if os.environ.get("NOAA_LIVE_WRITE_TESTS") != "1":
    pytest.skip("Set NOAA_LIVE_WRITE_TESTS=1 and use deployment/with-writer.sh",
                allow_module_level=True)

pytest.importorskip("marimo")

import xarray as xr  # noqa: E402

from notebooks.polaris_xarray_write import app  # noqa: E402


def test_vended_xarray_create_update_preserves_history_and_replays(monkeypatch):
    name = f"xarray-demo-test-{uuid4().hex[:12]}"
    monkeypatch.setenv("POLARIS_REPOSITORY", name)
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    _, first = app.run(defs={"execute_writes": True})
    old, new = first["old"], first["new"]
    assert set(old.data_vars) == {"flux"}
    assert set(new.data_vars) == {"flux", "quality"}
    assert old.flux.values[0, 0] == 1.0
    assert new.flux.values[0, 0] == 1.1
    assert new.quality.dtype.name == "uint8"
    assert old.time_gps_ns.dtype.name == new.time_gps_ns.dtype.name == "int64"
    assert new.flux.attrs["units"] == old.flux.attrs["units"]
    assert first["updated_repo"].list_tags() == {"v1", "v2"}
    assert len(list(first["updated_repo"].ancestry(branch="main"))) == 3

    # The session opened before v2 was committed must still expose v1.
    pinned = xr.open_zarr(first["first_session"].store, group="observations",
                          consolidated=False, chunks=None, mask_and_scale=False,
                          decode_times=False, decode_timedelta=False).load()
    xr.testing.assert_identical(pinned, old)
    _, replay = app.run(defs={"execute_writes": True})
    assert replay["first_snapshot"] == first["first_snapshot"]
    assert replay["second_snapshot"] == first["second_snapshot"]
    assert len(list(replay["updated_repo"].ancestry(branch="main"))) == 3
    xr.testing.assert_identical(replay["new"], new)

    # The demo writer cannot request storage-write credentials for the NOAA archive.
    with pytest.raises(first["PolarisRequestError"]) as error:
        first["polaris_request"](
            "GET", "/api/catalog/polaris/v1/noaa/namespaces/gps/icechunk-repositories/"
            "ns63?access-mode=read-write", delegation=True,
        )
    assert error.value.status == 403
