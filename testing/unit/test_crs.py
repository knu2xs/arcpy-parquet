"""Offline tests for CRS resolution, planning, and warning behavior."""

import logging
import warnings
from typing import Any

import pytest

from arcpy_parquet._crs import (
    CrsResolution,
    plan_crs,
    resolve_source_crs,
    warn_assumed_wgs84,
)
from arcpy_parquet._errors import CrsAssumptionWarning


@pytest.mark.parametrize(
    ("metadata", "reason"),
    [
        ({}, "is absent"),
        ({"crs": None}, "is null"),
        ({"crs": {"name": "unknown CRS"}}, "could not be resolved"),
    ],
)
def test_missing_null_and_unresolvable_crs_assume_wgs84(
    metadata: dict[str, Any], reason: str
) -> None:
    """Resolve unknown CRS metadata to WGS 84 while retaining the reason."""
    resolution = resolve_source_crs(
        metadata,
        column_name="shape",
        projjson_resolver=lambda definition: None,
    )

    assert resolution.spatial_reference == 4326
    assert resolution.assumed
    assert reason in (resolution.reason or "")


@pytest.mark.parametrize(
    ("metadata", "expected_wkid"),
    [
        ({"crs": {"id": {"authority": "EPSG", "code": 3857}}}, 3857),
        ({"crs": {"id": {"authority": "OGC", "code": "CRS84"}}}, 4326),
    ],
)
def test_resolvable_identifier_is_used_without_assumption(
    metadata: dict[str, Any], expected_wkid: int
) -> None:
    """Resolve recognized CRS identifiers without assuming a fallback."""
    resolution = resolve_source_crs(metadata)

    assert resolution.spatial_reference == expected_wkid
    assert not resolution.assumed
    assert resolution.reason is None


def test_source_override_wins_and_suppresses_assumption() -> None:
    """Explicit source CRS assigns the coordinates regardless of metadata."""
    resolution = resolve_source_crs({"crs": None}, source_override="EPSG:26910")

    assert resolution.spatial_reference == "EPSG:26910"
    assert not resolution.assumed


def test_idless_projjson_uses_resolver_and_unresolved_falls_back() -> None:
    """Use a valid id-less definition and warn-worthy fallback on resolver failure."""
    definition = {"type": "GeographicCRS", "name": "Example"}
    resolved = resolve_source_crs(
        {"crs": definition},
        projjson_resolver=lambda value: "WKT_EXAMPLE",
    )
    unresolved = resolve_source_crs(
        {"crs": definition},
        projjson_resolver=lambda value: None,
        column_name="centroid",
    )

    assert resolved.spatial_reference == "WKT_EXAMPLE"
    assert not resolved.assumed
    assert unresolved.spatial_reference == 4326
    assert unresolved.assumed
    assert "centroid" in (unresolved.reason or "")


def test_invalid_explicit_crs_is_rejected() -> None:
    """Reject explicit CRS values rather than silently using metadata."""
    with pytest.raises(ValueError, match="source_spatial_reference"):
        resolve_source_crs({"crs": {"id": {"authority": "EPSG", "code": 4326}}}, "")

    with pytest.raises(ValueError, match="output_spatial_reference"):
        plan_crs(CrsResolution(4326), "not-a-crs")


def test_crs_plan_transforms_only_for_a_different_output_reference() -> None:
    """Keep coordinates unchanged unless an explicit output CRS differs."""
    unchanged = plan_crs(CrsResolution(4326))
    changed = plan_crs(CrsResolution(4326), 3857, "WGS_1984_Web_Mercator_Auxiliary_Sphere")

    assert not unchanged.project_coordinates
    assert unchanged.source_spatial_reference == unchanged.output_spatial_reference
    assert changed.project_coordinates
    assert changed.transformation == "WGS_1984_Web_Mercator_Auxiliary_Sphere"

    with pytest.raises(ValueError, match="requires output_spatial_reference"):
        plan_crs(CrsResolution(4326), transformation="some transformation")


def test_assumption_warning_and_log_are_emitted_together(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Warn and log one identical message naming the geometry and reason."""
    caplog.set_level(logging.WARNING, logger="arcpy_parquet")

    with pytest.warns(CrsAssumptionWarning, match="geometry column 'shape'"):
        warn_assumed_wgs84("shape", "metadata is null")

    records = [
        record
        for record in caplog.records
        if record.name == "arcpy_parquet" and "geometry column 'shape'" in record.message
    ]
    assert len(records) == 1
    assert "metadata is null" in records[0].message


def test_warning_escalated_to_error_is_logged_before_raising(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Preserve the log message when callers turn assumptions into errors."""
    caplog.set_level(logging.WARNING, logger="arcpy_parquet")

    with warnings.catch_warnings():
        warnings.simplefilter("error", CrsAssumptionWarning)
        with pytest.raises(CrsAssumptionWarning):
            warn_assumed_wgs84("geometry", "CRS is absent", stacklevel=1)

    assert any("CRS is absent" in record.message for record in caplog.records)
