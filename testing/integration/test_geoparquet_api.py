"""API-level tests for GeoParquet conversion entry points."""

from __future__ import annotations

import arcpy
import pytest

from arcpy_parquet import (
    features_to_parquet,
    get_geometry_columns,
    parquet_to_features,
)


def test_public_parquet_exports_are_callable() -> None:
    """Validate primary API exports are importable and callable objects."""
    assert callable(features_to_parquet)
    assert callable(parquet_to_features)
    assert callable(get_geometry_columns)


def test_batch_size_validation_does_not_create_output(
    point_feature_class, tmp_path
) -> None:
    """Reject an invalid batch size before creating the dataset directory."""
    output = tmp_path / "invalid_batch_size"

    with pytest.raises(ValueError, match="batch_size"):
        features_to_parquet(point_feature_class, output, batch_size=0)

    assert not output.exists()


def test_export_import_quickstart_smoke(
    point_feature_class, tmp_path, tmp_gdb
) -> None:
    """Run the documented conversion workflow against a temporary class."""
    dataset_path = tmp_path / "quickstart_dataset"
    features_to_parquet(point_feature_class, dataset_path, batch_size=1)
    assert get_geometry_columns(dataset_path) == ["geometry"]

    output = parquet_to_features(
        dataset_path,
        tmp_gdb / "quickstart_import",
        batch_size=1,
        build_spatial_index=False,
        compact=False,
    )
    assert arcpy.Exists(str(output))
    assert int(arcpy.management.GetCount(str(output)).getOutput(0)) == 1
