"""Licensed ArcPy integration tests for export option preflight."""

from pathlib import Path

import arcpy
import pyarrow.dataset as ds
import pytest

from arcpy_parquet import features_to_parquet
from arcpy_parquet._export import (
    iter_feature_batches,
    resolve_export_fields,
    validate_export_options,
)


def test_export_validation_normalizes_fields_and_partitions(
    point_feature_class: Path, tmp_path: Path
) -> None:
    """Resolve default and selected attribute fields before writing output."""
    output = tmp_path / "output"
    validation = validate_export_options(
        point_feature_class,
        output,
        fields=["LABEL"],
        partition_columns="LABEL",
    )

    assert validation.fields == ["LABEL"]
    assert validation.partition_columns == ["LABEL"]
    assert validation.geometry_format == "GEOPARQUET"
    assert not output.exists()
    assert resolve_export_fields(None, validation.description) == [
        "LABEL",
        "OPTIONAL",
    ]
    assert resolve_export_fields(
        ["OPTIONAL", "LABEL"], validation.description
    ) == ["OPTIONAL", "LABEL"]


@pytest.mark.parametrize(
    ("options", "error", "message"),
    [
        ({"fields": ["MISSING"]}, ValueError, "ordinary attributes"),
        ({"partition_columns": "MISSING"}, ValueError, "Partition fields"),
        ({"batch_size": 0}, ValueError, "positive integer"),
        (
            {"centroid_column": "center", "geometry_format": "XY"},
            ValueError,
            "centroid_column",
        ),
        (
            {"output_spatial_reference": 3857, "geometry_format": "H3"},
            ValueError,
            "H3 export",
        ),
        (
            {"h3_resolution": 16, "geometry_format": "H3"},
            ValueError,
            "0 through 15",
        ),
        (
            {"output_spatial_reference": "not-a-crs"},
            ValueError,
            "output_spatial_reference",
        ),
    ],
)
def test_invalid_export_options_fail_before_creating_output(
    point_feature_class: Path,
    tmp_path: Path,
    options: dict[str, object],
    error: type[Exception],
    message: str,
) -> None:
    """Reject invalid inputs and combinations without touching the output."""
    output = tmp_path / "must-not-exist"

    with pytest.raises(error, match=message):
        features_to_parquet(point_feature_class, output, **options)

    assert not output.exists()


def test_missing_source_and_invalid_batch_type_fail_preflight(
    point_feature_class: Path, tmp_path: Path,
) -> None:
    """Report a missing source and reject booleans as batch sizes."""
    missing = tmp_path / "missing"
    with pytest.raises(FileNotFoundError, match="does not exist"):
        features_to_parquet(missing, tmp_path / "output")

    with pytest.raises(ValueError, match="positive integer"):
        validate_export_options(
            point_feature_class,
            tmp_path / "output",
            batch_size=True,
        )


def test_export_options_are_keyword_only(point_feature_class: Path, tmp_path: Path) -> None:
    """Reject legacy positional options before performing any export work."""
    with pytest.raises(TypeError):
        features_to_parquet(
            point_feature_class,
            tmp_path / "output",
            ["LABEL"],
        )


def _add_point_rows(feature_class: Path) -> None:
    """Append four distinguishable records to a temporary point feature class."""
    geometry = arcpy.PointGeometry(
        arcpy.Point(-122.3, 47.6), arcpy.SpatialReference(4326)
    )
    with arcpy.da.InsertCursor(
        str(feature_class), ["LABEL", "OPTIONAL", "SHAPE@"]
    ) as cursor:
        for value in range(1, 5):
            cursor.insertRow([f"row-{value}", value, geometry])


def test_cursor_batches_filter_and_project(
    point_feature_class: Path,
) -> None:
    """Yield bounded, filtered cursor batches with the requested geometry CRS."""
    _add_point_rows(point_feature_class)

    batches = list(
        iter_feature_batches(
            str(point_feature_class),
            ["LABEL", "OPTIONAL"],
            batch_size=2,
            where_clause="OPTIONAL >= 2",
        )
    )
    assert [len(batch) for batch in batches] == [2, 1]
    assert [row[0] for batch in batches for row in batch] == ["row-2", "row-3", "row-4"]

    assert list(
        iter_feature_batches(
            str(point_feature_class),
            ["LABEL"],
            batch_size=2,
            where_clause="OPTIONAL < 0",
        )
    ) == []

    projected_xy = next(
        iter_feature_batches(
            str(point_feature_class),
            ["SHAPE@XY"],
            batch_size=1,
            spatial_reference=arcpy.SpatialReference(3857),
        )
    )[0][0]
    assert projected_xy[0] < -1_000_000
    assert projected_xy[1] > 5_000_000


@pytest.mark.parametrize(
    ("batch_size", "expected_sizes"),
    [(1, [1, 1, 1, 1, 1]), (5, [5]), (2, [2, 2, 1])],
)
def test_cursor_batch_sizes_cover_exact_and_partial_batches(
    point_feature_class: Path, batch_size: int, expected_sizes: list[int]
) -> None:
    """Yield all rows at single-row, exact-boundary and remainder sizes."""
    _add_point_rows(point_feature_class)

    batches = list(
        iter_feature_batches(
            str(point_feature_class),
            ["LABEL"],
            batch_size=batch_size,
        )
    )

    assert [len(batch) for batch in batches] == expected_sizes


def test_public_export_applies_filter_and_field_selection(
    point_feature_class: Path, tmp_path: Path
) -> None:
    """Write only selected fields and rows matching the ArcPy SQL filter."""
    _add_point_rows(point_feature_class)
    output = tmp_path / "filtered"

    features_to_parquet(
        point_feature_class,
        output,
        fields=["LABEL"],
        where_clause="OPTIONAL >= 2",
        include_geometry=False,
        batch_size=2,
    )

    table = ds.dataset(output, format="parquet").to_table()
    assert table.column_names == ["LABEL"]
    assert sorted(table.column("LABEL").to_pylist()) == ["row-2", "row-3", "row-4"]
