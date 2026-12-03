"""Licensed ArcPy round-trip tests using generated feature classes."""

from __future__ import annotations

from pathlib import Path

import arcpy
import pytest

from arcpy_parquet import features_to_parquet, parquet_to_features


@pytest.mark.parametrize(
    ("fixture_name", "shape_type"),
    [
        ("point_feature_class", "Point"),
        ("line_feature_class", "Polyline"),
        ("polygon_feature_class", "Polygon"),
    ],
)
def test_real_feature_class_roundtrip(
    request: pytest.FixtureRequest,
    tmp_path: Path,
    tmp_gdb: Path,
    fixture_name: str,
    shape_type: str,
) -> None:
    """Preserve geometry, null attributes, and CRS across shape families."""
    source = request.getfixturevalue(fixture_name)
    original_rows = []
    with arcpy.da.SearchCursor(
        str(source), ["LABEL", "OPTIONAL", "SHAPE@WKB"]
    ) as cursor:
        for label, optional, geometry_wkb in cursor:
            original_rows.append(
                (
                    label,
                    optional,
                    bytes(geometry_wkb) if geometry_wkb else None,
                )
            )

    dataset_path = tmp_path / f"{fixture_name}_dataset"
    features_to_parquet(
        source,
        dataset_path,
        fields=["LABEL", "OPTIONAL"],
        part_name="round-trip",
        batch_size=1,
    )
    result = parquet_to_features(
        dataset_path,
        tmp_gdb / f"{fixture_name}_roundtrip",
        batch_size=1,
        build_spatial_index=False,
        compact=False,
    )

    assert arcpy.Describe(str(result)).shapeType == shape_type
    assert arcpy.Describe(str(result)).spatialReference.factoryCode == 4326
    with arcpy.da.SearchCursor(
        str(result), ["LABEL", "OPTIONAL", "SHAPE@WKB"]
    ) as cursor:
        actual_rows = [
            (label, optional, bytes(geometry_wkb) if geometry_wkb else None)
            for label, optional, geometry_wkb in cursor
        ]
    assert actual_rows == original_rows


def test_partitioned_export_roundtrip_restores_partition_attributes(
    point_feature_class: Path,
    tmp_path: Path,
    tmp_gdb: Path,
) -> None:
    """Restore Hive partition values as feature-class attributes on import."""
    geometry = arcpy.PointGeometry(
        arcpy.Point(-122.3, 47.6), arcpy.SpatialReference(4326)
    )
    with arcpy.da.InsertCursor(
        str(point_feature_class), ["LABEL", "OPTIONAL", "SHAPE@"]
    ) as cursor:
        for index in range(1, 5):
            cursor.insertRow([f"zone-{index}", index, geometry])

    dataset_path = tmp_path / "partitioned_roundtrip"
    features_to_parquet(
        point_feature_class,
        dataset_path,
        fields=["LABEL", "OPTIONAL"],
        partition_columns=["OPTIONAL"],
        part_name="partitioned",
        batch_size=2,
    )
    result = parquet_to_features(
        dataset_path,
        tmp_gdb / "partitioned_roundtrip",
        batch_size=1,
        build_spatial_index=False,
        compact=False,
    )

    with arcpy.da.SearchCursor(str(result), ["LABEL", "OPTIONAL"]) as cursor:
        actual_values = set(cursor)
    expected_values = {("sample", None)} | {
        (f"zone-{index}", index) for index in range(1, 5)
    }
    assert actual_values == expected_values


def test_secondary_centroid_geometry_roundtrip(
    polygon_feature_class: Path,
    tmp_path: Path,
    tmp_gdb: Path,
) -> None:
    """Select the exported centroid geometry and import it as a point class."""
    dataset_path = tmp_path / "centroid_roundtrip"
    features_to_parquet(
        polygon_feature_class,
        dataset_path,
        centroid_column="centroid",
        batch_size=1,
    )
    result = parquet_to_features(
        dataset_path,
        tmp_gdb / "centroid_roundtrip",
        geometry_column="centroid",
        batch_size=1,
        build_spatial_index=False,
        compact=False,
    )

    assert arcpy.Describe(str(result)).shapeType == "Point"
    with arcpy.da.SearchCursor(
        str(result), ["LABEL", "OPTIONAL", "SHAPE@XY"]
    ) as cursor:
        rows = list(cursor)
    assert len(rows) == 1
    assert rows[0][:2] == ("sample", None)
    assert rows[0][2] == pytest.approx((-122.3, 47.6))


def test_filtered_field_selection_roundtrip_uses_named_bounded_parts(
    point_feature_class: Path,
    tmp_path: Path,
    tmp_gdb: Path,
) -> None:
    """Round-trip filtered fields through uniquely named small parts."""
    geometry = arcpy.PointGeometry(
        arcpy.Point(-122.3, 47.6), arcpy.SpatialReference(4326)
    )
    with arcpy.da.InsertCursor(
        str(point_feature_class), ["LABEL", "OPTIONAL", "SHAPE@"]
    ) as cursor:
        cursor.insertRow(["keep", 1, geometry])
        cursor.insertRow(["drop", 2, geometry])

    dataset_path = tmp_path / "filtered_roundtrip"
    features_to_parquet(
        point_feature_class,
        dataset_path,
        fields=["LABEL"],
        where_clause="LABEL <> 'drop'",
        part_name="filtered",
        batch_size=1,
    )
    assert all(
        "filtered" in part.name for part in dataset_path.glob("*.parquet")
    )

    result = parquet_to_features(
        dataset_path,
        tmp_gdb / "filtered_roundtrip",
        batch_size=1,
        build_spatial_index=False,
        compact=False,
    )
    fields = {field.name for field in arcpy.ListFields(str(result))}
    assert "LABEL" in fields
    assert "OPTIONAL" not in fields
    with arcpy.da.SearchCursor(str(result), ["LABEL"]) as cursor:
        assert list(cursor) == [("sample",), ("keep",)]
