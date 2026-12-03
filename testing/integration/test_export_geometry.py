"""Licensed ArcPy integration tests for exported geometry batches."""

import json
import hashlib
import importlib
from pathlib import Path
import warnings

import arcpy
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from arcpy_parquet import features_to_parquet
from arcpy_parquet._export import (
    batch_to_table,
    build_part_geo_metadata,
    iter_feature_batches,
)
from arcpy_parquet._errors import CrsAssumptionWarning
from arcpy_parquet._metadata import get_geometry_columns, read_file_geo_metadata


@pytest.mark.parametrize(
    ("fixture_name", "geometry_type"),
    [
        ("point_feature_class", "Point"),
        ("line_feature_class", "LineString"),
        ("polygon_feature_class", "Polygon"),
    ],
)
def test_geoparquet_export_has_per_part_geometry_metadata(
    request: pytest.FixtureRequest,
    tmp_path: Path,
    fixture_name: str,
    geometry_type: str,
) -> None:
    """Write real ArcPy geometries as WKB with valid per-part declarations."""
    feature_class = request.getfixturevalue(fixture_name)
    output = tmp_path / "geoparquet"

    features_to_parquet(feature_class, output, batch_size=1)

    parts = list(output.glob("*.parquet"))
    assert len(parts) == 1
    metadata = read_file_geo_metadata(parts[0])
    assert metadata["primary_column"] == "geometry"
    assert metadata["columns"]["geometry"]["geometry_types"] == [geometry_type]
    assert len(metadata["columns"]["geometry"]["bbox"]) == 4
    assert pq.read_table(parts[0]).column("geometry")[0].as_py()


def test_multipart_geometry_types_are_reported(
    line_feature_class: Path, tmp_path: Path
) -> None:
    """Include multipart geometry variants in the part's declared type set."""
    spatial_reference = arcpy.SpatialReference(4326)
    multipart_line = arcpy.Polyline(
        arcpy.Array(
            [
                arcpy.Array(
                    [arcpy.Point(-122.3, 47.6), arcpy.Point(-122.2, 47.7)]
                ),
                arcpy.Array(
                    [arcpy.Point(-122.1, 47.8), arcpy.Point(-122.0, 47.9)]
                ),
            ]
        ),
        spatial_reference,
    )
    with arcpy.da.InsertCursor(
        str(line_feature_class), ["LABEL", "OPTIONAL", "SHAPE@"]
    ) as cursor:
        cursor.insertRow(["multipart", 2, multipart_line])

    output = tmp_path / "multipart"
    features_to_parquet(line_feature_class, output, batch_size=2)

    metadata = read_file_geo_metadata(next(output.glob("*.parquet")))
    assert metadata["columns"]["geometry"]["geometry_types"] == [
        "LineString",
        "MultiLineString",
    ]


def test_output_projection_updates_coordinates_and_crs_metadata(
    point_feature_class: Path, tmp_path: Path
) -> None:
    """Project exported WKB and describe the projected coordinates' CRS."""
    output = tmp_path / "projected"

    features_to_parquet(
        point_feature_class,
        output,
        output_spatial_reference=3857,
    )

    part = next(output.glob("*.parquet"))
    table = pq.read_table(part)
    metadata = read_file_geo_metadata(part)
    bbox = metadata["columns"]["geometry"]["bbox"]
    crs_json = metadata["columns"]["geometry"]["crs"]
    assert bbox[0] < -1_000_000
    assert bbox[1] > 5_000_000
    assert "3857" in json.dumps(crs_json)
    assert table.column("geometry")[0].as_py()


@pytest.mark.parametrize(
    ("fixture_name", "primary_type", "centroid_xy"),
    [
        ("point_feature_class", "Point", (-122.3, 47.6)),
        ("polygon_feature_class", "Polygon", (-122.3, 47.6)),
    ],
)
def test_centroid_column_is_secondary_wkb_geometry(
    request: pytest.FixtureRequest,
    tmp_path: Path,
    fixture_name: str,
    primary_type: str,
    centroid_xy: tuple[float, float],
) -> None:
    """Keep the original WKB and add a correctly described centroid column."""
    feature_class = request.getfixturevalue(fixture_name)
    output = tmp_path / "with-centroid"

    features_to_parquet(
        feature_class,
        output,
        centroid_column="center",
    )

    part = next(output.glob("*.parquet"))
    table = pq.read_table(part)
    metadata = read_file_geo_metadata(part)
    columns = metadata["columns"]
    assert metadata["primary_column"] == "geometry"
    assert columns["geometry"]["geometry_types"] == [primary_type]
    assert columns["center"]["geometry_types"] == ["Point"]
    assert columns["center"]["crs"] == columns["geometry"]["crs"]
    assert get_geometry_columns(output) == ["geometry", "center"]
    assert table.column("geometry")[0].as_py()

    from osgeo import ogr

    center = ogr.CreateGeometryFromWkb(table.column("center")[0].as_py())
    assert center.GetX() == pytest.approx(centroid_xy[0])
    assert center.GetY() == pytest.approx(centroid_xy[1])


@pytest.mark.parametrize(
    ("geometry_format", "expected_column"),
    [
        ("GEOPARQUET", "geometry"),
        ("XY", "x_lon"),
        ("GEOJSON", "geojson"),
        ("H3", "h3_index"),
    ],
)
def test_batch_to_table_preserves_geometry_formats(
    point_feature_class: Path,
    geometry_format: str,
    expected_column: str,
) -> None:
    """Convert point geometry to each supported output representation."""
    description = arcpy.da.Describe(str(point_feature_class))
    fields = [
        field
        for field in description["fields"]
        if field.name in {"LABEL", "OPTIONAL"}
    ]
    rows = next(
        iter_feature_batches(
            str(point_feature_class),
            ["LABEL", "OPTIONAL", "SHAPE@"],
            batch_size=1,
        )
    )
    h3_module = None
    if geometry_format == "H3":
        import h3

        h3_module = h3

    table = batch_to_table(
        rows,
        fields,
        geometry_format=geometry_format,
        include_geometry=True,
        has_shape=True,
        input_shape_type="POINT",
        h3_module=h3_module,
        h3_resolution=9,
    )

    assert expected_column in table.column_names
    value = table.column(expected_column)[0].as_py()
    if geometry_format == "GEOPARQUET":
        assert isinstance(value, bytes)
    elif geometry_format == "XY":
        assert table.column("x_lon")[0].as_py() == pytest.approx(-122.3)
        assert table.column("y_lat")[0].as_py() == pytest.approx(47.6)
    elif geometry_format == "GEOJSON":
        assert json.loads(value)["type"] == "Point"
    else:
        assert isinstance(value, str)
        assert h3_module.is_valid_cell(value)


@pytest.mark.parametrize(
    ("geometry_format", "expected_column"),
    [
        ("XY", "x_lon"),
        ("GEOJSON", "geojson"),
        ("H3", "h3_index"),
    ],
)
def test_public_export_writes_legacy_geometry_formats(
    point_feature_class: Path,
    tmp_path: Path,
    geometry_format: str,
    expected_column: str,
) -> None:
    """Keep the existing non-GeoParquet export formats working end to end."""
    output = tmp_path / geometry_format.lower()

    features_to_parquet(
        point_feature_class,
        output,
        geometry_format=geometry_format,
    )

    table = pq.read_table(next(output.glob("*.parquet")))
    assert expected_column in table.column_names
    value = table.column(expected_column)[0].as_py()
    if geometry_format == "GEOJSON":
        assert json.loads(value)["type"] == "Point"
    elif geometry_format == "H3":
        import h3

        assert h3.is_valid_cell(value)


def test_null_shapes_and_unknown_crs_metadata(
    point_feature_class: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Keep null WKB values and omit the bbox for all-null geometry batches."""
    with arcpy.da.InsertCursor(
        str(point_feature_class), ["LABEL", "OPTIONAL", "SHAPE@"]
    ) as cursor:
        cursor.insertRow(["null-shape", None, None])

    fields = [
        field
        for field in arcpy.da.Describe(str(point_feature_class))["fields"]
        if field.name in {"LABEL", "OPTIONAL"}
    ]
    null_rows = list(
        iter_feature_batches(
            str(point_feature_class),
            ["LABEL", "OPTIONAL", "SHAPE@"],
            batch_size=2,
            where_clause="LABEL = 'null-shape'",
        )
    )
    table = batch_to_table(
        null_rows[0],
        fields,
        geometry_format="GEOPARQUET",
        include_geometry=True,
        has_shape=True,
        input_shape_type="POINT",
        centroid_column="center",
    )
    assert table.column("OPTIONAL")[0].as_py() is None
    assert table.column("geometry")[0].as_py() is None
    assert table.column("center")[0].as_py() is None

    with pytest.warns(CrsAssumptionWarning):
        metadata = build_part_geo_metadata(
            [None],
            arcpy.SpatialReference(),
        )
    geometry_metadata = metadata["columns"]["geometry"]
    assert geometry_metadata["geometry_types"] == []
    assert "bbox" not in geometry_metadata
    assert geometry_metadata["crs"] is None
    assert "WARNING" in caplog.text


def test_unknown_crs_warning_as_error_precedes_output_creation(
    tmp_gdb: Path, tmp_path: Path
) -> None:
    """Leave no output behind when the CRS assumption warning is escalated."""
    feature_class = tmp_gdb / "unknown_point"
    arcpy.management.CreateFeatureclass(
        str(tmp_gdb),
        feature_class.name,
        "POINT",
    )
    with arcpy.da.InsertCursor(str(feature_class), ["SHAPE@"]) as cursor:
        cursor.insertRow([arcpy.PointGeometry(arcpy.Point(-122.3, 47.6))])

    output = tmp_path / "must-not-be-created"
    with warnings.catch_warnings():
        warnings.simplefilter("error", CrsAssumptionWarning)
        with pytest.raises(CrsAssumptionWarning):
            features_to_parquet(feature_class, output)

    assert not output.exists()


def test_hive_partitions_restore_values_and_named_parts_are_unique(
    point_feature_class: Path, tmp_path: Path
) -> None:
    """Write multi-level Hive partitions with unique identifying part names."""
    with arcpy.da.InsertCursor(
        str(point_feature_class), ["LABEL", "OPTIONAL", "SHAPE@"]
    ) as cursor:
        geometry = arcpy.PointGeometry(
            arcpy.Point(-122.3, 47.6), arcpy.SpatialReference(4326)
        )
        for value in range(1, 5):
            cursor.insertRow(
                [f"zone-{value}", value, geometry]
            )

    output = tmp_path / "partitioned"
    options = {
        "fields": ["LABEL", "OPTIONAL"],
        "where_clause": "OPTIONAL IS NOT NULL",
        "partition_columns": ["OPTIONAL", "LABEL"],
        "part_name": "Roads / North",
        "batch_size": 2,
    }
    features_to_parquet(point_feature_class, output, **options)

    first_parts = set(output.rglob("*.parquet"))
    first_hashes = {
        part: hashlib.sha256(part.read_bytes()).hexdigest()
        for part in first_parts
    }
    assert len(first_parts) == 4
    assert all("part-roads-north-" in part.name for part in first_parts)
    table = ds.dataset(output, format="parquet", partitioning="hive").to_table()
    first_pairs = set(
        zip(
            table.column("OPTIONAL").to_pylist(),
            table.column("LABEL").to_pylist(),
        )
    )
    assert first_pairs == {(value, f"zone-{value}") for value in range(1, 5)}

    features_to_parquet(point_feature_class, output, **options)
    all_parts = set(output.rglob("*.parquet"))
    second_parts = all_parts - first_parts
    assert len(all_parts) == 8
    assert len(second_parts) == 4
    assert {
        part: hashlib.sha256(part.read_bytes()).hexdigest()
        for part in first_parts
    } == first_hashes
    assert {part.name for part in first_parts}.isdisjoint(
        part.name for part in second_parts
    )


def test_incompatible_appends_and_unrecognized_content_are_non_destructive(
    point_feature_class: Path, tmp_path: Path
) -> None:
    """Reject schema, CRS, format, geometry and directory conflicts pre-write."""
    output = tmp_path / "existing"
    features_to_parquet(point_feature_class, output, centroid_column="center")
    original_parts = set(output.rglob("*.parquet"))
    original_hashes = {
        part: hashlib.sha256(part.read_bytes()).hexdigest()
        for part in original_parts
    }

    incompatible_options = [
        {"fields": ["LABEL"]},
        {"output_spatial_reference": 3857},
        {"geometry_format": "XY"},
        {"centroid_column": "alternate_center"},
    ]
    for options in incompatible_options:
        with pytest.raises(ValueError, match="incompatible"):
            features_to_parquet(point_feature_class, output, **options)
        assert set(output.rglob("*.parquet")) == original_parts
        assert {
            part: hashlib.sha256(part.read_bytes()).hexdigest()
            for part in original_parts
        } == original_hashes

    unrecognized_file = output / "notes.txt"
    unrecognized_file.write_text("not part of the dataset", encoding="utf-8")
    with pytest.raises(ValueError, match="Unrecognized file"):
        features_to_parquet(point_feature_class, output)
    with pytest.raises(ValueError, match="Unrecognized file"):
        features_to_parquet(point_feature_class, output, overwrite=True)
    assert set(output.rglob("*.parquet")) == original_parts
    assert {
        part: hashlib.sha256(part.read_bytes()).hexdigest()
        for part in original_parts
    } == original_hashes
    assert unrecognized_file.read_text(encoding="utf-8") == "not part of the dataset"


def test_explicit_overwrite_replaces_dataset_and_preserves_siblings(
    point_feature_class: Path, tmp_path: Path
) -> None:
    """Replace only the target dataset when explicit overwrite succeeds."""
    output = tmp_path / "replace-me"
    sibling = tmp_path / "keep.txt"
    sibling.write_text("unrelated", encoding="utf-8")
    features_to_parquet(point_feature_class, output)
    old_parts = set(output.rglob("*.parquet"))
    assert old_parts

    features_to_parquet(
        point_feature_class,
        output,
        geometry_format="XY",
        overwrite=True,
    )

    new_parts = set(output.rglob("*.parquet"))
    assert len(new_parts) == 1
    assert new_parts.isdisjoint(old_parts)
    assert pq.read_table(next(iter(new_parts))).column_names[-2:] == [
        "x_lon",
        "y_lat",
    ]
    assert sibling.read_text(encoding="utf-8") == "unrelated"
    assert not list(tmp_path.glob(".replace-me.staging-*"))
    assert not list(tmp_path.glob(".replace-me.backup-*"))


def test_failed_overwrite_preserves_target_and_cleans_staging(
    point_feature_class: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Leave the previous dataset intact when writing the stage fails."""
    output = tmp_path / "stable"
    sibling = tmp_path / "keep.txt"
    sibling.write_text("unrelated", encoding="utf-8")
    features_to_parquet(point_feature_class, output)
    original_parts = set(output.rglob("*.parquet"))
    original_hashes = {
        part: hashlib.sha256(part.read_bytes()).hexdigest()
        for part in original_parts
    }

    converter_module = importlib.import_module("arcpy_parquet.__main__")

    def fail_write(*args: object, **kwargs: object) -> None:
        """Inject a part-write failure after staging begins."""
        raise RuntimeError("injected write failure")

    monkeypatch.setattr(converter_module, "write_export_batches", fail_write)
    with pytest.raises(RuntimeError, match="injected write failure"):
        features_to_parquet(point_feature_class, output, overwrite=True)

    assert set(output.rglob("*.parquet")) == original_parts
    assert {
        part: hashlib.sha256(part.read_bytes()).hexdigest()
        for part in original_parts
    } == original_hashes
    assert not list(tmp_path.glob(".stable.staging-*"))
    assert not list(tmp_path.glob(".stable.backup-*"))
    assert sibling.read_text(encoding="utf-8") == "unrelated"
