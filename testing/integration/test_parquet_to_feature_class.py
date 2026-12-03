"""
Comprehensive test suite for parquet_to_features function.

This module contains tests for:
- GeoParquet format with single and multiple geometry columns
- COORDINATES format with XY coordinate columns
- H3 format with H3 index columns
- Schema validation and error handling
- Partitioned datasets
- Sample count functionality
- Spatial reference handling
- Complex data types
"""

from pathlib import Path
import sys
import tempfile
import importlib.util
import logging
import warnings

import arcpy
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

# get paths to useful resources
self_pth = Path(__file__)
dir_test = self_pth.parent
dir_prj = dir_test.parent.parent

dir_src = dir_prj / "src"
dir_data = dir_prj / "data"
dir_smpl = dir_data / "sample"
gdb_smpl = dir_smpl / "sample.gdb"

# insert the src directory into the path and import the project package
sys.path.insert(0, str(dir_src))
import arcpy_parquet
from arcpy_parquet.utils import pyarrow_utils as pyarrow_helpers

# set up logging
logger = arcpy_parquet.utils.get_logger(logger_name=Path(__file__).stem, level="DEBUG")

# check if optional dependencies are available
HAS_H3 = importlib.util.find_spec("h3") is not None


# ========================================================================================
# Helper Functions
# ========================================================================================


def _point_wkb(x: float, y: float, sr: arcpy.SpatialReference) -> bytes:
    """Build WKB bytes for a point using ArcPy geometry APIs only."""
    return bytes(arcpy.PointGeometry(arcpy.Point(x, y), sr).WKB)


def _polyline_wkb(points: list[tuple[float, float]], sr: arcpy.SpatialReference) -> bytes:
    """Build WKB bytes for a polyline using ArcPy geometry APIs only."""
    arr = arcpy.Array([arcpy.Point(x, y) for x, y in points])
    return bytes(arcpy.Polyline(arr, sr).WKB)


def _polygon_wkb(points: list[tuple[float, float]], sr: arcpy.SpatialReference) -> bytes:
    """Build WKB bytes for a polygon using ArcPy geometry APIs only."""
    arr = arcpy.Array([arcpy.Point(x, y) for x, y in points])
    return bytes(arcpy.Polygon(arr, sr).WKB)


def create_test_geoparquet(
    output_path: Path,
    geometry_type: str = "Point",
    num_rows: int = 100,
    spatial_reference: int = 4326,
    include_multiple_geometries: bool = False,
) -> Path:
    """
    Create a test GeoParquet file.

    Args:
        output_path: Where to save the GeoParquet file.
        geometry_type: Type of geometry (Point, LineString, Polygon).
        num_rows: Number of rows to create.
        spatial_reference: EPSG code for spatial reference.
        include_multiple_geometries: If True, include a secondary geometry column.

    Returns:
        Path to created GeoParquet file.
    """
    import json

    sr = arcpy.SpatialReference(spatial_reference)

    # create sample data
    data = {
        "id": list(range(num_rows)),
        "name": [f"Feature_{i}" for i in range(num_rows)],
        "value": [i * 10.5 for i in range(num_rows)],
    }

    # create geometries based on type
    if geometry_type == "Point":
        geoms = [_point_wkb(i * 0.1, i * 0.1, sr) for i in range(num_rows)]
        if include_multiple_geometries:
            geoms2 = [_point_wkb(i * 0.2, i * 0.2, sr) for i in range(num_rows)]
    elif geometry_type == "LineString":
        geoms = [
            _polyline_wkb([(i * 0.1, i * 0.1), (i * 0.1 + 1, i * 0.1 + 1)], sr)
            for i in range(num_rows)
        ]
        if include_multiple_geometries:
            geoms2 = [
                _polyline_wkb([(i * 0.2, i * 0.2), (i * 0.2 + 1, i * 0.2 + 1)], sr)
                for i in range(num_rows)
            ]
    elif geometry_type == "Polygon":
        geoms = [
            _polygon_wkb(
                [
                    (i * 0.1, i * 0.1),
                    (i * 0.1 + 1, i * 0.1),
                    (i * 0.1 + 1, i * 0.1 + 1),
                    (i * 0.1, i * 0.1 + 1),
                    (i * 0.1, i * 0.1),
                ],
                sr,
            )
            for i in range(num_rows)
        ]
        if include_multiple_geometries:
            geoms2 = [
                _polygon_wkb(
                    [
                        (i * 0.2, i * 0.2),
                        (i * 0.2 + 1, i * 0.2),
                        (i * 0.2 + 1, i * 0.2 + 1),
                        (i * 0.2, i * 0.2 + 1),
                        (i * 0.2, i * 0.2),
                    ],
                    sr,
                )
                for i in range(num_rows)
            ]
    else:
        raise ValueError(f"Unsupported geometry type: {geometry_type}")

    data["geometry"] = geoms
    if include_multiple_geometries:
        data["geometry2"] = geoms2

    # create PyArrow table
    table = pa.Table.from_pydict(data)

    # create GeoParquet metadata
    geo_metadata = pyarrow_helpers.get_geoparquet_header(
        geometry_type=geometry_type,
        encoding="WKB",
        spatial_reference=spatial_reference,
        column_name="geometry",
    )

    # add secondary geometry column metadata if needed
    if include_multiple_geometries:
        geo_metadata["columns"]["geometry2"] = {
            "encoding": "WKB",
            "geometry_types": [geometry_type],
            "crs": geo_metadata["columns"]["geometry"]["crs"],
        }

    # add metadata to schema
    schema = table.schema.with_metadata(
        {b"geo": json.dumps(geo_metadata).encode("utf-8")}
    )
    table = table.cast(schema)

    # write to parquet
    output_path.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path / "part-0.parquet")

    return output_path


def create_test_coordinates_parquet(
    output_path: Path,
    num_rows: int = 100,
    x_col: str = "longitude",
    y_col: str = "latitude",
) -> tuple[Path, list[str]]:
    """
    Create a test Parquet file with coordinate columns.

    Args:
        output_path: Where to save the Parquet file.
        num_rows: Number of rows to create.
        x_col: Name of the X coordinate column.
        y_col: Name of the Y coordinate column.

    Returns:
        Tuple of (Path to created Parquet file, list of coordinate column names).
    """
    data = {
        "id": list(range(num_rows)),
        "name": [f"Feature_{i}" for i in range(num_rows)],
        x_col: [i * 0.1 - 122.0 for i in range(num_rows)],
        y_col: [i * 0.1 + 47.0 for i in range(num_rows)],
        "value": [i * 10.5 for i in range(num_rows)],
    }

    table = pa.Table.from_pydict(data)
    output_path.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path / "part-0.parquet")

    return output_path, [x_col, y_col]


def create_test_h3_parquet(
    output_path: Path, num_rows: int = 100, h3_col: str = "h3_index"
) -> tuple[Path, str]:
    """
    Create a test Parquet file with H3 index column.

    Args:
        output_path: Where to save the Parquet file.
        num_rows: Number of rows to create.
        h3_col: Name of the H3 index column.

    Returns:
        Tuple of (Path to created Parquet file, H3 column name).
    """
    import h3

    h3_indices = [
        h3.latlng_to_cell(47.6 + index * 0.001, -122.3 + index * 0.001, 9)
        for index in range(5)
    ]

    data = {
        "id": list(range(num_rows)),
        "name": [f"Feature_{i}" for i in range(num_rows)],
        h3_col: [h3_indices[i % len(h3_indices)] for i in range(num_rows)],
        "value": [i * 10.5 for i in range(num_rows)],
    }

    table = pa.Table.from_pydict(data)
    output_path.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path / "part-0.parquet")

    return output_path, h3_col


def validate_feature_class(
    fc_path: Path,
    expected_shape_type: str,
    expected_count: int,
    expected_sr_wkid: int = None,
    expected_fields: list[str] = None,
) -> None:
    """
    Validate a feature class has expected properties.

    Args:
        fc_path: Path to feature class.
        expected_shape_type: Expected shape type (Point, Polyline, Polygon).
        expected_count: Expected feature count.
        expected_sr_wkid: Expected spatial reference WKID.
        expected_fields: Expected field names.
    """
    assert arcpy.Exists(str(fc_path)), f"Feature class does not exist: {fc_path}"

    desc = arcpy.Describe(str(fc_path))
    assert (
        desc.shapeType == expected_shape_type
    ), f"Shape type mismatch: {desc.shapeType} != {expected_shape_type}"

    count = int(arcpy.management.GetCount(str(fc_path)).getOutput(0))
    assert (
        count == expected_count
    ), f"Feature count mismatch: {count} != {expected_count}"

    if expected_sr_wkid is not None:
        sr = arcpy.Describe(str(fc_path)).spatialReference
        assert (
            sr.factoryCode == expected_sr_wkid
        ), f"Spatial reference mismatch: {sr.factoryCode} != {expected_sr_wkid}"

    if expected_fields is not None:
        field_names = [f.name for f in arcpy.ListFields(str(fc_path))]
        for field in expected_fields:
            assert field in field_names, f"Expected field not found: {field}"


# ========================================================================================
# GeoParquet Format Tests
# ========================================================================================


def test_geoparquet_point(tmp_gdb, tmp_pqt):
    """Test converting GeoParquet with Point geometries."""
    # create test data
    pqt_path = create_test_geoparquet(
        tmp_pqt, geometry_type="Point", num_rows=50, spatial_reference=4326
    )

    # convert to feature class
    out_fc = tmp_gdb / "test_geoparquet_point"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    # validate
    validate_feature_class(
        result,
        expected_shape_type="Point",
        expected_count=50,
        expected_sr_wkid=4326,
        expected_fields=["id", "name", "value"],
    )


def test_geoparquet_polyline(tmp_gdb, tmp_pqt):
    """Test converting GeoParquet with LineString geometries."""
    # create test data
    pqt_path = create_test_geoparquet(
        tmp_pqt, geometry_type="LineString", num_rows=30, spatial_reference=4326
    )

    # convert to feature class
    out_fc = tmp_gdb / "test_geoparquet_polyline"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    # validate
    validate_feature_class(
        result,
        expected_shape_type="Polyline",
        expected_count=30,
        expected_sr_wkid=4326,
        expected_fields=["id", "name", "value"],
    )


def test_geoparquet_polygon(tmp_gdb, tmp_pqt):
    """Test converting GeoParquet with Polygon geometries."""
    # create test data
    pqt_path = create_test_geoparquet(
        tmp_pqt, geometry_type="Polygon", num_rows=40, spatial_reference=4326
    )

    # convert to feature class
    out_fc = tmp_gdb / "test_geoparquet_polygon"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    # validate
    validate_feature_class(
        result,
        expected_shape_type="Polygon",
        expected_count=40,
        expected_sr_wkid=4326,
        expected_fields=["id", "name", "value"],
    )


def test_geoparquet_multiple_geometries(tmp_gdb, tmp_pqt):
    """Test converting GeoParquet with multiple geometry columns."""
    # create test data with multiple geometry columns
    pqt_path = create_test_geoparquet(
        tmp_pqt,
        geometry_type="Point",
        num_rows=50,
        spatial_reference=4326,
        include_multiple_geometries=True,
    )

    # convert to feature class
    out_fc = tmp_gdb / "test_geoparquet_multi_geom"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    # validate - should use primary geometry column only
    validate_feature_class(
        result,
        expected_shape_type="Point",
        expected_count=50,
        expected_sr_wkid=4326,
        expected_fields=["id", "name", "value"],
    )

    # verify geometry columns are not added as fields
    field_names = [f.name for f in arcpy.ListFields(str(result))]
    assert "geometry" not in field_names, "Primary geometry column should not be a field"
    assert (
        "geometry2" not in field_names
    ), "Secondary geometry column should not be a field"


@pytest.mark.parametrize("as_directory", [False, True])
def test_geoparquet_import_selects_declared_secondary_geometry(
    tmp_gdb, tmp_pqt, as_directory
):
    """Use a selected secondary geometry's declared shape type and CRS."""
    import json

    wgs84 = arcpy.SpatialReference(4326)
    web_mercator = arcpy.SpatialReference(3857)
    point = _point_wkb(-122.3, 47.6, wgs84)
    line = _polyline_wkb([(0, 0), (1000, 1000)], web_mercator)
    table = pa.table(
        {
            "id": [1],
            "geometry": [point],
            "geometry2": [line],
        }
    )
    metadata = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": {"id": {"authority": "EPSG", "code": 4326}},
            },
            "geometry2": {
                "encoding": "WKB",
                "geometry_types": ["LineString"],
                "crs": {"id": {"authority": "EPSG", "code": 3857}},
            },
        },
    }
    table = table.replace_schema_metadata(
        {b"geo": json.dumps(metadata).encode("utf-8")}
    )

    if as_directory:
        input_path = tmp_pqt / "dataset"
        input_path.mkdir()
        part_path = input_path / "part-0.parquet"
    else:
        input_path = tmp_pqt / "secondary.parquet"
        part_path = input_path
    pq.write_table(table, part_path)

    output = tmp_gdb / "selected_secondary"
    result = arcpy_parquet.parquet_to_features(
        input_path,
        output,
        geometry_column="geometry2",
    )

    validate_feature_class(
        result,
        expected_shape_type="Polyline",
        expected_count=1,
        expected_sr_wkid=3857,
        expected_fields=["id"],
    )


def test_geoparquet_output_spatial_reference_projects_coordinates(
    tmp_gdb, tmp_pqt
):
    """Transform GeoParquet coordinates only when an output CRS is supplied."""
    import json

    source_reference = arcpy.SpatialReference(4326)
    point = _point_wkb(-122.3, 47.6, source_reference)
    table = pa.table({"geometry": [point]})
    metadata = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": {"id": {"authority": "EPSG", "code": 4326}},
            }
        },
    }
    table = table.replace_schema_metadata(
        {b"geo": json.dumps(metadata).encode("utf-8")}
    )
    input_path = tmp_pqt / "projected.parquet"
    pq.write_table(table, input_path)

    output = tmp_gdb / "projected"
    result = arcpy_parquet.parquet_to_features(
        input_path,
        output,
        output_spatial_reference=3857,
    )

    expected = arcpy.PointGeometry(
        arcpy.Point(-122.3, 47.6), source_reference
    ).projectAs(arcpy.SpatialReference(3857))
    with arcpy.da.SearchCursor(str(result), ["SHAPE@XY"]) as cursor:
        actual_x, actual_y = next(cursor)[0]
    assert actual_x == pytest.approx(expected.firstPoint.X, rel=1e-8)
    assert actual_y == pytest.approx(expected.firstPoint.Y, rel=1e-8)
    assert arcpy.Describe(str(result)).spatialReference.factoryCode == 3857


def test_null_geoparquet_crs_warns_and_logs_wgs84_assumption(
    tmp_gdb, tmp_pqt, caplog
):
    """Assume WGS 84 for null metadata with a warning and log record."""
    import json

    from arcpy_parquet import CrsAssumptionWarning

    table = pa.table({"geometry": [_point_wkb(10, 20, arcpy.SpatialReference(4326))]})
    metadata = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": None,
            }
        },
    }
    table = table.replace_schema_metadata(
        {b"geo": json.dumps(metadata).encode("utf-8")}
    )
    input_path = tmp_pqt / "null-crs.parquet"
    pq.write_table(table, input_path)
    caplog.set_level(logging.WARNING, logger="arcpy_parquet")

    with pytest.warns(CrsAssumptionWarning, match="geometry column 'geometry'"):
        result = arcpy_parquet.parquet_to_features(
            input_path, tmp_gdb / "null_crs"
        )

    assert arcpy.Describe(str(result)).spatialReference.factoryCode == 4326
    assert any(
        "geometry column 'geometry'" in record.message
        and "is null" in record.message
        for record in caplog.records
    )


def test_coordinate_import_assumes_wgs84_with_warning(tmp_gdb, tmp_pqt):
    """Assume and report WGS 84 for coordinates lacking an explicit source CRS."""
    from arcpy_parquet import CrsAssumptionWarning

    input_path, coordinate_columns = create_test_coordinates_parquet(
        tmp_pqt, num_rows=1
    )
    with pytest.warns(CrsAssumptionWarning, match="x/y coordinates"):
        result = arcpy_parquet.parquet_to_features(
            input_path,
            tmp_gdb / "coordinates_assumed",
            geometry_format="COORDINATES",
            coordinate_columns=tuple(coordinate_columns),
        )
    assert arcpy.Describe(str(result)).spatialReference.factoryCode == 4326


def test_source_spatial_reference_assigns_without_transforming_coordinates(
    tmp_gdb, tmp_pqt
):
    """An explicit source CRS overrides metadata without changing WKB values."""
    import json

    from arcpy_parquet import CrsAssumptionWarning

    point = _point_wkb(1000, 2000, arcpy.SpatialReference(4326))
    table = pa.table({"geometry": [point]})
    metadata = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": {"id": {"authority": "EPSG", "code": 4326}},
            }
        },
    }
    table = table.replace_schema_metadata(
        {b"geo": json.dumps(metadata).encode("utf-8")}
    )
    input_path = tmp_pqt / "source-override.parquet"
    pq.write_table(table, input_path)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", CrsAssumptionWarning)
        result = arcpy_parquet.parquet_to_features(
            input_path,
            tmp_gdb / "source_override",
            source_spatial_reference=3857,
        )

    with arcpy.da.SearchCursor(str(result), ["SHAPE@XY"]) as cursor:
        x_value, y_value = next(cursor)[0]
    assert x_value == pytest.approx(1000)
    assert y_value == pytest.approx(2000)
    assert arcpy.Describe(str(result)).spatialReference.factoryCode == 3857
    assert not caught


def test_geoparquet_different_spatial_reference(tmp_gdb, tmp_pqt):
    """Test converting GeoParquet with different spatial references."""
    # create test data with Web Mercator
    pqt_path = create_test_geoparquet(
        tmp_pqt, geometry_type="Point", num_rows=25, spatial_reference=3857
    )

    # convert to feature class
    out_fc = tmp_gdb / "test_geoparquet_3857"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    # validate spatial reference
    validate_feature_class(
        result,
        expected_shape_type="Point",
        expected_count=25,
        expected_sr_wkid=3857,
    )


def test_geoparquet_sample_count(tmp_gdb, tmp_pqt):
    """Test importing only a sample of records."""
    # create test data
    pqt_path = create_test_geoparquet(
        tmp_pqt, geometry_type="Point", num_rows=100, spatial_reference=4326
    )

    # convert to feature class with sample count
    out_fc = tmp_gdb / "test_geoparquet_sample"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
        sample_count=25,
    )

    # validate - should have only 25 features
    validate_feature_class(
        result, expected_shape_type="Point", expected_count=25, expected_sr_wkid=4326
    )


def test_streaming_batches_preserve_rows_without_dataset_read(
    tmp_gdb, tmp_pqt, monkeypatch
):
    """Import identical rows across batch sizes without reading the full dataset."""
    parquet_path = create_test_geoparquet(
        tmp_pqt, geometry_type="Point", num_rows=7, spatial_reference=4326
    )

    def reject_full_read(*args, **kwargs):
        raise AssertionError("The complete Parquet dataset must not be read at once.")

    monkeypatch.setattr(pq.ParquetDataset, "read", reject_full_read)
    imported_rows = []
    for batch_size in (1, 3, 20):
        result = arcpy_parquet.parquet_to_features(
            parquet_path,
            tmp_gdb / f"batch_{batch_size}",
            batch_size=batch_size,
            build_spatial_index=False,
            compact=False,
        )
        with arcpy.da.SearchCursor(
            str(result), ["id", "name", "value", "SHAPE@XY"]
        ) as cursor:
            imported_rows.append(sorted(cursor))

    expected_rows = [
        (index, f"Feature_{index}", index * 10.5, (index * 0.1, index * 0.1))
        for index in range(7)
    ]
    for rows in imported_rows:
        assert len(rows) == len(expected_rows)
        for actual, expected in zip(rows, expected_rows):
            assert actual[:3] == expected[:3]
            assert actual[3][0] == pytest.approx(expected[3][0])
            assert actual[3][1] == pytest.approx(expected[3][1])


def test_import_preserves_nullable_attributes_and_geometry(tmp_gdb, tmp_pqt):
    """Keep supported attribute nulls and null WKB geometry values."""
    import json

    input_path = tmp_pqt / "nullable.parquet"
    table = pa.table(
        {
            "id": [1, 2, 3],
            "label": ["present", None, "also present"],
            "amount": [10, None, 30],
            "geometry": [
                _point_wkb(1, 2, arcpy.SpatialReference(4326)),
                None,
                _point_wkb(3, 4, arcpy.SpatialReference(4326)),
            ],
        }
    )
    metadata = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": {"id": {"authority": "EPSG", "code": 4326}},
            }
        },
    }
    table = table.replace_schema_metadata(
        {b"geo": json.dumps(metadata).encode("utf-8")}
    )
    pq.write_table(table, input_path)

    result = arcpy_parquet.parquet_to_features(
        input_path,
        tmp_gdb / "nullable_import",
        batch_size=1,
        build_spatial_index=False,
        compact=False,
    )
    with arcpy.da.SearchCursor(
        str(result), ["id", "label", "amount", "SHAPE@XY"]
    ) as cursor:
        rows = list(cursor)

    assert rows[0][:3] == (1, "present", 10)
    assert rows[0][3] == pytest.approx((1, 2))
    assert rows[1] == (2, None, None, (None, None))
    assert rows[2][:3] == (3, "also present", 30)
    assert rows[2][3] == pytest.approx((3, 4))


def test_existing_target_requires_explicit_overwrite(
    tmp_gdb, tmp_pqt
):
    """Preserve existing data regardless of ArcPy's global overwrite setting."""
    from arcpy_parquet import GeometryColumnError, OutputExistsError

    input_path = create_test_geoparquet(
        tmp_pqt, geometry_type="Point", num_rows=2, spatial_reference=4326
    )
    target = tmp_gdb / "protected_output"
    result = arcpy_parquet.parquet_to_features(
        input_path,
        target,
        build_spatial_index=False,
        compact=False,
    )
    with arcpy.da.SearchCursor(str(result), ["id", "SHAPE@XY"]) as cursor:
        original_rows = list(cursor)

    original_overwrite_setting = arcpy.env.overwriteOutput
    try:
        arcpy.env.overwriteOutput = True
        with pytest.raises(OutputExistsError, match="already exists"):
            arcpy_parquet.parquet_to_features(input_path, target)
        with pytest.raises(GeometryColumnError):
            arcpy_parquet.parquet_to_features(
                input_path,
                target,
                geometry_column="not_declared",
                overwrite=True,
            )
    finally:
        arcpy.env.overwriteOutput = original_overwrite_setting

    with arcpy.da.SearchCursor(str(target), ["id", "SHAPE@XY"]) as cursor:
        assert list(cursor) == original_rows


def test_overwrite_staging_preserves_target_after_insert_failure(
    tmp_gdb, tmp_pqt
):
    """Keep the original target after a failed insert and replace on success."""
    import json

    existing_input = create_test_geoparquet(
        tmp_pqt / "existing", geometry_type="Point", num_rows=3
    )
    target = tmp_gdb / "staged_overwrite"
    original = arcpy_parquet.parquet_to_features(
        existing_input,
        target,
        build_spatial_index=False,
        compact=False,
    )
    with arcpy.da.SearchCursor(str(original), ["id", "SHAPE@XY"]) as cursor:
        original_rows = list(cursor)

    invalid_input = tmp_pqt / "invalid_geometry.parquet"
    invalid_table = pa.table({"id": [99], "geometry": [b"invalid wkb"]})
    metadata = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": {"id": {"authority": "EPSG", "code": 4326}},
            }
        },
    }
    invalid_table = invalid_table.replace_schema_metadata(
        {b"geo": json.dumps(metadata).encode("utf-8")}
    )
    pq.write_table(invalid_table, invalid_input)

    with pytest.raises(RuntimeError, match="Parquet row 0"):
        arcpy_parquet.parquet_to_features(
            invalid_input,
            target,
            overwrite=True,
            build_spatial_index=False,
            compact=False,
        )

    with arcpy.da.SearchCursor(str(target), ["id", "SHAPE@XY"]) as cursor:
        assert list(cursor) == original_rows
    for workspace, _, feature_classes in arcpy.da.Walk(
        str(tmp_gdb), datatype="FeatureClass"
    ):
        assert not any(
            name.startswith("arcpy_parquet_stage_") for name in feature_classes
        )

    replacement_input = create_test_geoparquet(
        tmp_pqt / "replacement", geometry_type="Point", num_rows=1
    )
    replaced = arcpy_parquet.parquet_to_features(
        replacement_input,
        target,
        overwrite=True,
        build_spatial_index=False,
        compact=False,
    )
    validate_feature_class(
        replaced,
        expected_shape_type="Point",
        expected_count=1,
        expected_sr_wkid=4326,
    )


def test_geoparquet_no_spatial_index(tmp_gdb, tmp_pqt):
    """Test converting GeoParquet without building spatial index."""
    # create test data
    pqt_path = create_test_geoparquet(
        tmp_pqt, geometry_type="Point", num_rows=20, spatial_reference=4326
    )

    # convert to feature class without spatial index
    out_fc = tmp_gdb / "test_geoparquet_no_index"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
        build_spatial_index=False,
    )

    # validate
    validate_feature_class(
        result, expected_shape_type="Point", expected_count=20, expected_sr_wkid=4326
    )


def test_geoparquet_no_compact(tmp_gdb, tmp_pqt):
    """Test converting GeoParquet without compacting."""
    # create test data
    pqt_path = create_test_geoparquet(
        tmp_pqt, geometry_type="Point", num_rows=20, spatial_reference=4326
    )

    # convert to feature class without compacting
    out_fc = tmp_gdb / "test_geoparquet_no_compact"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
        compact=False,
    )

    # validate
    validate_feature_class(
        result, expected_shape_type="Point", expected_count=20, expected_sr_wkid=4326
    )


# ========================================================================================
# COORDINATES Format Tests
# ========================================================================================


def test_coordinates_basic(tmp_gdb, tmp_pqt):
    """Test converting Parquet with coordinate columns."""
    # create test data
    pqt_path, coord_cols = create_test_coordinates_parquet(tmp_pqt, num_rows=50)

    # convert to feature class
    out_fc = tmp_gdb / "test_coordinates_basic"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="COORDINATES",
        coordinate_columns=tuple(coord_cols),
        source_spatial_reference=4326,
    )

    # validate
    validate_feature_class(
        result,
        expected_shape_type="Point",
        expected_count=50,
        expected_sr_wkid=4326,
        expected_fields=["id", "name", "value"],
    )


def test_coordinates_custom_columns(tmp_gdb, tmp_pqt):
    """Test converting Parquet with custom coordinate column names."""
    # create test data with custom column names
    pqt_path, coord_cols = create_test_coordinates_parquet(
        tmp_pqt, num_rows=30, x_col="x_coord", y_col="y_coord"
    )

    # convert to feature class
    out_fc = tmp_gdb / "test_coordinates_custom"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="COORDINATES",
        coordinate_columns=tuple(coord_cols),
        source_spatial_reference=4326,
    )

    # validate
    validate_feature_class(
        result, expected_shape_type="Point", expected_count=30, expected_sr_wkid=4326
    )


def test_coordinates_sample_count(tmp_gdb, tmp_pqt):
    """Test importing coordinates with sample count."""
    # create test data
    pqt_path, coord_cols = create_test_coordinates_parquet(tmp_pqt, num_rows=100)

    # convert to feature class with sample count
    out_fc = tmp_gdb / "test_coordinates_sample"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="COORDINATES",
        coordinate_columns=tuple(coord_cols),
        source_spatial_reference=4326,
        sample_count=40,
    )

    # validate - should have only 40 features
    validate_feature_class(
        result, expected_shape_type="Point", expected_count=40, expected_sr_wkid=4326
    )


# ========================================================================================
# H3 Format Tests
# ========================================================================================


@pytest.mark.skipif(not HAS_H3, reason="h3 package not installed")
def test_h3_basic(tmp_gdb, tmp_pqt):
    """Test converting Parquet with H3 index column."""

    # create test data
    pqt_path, h3_col = create_test_h3_parquet(tmp_pqt, num_rows=50)

    # convert to feature class
    out_fc = tmp_gdb / "test_h3_basic"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="H3",
        h3_column=h3_col,
    )

    # validate
    validate_feature_class(
        result,
        expected_shape_type="Polygon",
        expected_count=50,
        expected_sr_wkid=4326,
        expected_fields=["id", "name", "value"],
    )


@pytest.mark.skipif(not HAS_H3, reason="h3 package not installed")
def test_h3_custom_column(tmp_gdb, tmp_pqt):
    """Test converting Parquet with custom H3 column name."""

    # create test data with custom column name
    pqt_path, h3_col = create_test_h3_parquet(tmp_pqt, num_rows=30, h3_col="h3_cell")

    # convert to feature class
    out_fc = tmp_gdb / "test_h3_custom"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=pqt_path,
        output_feature_class=out_fc,
        geometry_format="H3",
        h3_column=h3_col,
    )

    # validate
    validate_feature_class(
        result, expected_shape_type="Polygon", expected_count=30, expected_sr_wkid=4326
    )


# ========================================================================================
# Error Handling Tests
# ========================================================================================


def test_geoparquet_missing_metadata(tmp_gdb, tmp_pqt):
    """Test error when GeoParquet metadata is missing."""
    # create regular parquet without geo metadata
    pqt_path, coord_cols = create_test_coordinates_parquet(tmp_pqt, num_rows=10)

    # should raise error when trying to use GEOPARQUET format
    out_fc = tmp_gdb / "test_geoparquet_missing"
    with pytest.raises(ValueError, match="metadata key 'geo' is missing"):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=out_fc,
            geometry_format="GEOPARQUET",
        )


def test_geoparquet_invalid_geometry_column(tmp_gdb, tmp_pqt):
    """Test error when geometry column doesn't exist in schema."""
    import json

    # create parquet with invalid geometry column reference
    data = {
        "id": [1, 2, 3],
        "name": ["A", "B", "C"],
    }
    table = pa.Table.from_pydict(data)

    # add geo metadata referencing non-existent column
    geo_metadata = {
        "version": "1.0.0",
        "primary_column": "nonexistent_geom",
        "columns": {
            "nonexistent_geom": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": {"id": {"authority": "EPSG", "code": 4326}},
            }
        },
    }

    schema = table.schema.with_metadata(
        {b"geo": json.dumps(geo_metadata).encode("utf-8")}
    )
    table = table.cast(schema)

    tmp_pqt.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, tmp_pqt / "part-0.parquet")

    # should raise error about missing column
    out_fc = tmp_gdb / "test_invalid_geom_col"
    with pytest.raises(ValueError, match="missing from the Parquet schema"):
        arcpy_parquet.parquet_to_features(
            parquet_path=tmp_pqt,
            output_feature_class=out_fc,
            geometry_format="GEOPARQUET",
        )


def test_coordinates_missing_column(tmp_gdb, tmp_pqt):
    """Test error when coordinate column doesn't exist."""
    # create test data
    pqt_path, coord_cols = create_test_coordinates_parquet(tmp_pqt, num_rows=10)

    # try with non-existent column
    out_fc = tmp_gdb / "test_coords_missing"
    with pytest.raises(ValueError, match="Coordinate columns are missing from the input"):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=out_fc,
            geometry_format="COORDINATES",
            coordinate_columns=("nonexistent_x", "nonexistent_y"),
            source_spatial_reference=4326,
        )


def test_coordinates_invalid_type(tmp_gdb, tmp_pqt):
    """Test error when coordinate column is not numeric."""
    # create parquet with non-numeric column
    data = {
        "id": [1, 2, 3],
        "x_coord": ["not", "a", "number"],
        "y_coord": [47.0, 47.1, 47.2],
    }
    table = pa.Table.from_pydict(data)

    tmp_pqt.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, tmp_pqt / "part-0.parquet")

    # should raise error about non-numeric type
    out_fc = tmp_gdb / "test_coords_invalid_type"
    with pytest.raises(ValueError, match="must be numeric, not string"):
        arcpy_parquet.parquet_to_features(
            parquet_path=tmp_pqt,
            output_feature_class=out_fc,
            geometry_format="COORDINATES",
            coordinate_columns=("x_coord", "y_coord"),
            source_spatial_reference=4326,
        )


def test_coordinates_wrong_format(tmp_gdb, tmp_pqt):
    """Test error when coordinate_columns is not a two-item tuple."""
    # create test data
    pqt_path, coord_cols = create_test_coordinates_parquet(tmp_pqt, num_rows=10)

    # try with single string instead of list
    out_fc = tmp_gdb / "test_coords_wrong_format"
    with pytest.raises(ValueError, match="two-item"):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=out_fc,
            geometry_format="COORDINATES",
            coordinate_columns="longitude",
            source_spatial_reference=4326,
        )


def test_h3_missing_column(tmp_gdb, tmp_pqt):
    """Test error when H3 column doesn't exist."""
    # create test data
    pqt_path, h3_col = create_test_h3_parquet(tmp_pqt, num_rows=10)

    # try with non-existent column
    out_fc = tmp_gdb / "test_h3_missing"
    with pytest.raises(ValueError, match="H3 column 'nonexistent_h3' is missing"):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=out_fc,
            geometry_format="H3",
            h3_column="nonexistent_h3",
        )


def test_h3_no_column_provided(tmp_gdb, tmp_pqt):
    """Test error when H3 column is not provided."""
    # create test data
    pqt_path, h3_col = create_test_h3_parquet(tmp_pqt, num_rows=10)

    # try without providing column name
    out_fc = tmp_gdb / "test_h3_no_column"
    with pytest.raises(ValueError, match="h3_column is required"):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=out_fc,
            geometry_format="H3",
            h3_column=None,
        )


def test_invalid_geometry_format(tmp_gdb, tmp_pqt):
    """Test error when invalid geometry format is provided."""
    # create test data
    pqt_path = create_test_geoparquet(tmp_pqt, geometry_type="Point", num_rows=10)

    # try with invalid format
    out_fc = tmp_gdb / "test_invalid_format"
    with pytest.raises(ValueError, match='geometry_format must be one of'):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=out_fc,
            geometry_format="INVALID_FORMAT",
        )


def test_import_signature_and_invalid_options_preserve_target(tmp_gdb, tmp_pqt):
    """Reject the removed signature and invalid CRS/mode options before writes."""
    pqt_path, coordinate_columns = create_test_coordinates_parquet(
        tmp_pqt, num_rows=2
    )
    target = tmp_gdb / "must_not_be_created"

    with pytest.raises(TypeError):
        arcpy_parquet.parquet_to_features(pqt_path, target, None)
    with pytest.raises(TypeError):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=target,
            spatial_reference=4326,
        )
    with pytest.raises(ValueError, match="geometry_column and h3_column"):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=target,
            geometry_format="COORDINATES",
            geometry_column="longitude",
            coordinate_columns=tuple(coordinate_columns),
        )
    with pytest.raises(ValueError, match="source_spatial_reference"):
        arcpy_parquet.parquet_to_features(
            parquet_path=pqt_path,
            output_feature_class=target,
            geometry_format="COORDINATES",
            coordinate_columns=tuple(coordinate_columns),
            source_spatial_reference="not a CRS",
        )

    assert not arcpy.Exists(str(target))


# ========================================================================================
# Real Data Tests (using sample data from project)
# ========================================================================================


def test_example_geoparquet_dataset(tmp_gdb, tmp_pqt):
    """Import a generated GeoParquet dataset without external sample data."""
    in_pqt = create_test_geoparquet(
        tmp_pqt / "geoparquet_example",
        geometry_type="Polygon",
        num_rows=3,
    )

    out_fc = tmp_gdb / "example_geoparquet"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=in_pqt,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    validate_feature_class(
        result, expected_shape_type="Polygon", expected_count=3
    )


def test_coordinates_with_schema(tmp_gdb, tmp_pqt):
    """Apply schema aliases and text lengths while importing small data."""
    coord_pqt, coordinate_columns = create_test_coordinates_parquet(
        tmp_pqt / "coordinate_input",
        num_rows=5,
    )
    schema_path = tmp_pqt / "schema.csv"
    pd.DataFrame(
        [
            {
                "field_name": "name",
                "field_alias": "Feature label",
                "field_length": 64,
                "field_type": "TEXT",
            }
        ]
    ).to_csv(schema_path, index=False)

    result = arcpy_parquet.parquet_to_features(
        parquet_path=coord_pqt,
        output_feature_class=tmp_gdb / "coords_with_schema",
        schema_file=schema_path,
        geometry_format="COORDINATES",
        coordinate_columns=tuple(coordinate_columns),
        source_spatial_reference=4326,
        build_spatial_index=False,
        compact=False,
    )

    validate_feature_class(result, expected_shape_type="Point", expected_count=5)
    name_field = next(
        field for field in arcpy.ListFields(str(result)) if field.name == "name"
    )
    assert name_field.aliasName == "Feature label"
    assert name_field.length == 64


# ========================================================================================
# Schema and Complex Type Tests
# ========================================================================================


def test_complex_data_types(tmp_gdb, tmp_pqt):
    """Test handling of complex data types (arrays, structs)."""
    # create parquet with complex types
    data = {
        "id": [1, 2, 3],
        "name": ["A", "B", "C"],
        "tags": [["tag1", "tag2"], ["tag3"], ["tag4", "tag5", "tag6"]],
        "metadata": [
            {"key": "value1"},
            {"key": "value2"},
            {"key": "value3"},
        ],
    }

    # create GeoParquet with complex types
    sr = arcpy.SpatialReference(4326)
    data["geometry"] = [_point_wkb(i, i, sr) for i in range(3)]

    table = pa.Table.from_pydict(data)

    # add geo metadata
    import json

    geo_metadata = pyarrow_helpers.get_geoparquet_header(
        geometry_type="Point", encoding="WKB", spatial_reference=4326
    )
    schema = table.schema.with_metadata(
        {b"geo": json.dumps(geo_metadata).encode("utf-8")}
    )
    table = table.cast(schema)

    tmp_pqt.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, tmp_pqt / "part-0.parquet")

    # convert to feature class
    out_fc = tmp_gdb / "test_complex_types"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=tmp_pqt,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    # validate - complex types should be converted to strings
    validate_feature_class(
        result,
        expected_shape_type="Point",
        expected_count=3,
        expected_fields=["id", "name", "tags", "metadata"],
    )

    # verify complex fields are text type
    field_dict = {f.name: f.type for f in arcpy.ListFields(str(result))}
    assert field_dict["tags"] == "String", "tags field should be String type"
    assert field_dict["metadata"] == "String", "metadata field should be String type"


def test_long_string_fields(tmp_gdb, tmp_pqt):
    """Test handling of long string fields."""
    # create parquet with long strings
    long_string = "X" * 1000
    data = {
        "id": [1, 2, 3],
        "short_text": ["A", "B", "C"],
        "long_text": [long_string, long_string[:500], long_string[:750]],
    }

    # create GeoParquet
    sr = arcpy.SpatialReference(4326)
    data["geometry"] = [_point_wkb(i, i, sr) for i in range(3)]

    table = pa.Table.from_pydict(data)

    # add geo metadata
    import json

    geo_metadata = pyarrow_helpers.get_geoparquet_header(
        geometry_type="Point", encoding="WKB", spatial_reference=4326
    )
    schema = table.schema.with_metadata(
        {b"geo": json.dumps(geo_metadata).encode("utf-8")}
    )
    table = table.cast(schema)

    tmp_pqt.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, tmp_pqt / "part-0.parquet")

    # convert to feature class
    out_fc = tmp_gdb / "test_long_strings"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=tmp_pqt,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    # validate
    validate_feature_class(
        result,
        expected_shape_type="Point",
        expected_count=3,
        expected_fields=["id", "short_text", "long_text"],
    )

    # verify long_text field has sufficient length
    field_dict = {f.name: (f.type, f.length) for f in arcpy.ListFields(str(result))}
    assert field_dict["long_text"][0] == "String"
    assert (
        field_dict["long_text"][1] >= 1000
    ), "long_text field should have length >= 1000"


# ========================================================================================
# Integration Tests
# ========================================================================================


def test_partitioned_dataset(tmp_gdb, tmp_pqt):
    """Test converting a partitioned Parquet dataset."""
    # create partitioned dataset
    import json

    sr = arcpy.SpatialReference(4326)

    # create data for multiple partitions
    for year in [2023, 2024]:
        for month in [1, 2]:
            data = {
                "id": list(range(10)),
                "value": [i * 10.5 for i in range(10)],
                "geometry": [_point_wkb(i, i, sr) for i in range(10)],
            }

            table = pa.Table.from_pydict(data)

            # add geo metadata
            geo_metadata = pyarrow_helpers.get_geoparquet_header(
                geometry_type="Point", encoding="WKB", spatial_reference=4326
            )
            schema = table.schema.with_metadata(
                {b"geo": json.dumps(geo_metadata).encode("utf-8")}
            )
            table = table.cast(schema)

            # write to partitioned location
            partition_dir = tmp_pqt / f"year={year}" / f"month={month}"
            partition_dir.mkdir(parents=True, exist_ok=True)
            pq.write_table(table, partition_dir / "part-0.parquet")

    # convert entire dataset
    out_fc = tmp_gdb / "test_partitioned"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=tmp_pqt,
        output_feature_class=out_fc,
        geometry_format="GEOPARQUET",
    )

    # validate - should have all records from all partitions
    validate_feature_class(
        result,
        expected_shape_type="Point",
        expected_count=40,  # 10 records * 2 years * 2 months
    )
    with arcpy.da.SearchCursor(str(result), ["year", "month"]) as cursor:
        partition_values = set(cursor)
    assert partition_values == {
        (2023, 1),
        (2023, 2),
        (2024, 1),
        (2024, 2),
    }


def test_specific_partition(tmp_gdb, tmp_pqt):
    """Test converting a specific partition from a Parquet dataset."""
    # create partitioned dataset
    import json

    sr = arcpy.SpatialReference(4326)

    for year in [2023, 2024]:
        data = {
            "id": list(range(10)),
            "value": [i * 10.5 for i in range(10)],
            "geometry": [_point_wkb(i, i, sr) for i in range(10)],
        }

        table = pa.Table.from_pydict(data)

        # add geo metadata
        geo_metadata = pyarrow_helpers.get_geoparquet_header(
            geometry_type="Point", encoding="WKB", spatial_reference=4326
        )
        schema = table.schema.with_metadata(
            {b"geo": json.dumps(geo_metadata).encode("utf-8")}
        )
        table = table.cast(schema)

        partition_dir = tmp_pqt / f"year={year}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, partition_dir / "part-0.parquet")

    # convert only 2024 partition
    out_fc = tmp_gdb / "test_partition_2024"
    result = arcpy_parquet.parquet_to_features(
        parquet_path=tmp_pqt,
        output_feature_class=out_fc,
        parquet_partitions="year=2024",
        geometry_format="GEOPARQUET",
    )

    # validate - should have only 2024 records
    validate_feature_class(result, expected_shape_type="Point", expected_count=10)
    with arcpy.da.SearchCursor(str(result), ["year"]) as cursor:
        assert {row[0] for row in cursor} == {2024}

