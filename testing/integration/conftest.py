"""Licensed ArcPy fixtures for integration tests."""

from pathlib import Path
import tempfile
from typing import Iterator
from uuid import uuid4

import arcpy
import pytest


@pytest.fixture(scope="session")
def tmp_dir() -> Iterator[Path]:
    """Provide a session-scoped temporary directory.

    Yields:
        Path: Directory removed after the test session.
    """
    with tempfile.TemporaryDirectory() as temporary_directory:
        yield Path(temporary_directory)


@pytest.fixture
def tmp_pqt() -> Iterator[Path]:
    """Provide a temporary directory for Parquet inputs and outputs.

    Yields:
        Path: Temporary Parquet directory.
    """
    with tempfile.TemporaryDirectory(suffix=".parquet") as temporary_directory:
        yield Path(temporary_directory)


@pytest.fixture
def tmp_geoparquet_output(tmp_dir: Path) -> Path:
    """Create a clean GeoParquet output directory.

    Args:
        tmp_dir: Session-scoped temporary root.

    Returns:
        Path: Empty output directory.
    """
    output_path = tmp_dir / "geoparquet_output"
    output_path.mkdir(parents=True, exist_ok=True)
    return output_path


@pytest.fixture
def tmp_gdb(tmp_dir: Path) -> Iterator[Path]:
    """Create an isolated temporary file geodatabase per test.

    Args:
        tmp_dir: Session-scoped temporary root.

    Yields:
        Path: Temporary file geodatabase path.
    """
    name = f"temp_{uuid4().hex}.gdb"
    geodatabase = Path(arcpy.management.CreateFileGDB(str(tmp_dir), name)[0])
    yield geodatabase
    arcpy.management.Delete(str(geodatabase))


def _create_feature_class(
    geodatabase: Path,
    name: str,
    geometry_type: str,
    geometry: arcpy.Geometry,
) -> Path:
    """Create a temporary feature class with representative nullable fields.

    Args:
        geodatabase: Workspace in which the feature class is created.
        name: Feature class name.
        geometry_type: ArcPy geometry type.
        geometry: Geometry to insert.

    Returns:
        Path: Created feature class path.
    """
    feature_class = geodatabase / name
    spatial_reference = arcpy.SpatialReference(4326)
    arcpy.management.CreateFeatureclass(
        str(geodatabase),
        name,
        geometry_type,
        spatial_reference=spatial_reference,
    )
    arcpy.management.AddField(str(feature_class), "LABEL", "TEXT", field_length=32)
    arcpy.management.AddField(str(feature_class), "OPTIONAL", "LONG")
    with arcpy.da.InsertCursor(str(feature_class), ["LABEL", "OPTIONAL", "SHAPE@"]) as cursor:
        cursor.insertRow(["sample", None, geometry])
    return feature_class


@pytest.fixture
def point_feature_class(tmp_gdb: Path) -> Path:
    """Create a real temporary point feature class.

    Args:
        tmp_gdb: Temporary file geodatabase.

    Returns:
        Path: Point feature class containing one test record.
    """
    point = arcpy.PointGeometry(
        arcpy.Point(-122.3, 47.6), arcpy.SpatialReference(4326)
    )
    return _create_feature_class(tmp_gdb, "test_point", "POINT", point)


@pytest.fixture
def line_feature_class(tmp_gdb: Path) -> Path:
    """Create a real temporary polyline feature class.

    Args:
        tmp_gdb: Temporary file geodatabase.

    Returns:
        Path: Polyline feature class containing one test record.
    """
    spatial_reference = arcpy.SpatialReference(4326)
    line = arcpy.Polyline(
        arcpy.Array([arcpy.Point(-122.4, 47.5), arcpy.Point(-122.2, 47.7)]),
        spatial_reference,
    )
    return _create_feature_class(tmp_gdb, "test_line", "POLYLINE", line)


@pytest.fixture
def polygon_feature_class(tmp_gdb: Path) -> Path:
    """Create a real temporary polygon feature class.

    Args:
        tmp_gdb: Temporary file geodatabase.

    Returns:
        Path: Polygon feature class containing one test record.
    """
    spatial_reference = arcpy.SpatialReference(4326)
    ring = arcpy.Array(
        [
            arcpy.Point(-122.4, 47.5),
            arcpy.Point(-122.2, 47.5),
            arcpy.Point(-122.2, 47.7),
            arcpy.Point(-122.4, 47.7),
            arcpy.Point(-122.4, 47.5),
        ]
    )
    polygon = arcpy.Polygon(ring, spatial_reference)
    return _create_feature_class(tmp_gdb, "test_polygon", "POLYGON", polygon)
