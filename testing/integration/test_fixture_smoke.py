"""Smoke tests ensuring real ArcPy feature-class fixtures are usable."""

import arcpy
import pytest


@pytest.mark.parametrize(
    ("fixture_name", "shape_type"),
    [
        ("point_feature_class", "Point"),
        ("line_feature_class", "Polyline"),
        ("polygon_feature_class", "Polygon"),
    ],
)
def test_geometry_fixtures_create_real_feature_classes(
    request: pytest.FixtureRequest, fixture_name: str, shape_type: str
) -> None:
    """Verify each licensed fixture creates one real ArcGIS feature class.

    Args:
        request: Pytest fixture request used to resolve the named fixture.
        fixture_name: Name of the geometry fixture to check.
        shape_type: Expected ArcPy shape type.
    """
    feature_class = request.getfixturevalue(fixture_name)
    description = arcpy.da.Describe(str(feature_class))

    assert description["shapeType"] == shape_type
    assert arcpy.management.GetCount(str(feature_class))[0] == "1"
    with arcpy.da.SearchCursor(str(feature_class), ["LABEL", "OPTIONAL"]) as cursor:
        assert next(cursor) == ("sample", None)
