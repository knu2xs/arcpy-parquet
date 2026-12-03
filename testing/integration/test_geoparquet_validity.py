"""Licensed integration checks for GeoParquet metadata validity."""

import json
from pathlib import Path

import pyarrow.parquet as pq

from arcpy_parquet import features_to_parquet, get_geometry_columns


def test_generated_dataset_has_valid_geometry_declaration(
    point_feature_class: Path, tmp_path: Path
) -> None:
    """Verify exported part schema and GeoParquet metadata agree."""
    output = tmp_path / "valid_geoparquet"
    features_to_parquet(point_feature_class, output, batch_size=1)

    part = next(output.glob("*.parquet"))
    schema = pq.read_schema(part)
    metadata = json.loads(schema.metadata[b"geo"])
    assert get_geometry_columns(output) == ["geometry"]
    assert "geometry" in schema.names
    assert metadata["primary_column"] == "geometry"
    assert "geometry" in metadata["columns"]
