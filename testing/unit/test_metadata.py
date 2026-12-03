"""Offline tests for GeoParquet footer validation."""

import json
from pathlib import Path
import re
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arcpy_parquet._errors import GeoParquetMetadataError, GeometryColumnError
from arcpy_parquet._metadata import (
    get_geometry_columns,
    get_geometry_column_metadata,
    list_parquet_parts,
    read_dataset_geo_metadata,
    read_file_geo_metadata,
    select_geometry_column,
)


def _metadata(crs: Any = None, bbox: list[float] | None = None) -> dict[str, Any]:
    """Build minimal valid metadata for a binary geometry field.

    Args:
        crs: Value to write as the geometry CRS.
        bbox: Optional per-part bounding box.

    Returns:
        GeoParquet metadata mapping.
    """
    column: dict[str, Any] = {"encoding": "WKB", "geometry_types": ["Point"]}
    if crs is not Ellipsis:
        column["crs"] = crs
    if bbox is not None:
        column["bbox"] = bbox
    return {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": column},
    }


def _write_part(
    path: Path,
    metadata: dict[str, Any] | bytes | None,
) -> None:
    """Write a tiny Parquet part with optional raw GeoParquet metadata.

    Args:
        path: Destination Parquet file.
        metadata: Metadata mapping, malformed bytes, or ``None`` for no geo key.
    """
    schema_metadata = (
        {b"geo": metadata}
        if isinstance(metadata, bytes)
        else ({b"geo": json.dumps(metadata).encode()} if metadata is not None else None)
    )
    schema = pa.schema(
        [pa.field("geometry", pa.binary()), pa.field("value", pa.int32())],
        metadata=schema_metadata,
    )
    table = pa.Table.from_arrays(
        [pa.array([b"wkb"]), pa.array([1])],
        schema=schema,
    )
    pq.write_table(table, path)


def test_read_file_geo_metadata_and_part_listing(tmp_path: Path) -> None:
    """Read metadata from one part and discover nested dataset parts."""
    dataset = tmp_path / "dataset"
    first = dataset / "region=west" / "part-0.parquet"
    second = dataset / "region=east" / "part-1.parquet"
    first.parent.mkdir(parents=True)
    second.parent.mkdir(parents=True)
    _write_part(first, _metadata(bbox=[-1, -2, 1, 2]))
    _write_part(second, _metadata(bbox=[-3, -4, 3, 4]))

    assert read_file_geo_metadata(first)["primary_column"] == "geometry"
    assert list_parquet_parts(dataset) == sorted([first, second])
    assert read_dataset_geo_metadata(dataset)["primary_column"] == "geometry"


@pytest.mark.parametrize(
    ("metadata", "message"),
    [
        (None, "metadata key 'geo' is missing"),
        (b"{invalid-json", "not valid UTF-8 JSON"),
    ],
)
def test_file_metadata_errors_are_explicit(
    tmp_path: Path, metadata: dict[str, Any] | bytes | None, message: str
) -> None:
    """Report absent and malformed GeoParquet metadata clearly."""
    part = tmp_path / "part.parquet"
    _write_part(part, metadata)

    with pytest.raises(GeoParquetMetadataError, match=message):
        read_file_geo_metadata(part)


def test_missing_declared_geometry_field_is_rejected(tmp_path: Path) -> None:
    """Reject metadata that points to a field absent from the footer schema."""
    part = tmp_path / "part.parquet"
    malformed = {
        "primary_column": "missing",
        "columns": {"missing": {"encoding": "WKB"}},
    }
    _write_part(part, malformed)

    with pytest.raises(GeoParquetMetadataError, match="missing from the Parquet schema"):
        read_file_geo_metadata(part)


def test_dataset_inconsistent_crs_names_bad_part(tmp_path: Path) -> None:
    """Reject parts with different CRS declarations, naming the incompatible part."""
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    _write_part(
        dataset / "part-0.parquet",
        _metadata({"id": {"authority": "EPSG", "code": 4326}}),
    )
    bad_part = dataset / "part-1.parquet"
    _write_part(
        bad_part,
        _metadata({"id": {"authority": "EPSG", "code": 3857}}),
    )

    with pytest.raises(
        GeoParquetMetadataError,
        match=re.escape(str(bad_part)),
    ):
        read_dataset_geo_metadata(dataset)


def test_missing_path_and_empty_directory_are_rejected(tmp_path: Path) -> None:
    """Report missing data paths and empty dataset directories."""
    with pytest.raises(FileNotFoundError, match="does not exist"):
        list_parquet_parts(tmp_path / "missing")

    empty_dataset = tmp_path / "empty"
    empty_dataset.mkdir()
    with pytest.raises(FileNotFoundError, match="No Parquet parts"):
        list_parquet_parts(empty_dataset)


def test_geometry_columns_put_primary_first_in_file_and_dataset(
    tmp_path: Path,
) -> None:
    """Order the primary column first even if it follows a secondary column."""
    metadata = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "centroid": {"encoding": "WKB", "geometry_types": ["Point"]},
            "geometry": {"encoding": "WKB", "geometry_types": ["Polygon"]},
        },
    }
    part = tmp_path / "part.parquet"
    schema = pa.schema(
        [
            pa.field("centroid", pa.binary()),
            pa.field("geometry", pa.binary()),
        ],
        metadata={b"geo": json.dumps(metadata).encode()},
    )
    pq.write_table(
        pa.Table.from_arrays([pa.array([b"c"]), pa.array([b"g"])], schema=schema),
        part,
    )

    assert get_geometry_columns(part) == ["geometry", "centroid"]
    assert get_geometry_columns(tmp_path) == ["geometry", "centroid"]


def test_geometry_selection_uses_primary_or_requested_secondary() -> None:
    """Choose only declared geometry fields that exist in the file schema."""
    metadata = {
        "primary_column": "geometry",
        "columns": {
            "geometry": {"encoding": "WKB", "geometry_types": ["Polygon"]},
            "centroid": {"encoding": "WKB", "geometry_types": ["Point"]},
        },
    }
    schema_names = ["geometry", "centroid", "label"]

    assert select_geometry_column(metadata, schema_names) == "geometry"
    assert select_geometry_column(metadata, schema_names, "centroid") == "centroid"
    assert get_geometry_column_metadata(metadata, "centroid")["geometry_types"] == [
        "Point"
    ]


@pytest.mark.parametrize(
    ("selected", "schema_names", "message"),
    [
        ("label", ["geometry", "label"], "is not declared"),
        ("centroid", ["geometry", "label"], "missing from the Parquet schema"),
        ([], ["geometry"], "must be one non-empty string"),
        (12, ["geometry"], "must be one non-empty string"),
    ],
)
def test_geometry_selection_rejects_invalid_columns(
    selected: Any,
    schema_names: list[str],
    message: str,
) -> None:
    """Reject undeclared, physically missing, and malformed selections."""
    metadata = {
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB"}},
    }
    if selected == "centroid":
        metadata["columns"]["centroid"] = {"encoding": "WKB"}

    with pytest.raises(GeometryColumnError, match=message):
        select_geometry_column(metadata, schema_names, selected)

    if not isinstance(selected, str):
        with pytest.raises(GeometryColumnError, match="must be one non-empty string"):
            get_geometry_column_metadata(metadata, selected)
