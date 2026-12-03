"""ArcPy-free GeoParquet metadata validation and geometry-column inspection."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from ._errors import GeoParquetMetadataError, GeometryColumnError


def list_parquet_parts(parquet_path: str | Path) -> list[Path]:
    """Return all Parquet parts for a file or dataset directory.

    Args:
        parquet_path: A Parquet file or a directory containing dataset parts.

    Returns:
        Parquet files in deterministic, lexicographic path order.

    Raises:
        FileNotFoundError: If the input is missing or a directory has no parts.
        NotADirectoryError: If the input is neither a file nor a directory.
    """
    path = Path(parquet_path)
    if not path.exists():
        raise FileNotFoundError(f"GeoParquet input does not exist: {path}")
    if path.is_file():
        return [path]
    if not path.is_dir():
        raise NotADirectoryError(
            f"GeoParquet input is not a file or directory: {path}"
        )

    parts = sorted(part for part in path.rglob("*.parquet") if part.is_file())
    if not parts:
        raise FileNotFoundError(
            f"No Parquet parts were found in dataset: {path}"
        )
    return parts


def _validate_metadata_structure(
    metadata: Any, schema_names: Sequence[str], part_path: Path
) -> dict[str, Any]:
    """Validate core GeoParquet metadata and declared geometry columns.

    Args:
        metadata: Parsed ``geo`` key-value metadata.
        schema_names: Physical fields declared in the Parquet schema.
        part_path: Source part, used to identify malformed declarations.

    Returns:
        Validated GeoParquet metadata mapping.

    Raises:
        GeoParquetMetadataError: If metadata or a declared geometry column is
            malformed.
    """
    if not isinstance(metadata, dict):
        raise GeoParquetMetadataError(
            f"GeoParquet metadata in {part_path} must be a JSON object."
        )

    primary = metadata.get("primary_column")
    columns = metadata.get("columns")
    if not isinstance(primary, str) or not primary:
        raise GeoParquetMetadataError(
            f"GeoParquet metadata in {part_path} has no valid primary_column."
        )
    if not isinstance(columns, dict) or not columns:
        raise GeoParquetMetadataError(
            f"GeoParquet metadata in {part_path} has no valid columns object."
        )
    if primary not in columns:
        raise GeoParquetMetadataError(
            f"Primary geometry column {primary!r} is not declared in "
            f"{part_path}."
        )

    for column_name, column_metadata in columns.items():
        if not isinstance(column_name, str) or not column_name:
            raise GeoParquetMetadataError(
                f"GeoParquet metadata in {part_path} contains an invalid "
                "geometry column name."
            )
        if not isinstance(column_metadata, dict):
            raise GeoParquetMetadataError(
                f"Metadata for geometry column {column_name!r} in {part_path} "
                "must be a JSON object."
            )
        if column_name not in schema_names:
            raise GeoParquetMetadataError(
                f"Declared geometry column {column_name!r} is missing "
                "from the "
                f"Parquet schema in {part_path}."
            )

        encoding = column_metadata.get("encoding")
        if not isinstance(encoding, str) or not encoding:
            raise GeoParquetMetadataError(
                f"Geometry column {column_name!r} in {part_path} has no valid "
                "encoding."
            )
        geometry_types = column_metadata.get("geometry_types")
        if geometry_types is not None and (
            not isinstance(geometry_types, list)
            or any(not isinstance(value, str) for value in geometry_types)
        ):
            raise GeoParquetMetadataError(
                f"Geometry types for column {column_name!r} in {part_path} "
                "must be a list of strings."
            )

    return metadata


def read_file_geo_metadata(parquet_path: str | Path) -> dict[str, Any]:
    """Read and validate GeoParquet metadata from one Parquet file.

    Args:
        parquet_path: A single Parquet file.

    Returns:
        Validated metadata stored in the Parquet schema's ``geo`` key.

    Raises:
        GeoParquetMetadataError: If the file is not GeoParquet or its metadata
            is malformed.
        FileNotFoundError: If the file does not exist.
    """
    path = Path(parquet_path)
    if not path.is_file():
        raise FileNotFoundError(f"Parquet part does not exist: {path}")

    try:
        schema = pq.read_schema(path)
    except (pa.ArrowException, OSError) as error:
        raise GeoParquetMetadataError(
            f"Could not read Parquet schema from {path}: {error}"
        ) from error

    metadata_bytes = (schema.metadata or {}).get(b"geo")
    if metadata_bytes is None:
        raise GeoParquetMetadataError(
            f"GeoParquet metadata key 'geo' is missing from {path}."
        )

    try:
        parsed_metadata = json.loads(metadata_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise GeoParquetMetadataError(
            f"GeoParquet metadata in {path} is not valid UTF-8 JSON: {error}"
        ) from error

    return _validate_metadata_structure(parsed_metadata, schema.names, path)


def _declarations_without_bounds(metadata: Mapping[str, Any]) -> str:
    """Create a stable comparison key for declarations across parts.

    Per-part bounding boxes are expected to vary, so they are excluded while
    CRS, encoding, geometry types, and other column metadata remain compared.

    Args:
        metadata: Validated GeoParquet metadata mapping.

    Returns:
        A deterministic JSON representation excluding per-part bounds.
    """
    columns = {
        name: {key: value for key, value in column.items() if key != "bbox"}
        for name, column in metadata["columns"].items()
    }
    return json.dumps(
        {
            "primary_column": metadata["primary_column"],
            "columns": columns,
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def read_dataset_geo_metadata(parquet_path: str | Path) -> dict[str, Any]:
    """Read GeoParquet metadata and validate consistent declarations per part.

    Args:
        parquet_path: One Parquet file or a dataset directory.

    Returns:
        The validated metadata from the first part, with its per-part bounds.

    Raises:
        FileNotFoundError: If the input or dataset parts are missing.
        GeoParquetMetadataError: If any part has missing, invalid, or
            inconsistent metadata.
    """
    parts = list_parquet_parts(parquet_path)
    first_path = parts[0]
    first_metadata = read_file_geo_metadata(first_path)
    first_declarations = _declarations_without_bounds(first_metadata)

    for part in parts[1:]:
        metadata = read_file_geo_metadata(part)
        if _declarations_without_bounds(metadata) != first_declarations:
            raise GeoParquetMetadataError(
                "GeoParquet geometry declarations are inconsistent across "
                f"dataset parts; incompatible metadata found in {part}."
            )

    return first_metadata


def ordered_geometry_columns(metadata: Mapping[str, Any]) -> list[str]:
    """Return declared geometry columns with the primary column first.

    Args:
        metadata: Validated GeoParquet metadata.

    Returns:
        Primary column followed by remaining columns in metadata order.
    """
    primary = metadata["primary_column"]
    return [
        primary,
        *(name for name in metadata["columns"] if name != primary),
    ]


def get_geometry_columns(parquet_path: str | Path) -> list[str]:
    """Return GeoParquet geometry columns, with the primary column first.

    Args:
        parquet_path: A GeoParquet file or dataset directory.

    Returns:
        Primary geometry column followed by remaining declared columns in
        metadata order.

    Raises:
        FileNotFoundError: If the input or dataset parts are missing.
        GeoParquetMetadataError: If metadata is missing, invalid, or
            inconsistent.
    """
    metadata = read_dataset_geo_metadata(parquet_path)
    return ordered_geometry_columns(metadata)


def select_geometry_column(
    metadata: Mapping[str, Any],
    schema_names: Sequence[str],
    selected_column: str | None = None,
) -> str:
    """Choose a present, declared geometry column without fallback.

    Args:
        metadata: Validated GeoParquet metadata.
        schema_names: Physical columns in the input Parquet schema.
        selected_column: Explicit declared geometry column, or ``None`` for
            the metadata primary column.

    Returns:
        Selected geometry column name.

    Raises:
        GeometryColumnError: If the selection is invalid or absent.
    """
    if selected_column is not None and (
        not isinstance(selected_column, str) or not selected_column
    ):
        raise GeometryColumnError(
            "geometry_column must be one non-empty string."
        )

    column = selected_column or metadata["primary_column"]
    declared = metadata["columns"]
    if column not in declared:
        raise GeometryColumnError(
            f"Geometry column {column!r} is not declared. Declared columns: "
            f"{', '.join(ordered_geometry_columns(metadata))}."
        )
    if column not in schema_names:
        raise GeometryColumnError(
            f"Declared geometry column {column!r} is missing from the Parquet "
            f"schema. Available columns: {', '.join(schema_names)}."
        )
    return column


def get_geometry_column_metadata(
    metadata: Mapping[str, Any], column_name: str
) -> Mapping[str, Any]:
    """Return metadata for one declared geometry column.

    Args:
        metadata: Validated GeoParquet metadata.
        column_name: Name of a declared geometry column.

    Returns:
        Per-column geometry metadata.

    Raises:
        GeometryColumnError: If the column is not declared.
    """
    if not isinstance(column_name, str) or not column_name:
        raise GeometryColumnError(
            "geometry_column must be one non-empty string."
        )
    try:
        return metadata["columns"][column_name]
    except KeyError as error:
        raise GeometryColumnError(
            f"Geometry column {column_name!r} is not declared."
        ) from error
