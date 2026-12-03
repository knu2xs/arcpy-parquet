"""Option validation and streaming helpers for Parquet-to-ArcPy imports."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import time
from typing import Any, Callable, Iterator, Mapping, Sequence

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pandas as pd
from tqdm import tqdm

from ._crs import (
    CrsPlan,
    CrsResolution,
    plan_crs,
    resolve_source_crs,
    to_arcpy_spatial_reference,
    warn_assumed_wgs84,
)
from ._errors import GeoParquetMetadataError
from .utils import pyarrow_utils
from ._metadata import (
    get_geometry_column_metadata,
    list_parquet_parts,
    ordered_geometry_columns,
    select_geometry_column,
)


@dataclass(frozen=True)
class ImportValidation:
    """Normalized import options shared by the import orchestration helpers.

    Attributes:
        input_path: Existing Parquet file or dataset directory.
        output_path: Destination feature class path.
        geometry_format: Normalized geometry interpretation mode.
        parquet_partitions: Optional Hive partition path filter.
        schema_file: Optional schema CSV path or supported schema directory.
        sample_count: Optional positive maximum number of rows to import.
        geometry_column: Optional declared GeoParquet geometry selection.
        coordinate_columns: Optional X/Y columns for COORDINATES mode.
        h3_column: Optional H3 index column for H3 mode.
        source_spatial_reference: CRS assigned to source coordinates.
        output_spatial_reference: Optional target CRS for coordinate
            projection.
        transformation: Optional named datum transformation.
        batch_size: Maximum number of rows in each scanner batch.
        overwrite: Whether to replace an existing target explicitly.
        build_spatial_index: Whether to create an output spatial index.
        compact: Whether to compact the target geodatabase after import.
    """

    input_path: Path
    output_path: Path
    geometry_format: str
    parquet_partitions: str | None
    schema_file: Path | None
    sample_count: int | None
    geometry_column: str | None
    coordinate_columns: tuple[str, str] | None
    h3_column: str | None
    source_spatial_reference: Any | None
    output_spatial_reference: Any | None
    transformation: str | None
    batch_size: int
    overwrite: bool
    build_spatial_index: bool
    compact: bool


@dataclass(frozen=True)
class TargetSchema:
    """ArcPy field definitions and conversion details for an import.

    Attributes:
        schema_dict: Arrow field metadata keyed by source name.
        field_properties: Keyword dictionaries for ArcPy ``AddField`` calls.
        attribute_columns: Source fields that are written as attributes.
        source_aliases: ArcPy field aliases keyed by source column name.
        complex_columns: Nested Arrow fields converted to text per batch.
    """

    schema_dict: dict[str, dict[str, Any]]
    field_properties: list[dict[str, Any]]
    attribute_columns: list[str]
    source_aliases: dict[str, str]
    complex_columns: list[str]


@dataclass(frozen=True)
class ImportPlan:
    """Prepared metadata, schema, scanner, and geometry behavior for an import.

    Attributes:
        geometry_type: ArcPy feature geometry type.
        geometry_properties: Keyword arguments for CreateFeatureclass.
        output_spatial_reference: ArcPy CRS of the output feature class.
        geometry_cursor: ArcPy cursor token used to insert geometry.
        target_schema: Planned attribute fields and source-column mappings.
        scanner: Bounded scanner over the required source columns.
        geometry_builder: Callable that builds one output geometry.
    """

    geometry_type: str
    geometry_properties: Mapping[str, Any]
    output_spatial_reference: Any
    geometry_cursor: str
    target_schema: TargetSchema
    scanner: ds.Scanner
    geometry_builder: Callable[[Mapping[str, Any]], Any]


def _validate_boolean(value: Any, argument_name: str) -> None:
    """Require a true boolean for a switch-like import option.

    Args:
        value: Caller-provided option value.
        argument_name: Option name included in an error message.

    Raises:
        TypeError: If the value is not a boolean.
    """
    if not isinstance(value, bool):
        raise TypeError(f"{argument_name} must be a bool.")


def _validate_column_name(value: Any, argument_name: str) -> str:
    """Validate a single non-empty column name.

    Args:
        value: Caller-provided column name.
        argument_name: Option name included in an error message.

    Returns:
        The validated column name.

    Raises:
        TypeError: If the value is not a string.
        ValueError: If the name is empty or contains only whitespace.
    """
    if not isinstance(value, str):
        raise TypeError(f"{argument_name} must be a string.")
    if not value.strip():
        raise ValueError(f"{argument_name} cannot be empty.")
    return value


def validate_import_options(
    parquet_path: str | Path,
    output_feature_class: str | Path,
    *,
    parquet_partitions: str | None,
    schema_file: str | Path | None,
    sample_count: int | None,
    geometry_format: str,
    geometry_column: str | None,
    coordinate_columns: tuple[str, str] | None,
    h3_column: str | None,
    source_spatial_reference: Any | None,
    output_spatial_reference: Any | None,
    transformation: str | None,
    batch_size: int,
    overwrite: bool,
    build_spatial_index: bool,
    compact: bool,
) -> ImportValidation:
    """Validate import inputs and normalize the mode-specific options.

    Args:
        parquet_path: Existing Parquet file or dataset directory.
        output_feature_class: Destination feature class path.
        parquet_partitions: Optional Hive partition path to select.
        schema_file: Optional schema CSV or supported schema directory.
        sample_count: Optional maximum number of rows to insert.
        geometry_format: GEOPARQUET, COORDINATES, or H3.
        geometry_column: Optional GeoParquet geometry selection.
        coordinate_columns: Required X/Y pair in COORDINATES mode.
        h3_column: Required H3 index column in H3 mode.
        source_spatial_reference: CRS assigned to source coordinates.
        output_spatial_reference: Optional CRS to project coordinates into.
        transformation: Optional named datum transformation.
        batch_size: Maximum number of rows per input batch.
        overwrite: Whether replacement of an existing target is allowed.
        build_spatial_index: Whether to build a spatial index after import.
        compact: Whether to compact the target geodatabase after import.

    Returns:
        Normalized and validated import options.

    Raises:
        FileNotFoundError: If the input or schema file does not exist.
        NotADirectoryError: If the input is not a file or directory.
        TypeError: If an option has an invalid type.
        ValueError: If an option is invalid or does not apply to the mode.
    """
    input_path = Path(parquet_path)
    output_path = Path(output_feature_class)
    list_parquet_parts(input_path)

    if not isinstance(geometry_format, str):
        raise TypeError("geometry_format must be a string.")
    normalized_format = geometry_format.upper()
    if normalized_format not in {"GEOPARQUET", "COORDINATES", "H3"}:
        raise ValueError(
            "geometry_format must be one of GEOPARQUET, COORDINATES, or H3."
        )

    if normalized_format == "GEOPARQUET":
        if coordinate_columns is not None or h3_column is not None:
            raise ValueError(
                "coordinate_columns and h3_column are only valid in their "
                "matching geometry formats."
            )
        if geometry_column is not None:
            geometry_column = _validate_column_name(
                geometry_column, "geometry_column"
            )
    elif normalized_format == "COORDINATES":
        if geometry_column is not None or h3_column is not None:
            raise ValueError(
                "geometry_column and h3_column do not apply to "
                "COORDINATES mode."
            )
        if (
            not isinstance(coordinate_columns, tuple)
            or len(coordinate_columns) != 2
        ):
            raise ValueError(
                "coordinate_columns must be a two-item (x, y) tuple in "
                "COORDINATES mode."
            )
        coordinate_columns = (
            _validate_column_name(
                coordinate_columns[0], "coordinate_columns[0]"
            ),
            _validate_column_name(
                coordinate_columns[1], "coordinate_columns[1]"
            ),
        )
        if coordinate_columns[0] == coordinate_columns[1]:
            raise ValueError(
                "coordinate_columns must name two distinct columns."
            )
    else:
        if geometry_column is not None or coordinate_columns is not None:
            raise ValueError(
                "geometry_column and coordinate_columns do not apply to "
                "H3 mode."
            )
        if h3_column is None:
            raise ValueError("h3_column is required in H3 mode.")
        h3_column = _validate_column_name(h3_column, "h3_column")
        if source_spatial_reference is not None:
            raise ValueError(
                "source_spatial_reference is not valid in H3 mode; "
                "H3 uses WGS 84."
            )

    if parquet_partitions is not None and (
        not isinstance(parquet_partitions, str)
        or not parquet_partitions.strip()
    ):
        raise ValueError(
            "parquet_partitions must be a non-empty string when supplied."
        )
    if sample_count is not None and (
        isinstance(sample_count, bool)
        or not isinstance(sample_count, int)
        or sample_count <= 0
    ):
        raise ValueError(
            "sample_count must be a positive integer when supplied."
        )
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size <= 0
    ):
        raise ValueError("batch_size must be a positive integer.")

    _validate_boolean(overwrite, "overwrite")
    _validate_boolean(build_spatial_index, "build_spatial_index")
    _validate_boolean(compact, "compact")

    normalized_schema_file = (
        Path(schema_file) if schema_file is not None else None
    )
    if (
        normalized_schema_file is not None
        and not normalized_schema_file.exists()
    ):
        raise FileNotFoundError(
            "Schema file or directory does not exist: "
            f"{normalized_schema_file}"
        )
    if normalized_schema_file is not None and not (
        normalized_schema_file.is_file()
        or (
            normalized_schema_file.is_dir()
            and normalized_schema_file.stem.lower() == "schema"
        )
    ):
        raise ValueError(
            "schema_file must be a CSV file or a directory named 'schema'."
        )

    source_resolution = resolve_source_crs(
        {"crs": None},
        source_override=source_spatial_reference,
        column_name="source coordinates",
    )
    plan_crs(
        CrsResolution(source_resolution.spatial_reference),
        output_spatial_reference,
        transformation,
    )

    return ImportValidation(
        input_path=input_path,
        output_path=output_path,
        geometry_format=normalized_format,
        parquet_partitions=parquet_partitions,
        schema_file=normalized_schema_file,
        sample_count=sample_count,
        geometry_column=geometry_column,
        coordinate_columns=coordinate_columns,
        h3_column=h3_column,
        source_spatial_reference=source_spatial_reference,
        output_spatial_reference=output_spatial_reference,
        transformation=transformation,
        batch_size=batch_size,
        overwrite=overwrite,
        build_spatial_index=build_spatial_index,
        compact=compact,
    )


def geometry_type_from_metadata(column_metadata: dict[str, Any]) -> str:
    """Map one column's GeoParquet geometry declarations to an ArcPy type.

    Args:
        column_metadata: Metadata for the selected geometry column.

    Returns:
        ArcPy geometry type accepted by ``CreateFeatureclass``.

    Raises:
        GeoParquetMetadataError: If geometry types are missing, unsupported,
            or combine incompatible geometry families.
    """
    declared_types = column_metadata.get("geometry_types")
    if not isinstance(declared_types, list) or not declared_types:
        raise GeoParquetMetadataError(
            "The selected GeoParquet geometry column has no geometry_types."
        )

    families: set[str] = set()
    has_multi_point = False
    for geometry_type in declared_types:
        normalized = geometry_type.lower()
        if normalized in {"point", "multipoint"}:
            families.add("POINT")
            has_multi_point |= normalized == "multipoint"
        elif normalized in {"linestring", "multilinestring"}:
            families.add("POLYLINE")
        elif normalized in {"polygon", "multipolygon"}:
            families.add("POLYGON")
        else:
            raise GeoParquetMetadataError(
                f"Unsupported GeoParquet geometry type {geometry_type!r}."
            )

    if len(families) != 1:
        raise GeoParquetMetadataError(
            "The selected geometry column declares incompatible geometry "
            f"families: {', '.join(sorted(families))}."
        )
    family = next(iter(families))
    return "MULTIPOINT" if family == "POINT" and has_multi_point else family


def inspect_import_geometry(
    parquet_path: str | Path,
    schema_names: list[str],
    geometry_column: str | None,
) -> tuple[str, str, dict[str, Any], list[str]]:
    """Validate GeoParquet metadata and resolve the selected geometry column.

    Args:
        parquet_path: Input GeoParquet file or dataset directory.
        schema_names: Columns available from the opened dataset schema.
        geometry_column: Explicit declared geometry selection, or ``None``.

    Returns:
        Tuple of selected name, ArcPy geometry type, selected column metadata,
        and all declared geometry column names in primary-first order.

    Raises:
        GeoParquetMetadataError: If dataset metadata is invalid or absent.
        GeometryColumnError: If the selected column is invalid.
    """
    from ._metadata import read_dataset_geo_metadata

    metadata = read_dataset_geo_metadata(parquet_path)
    selected_column = select_geometry_column(
        metadata, schema_names, geometry_column
    )
    selected_metadata = dict(
        get_geometry_column_metadata(metadata, selected_column)
    )
    if selected_metadata.get("encoding", "").upper() != "WKB":
        raise GeoParquetMetadataError(
            f"Selected geometry column {selected_column!r} uses unsupported "
            f"encoding {selected_metadata.get('encoding')!r}; "
            "only WKB is supported."
        )
    return (
        selected_column,
        geometry_type_from_metadata(selected_metadata),
        selected_metadata,
        ordered_geometry_columns(metadata),
    )


def resolve_import_crs(
    geometry_format: str,
    geometry_column: str,
    column_metadata: dict[str, Any] | None,
    source_spatial_reference: Any | None,
    output_spatial_reference: Any | None,
    transformation: str | None,
) -> CrsPlan:
    """Resolve CRS precedence, warn on assumptions, and plan projection.

    Args:
        geometry_format: GEOPARQUET, COORDINATES, or H3 mode.
        geometry_column: Selected GeoParquet column or coordinate source name.
        column_metadata: Selected geometry metadata, or ``None`` for formats
            without GeoParquet CRS metadata.
        source_spatial_reference: Explicit CRS assigned to source coordinates.
        output_spatial_reference: Optional target CRS for projection.
        transformation: Optional named datum transformation.

    Returns:
        CRS source/output plan with projection semantics.

    Raises:
        ValueError: If an explicit CRS or transformation is invalid.
    """
    if geometry_format == "H3":
        resolution = CrsResolution(spatial_reference=4326)
    else:
        resolution = resolve_source_crs(
            column_metadata or {},
            source_spatial_reference,
            column_name=geometry_column,
        )
        if resolution.assumed:
            warn_assumed_wgs84(
                geometry_column,
                resolution.reason or "the source CRS is unknown",
                stacklevel=3,
            )
    return plan_crs(
        resolution,
        output_spatial_reference,
        transformation,
    )


def _partition_expression(
    dataset: ds.Dataset, partition_path: str | None
) -> Any | None:
    """Build a typed Arrow filter from a Hive-style partition selector.

    Args:
        dataset: Opened Hive-partitioned Arrow dataset.
        partition_path: Optional path such as ``year=2024/month=01``.

    Returns:
        Arrow filter expression, or ``None`` when no filter was requested.

    Raises:
        ValueError: If a selector is malformed, references an unknown field,
            or cannot be converted to the partition field type.
    """
    if partition_path is None:
        return None

    parts = [
        part
        for part in re.split(r"[\\/]", partition_path.strip("\\/"))
        if part
    ]
    expression = None
    seen_keys: set[str] = set()
    for part in parts:
        if part.count("=") != 1:
            raise ValueError(
                f"Invalid partition selector {partition_path!r}; expected "
                "key=value path components."
            )
        key, value = part.split("=", 1)
        if not key or not value or key in seen_keys:
            raise ValueError(
                f"Invalid or duplicate partition component {part!r}."
            )
        if key not in dataset.schema.names:
            raise ValueError(
                f"Partition field {key!r} is not present in the dataset "
                "schema."
            )
        try:
            typed_value = pa.scalar(value).cast(dataset.schema.field(key).type)
        except (pa.ArrowException, ValueError, TypeError) as error:
            raise ValueError(
                f"Partition value {value!r} cannot be converted for field "
                f"{key!r}: {error}"
            ) from error
        comparison = ds.field(key) == typed_value
        expression = (
            comparison if expression is None else expression & comparison
        )
        seen_keys.add(key)

    if expression is None:
        raise ValueError(
            "parquet_partitions must include at least one key=value."
        )
    if dataset.count_rows(filter=expression) == 0:
        raise ValueError(
            f"Partition selector {partition_path!r} does not match any rows."
        )
    return expression


def open_parquet_dataset(
    parquet_path: str | Path,
    partition_path: str | None = None,
) -> tuple[ds.Dataset, Any | None]:
    """Open a Parquet file or Hive dataset and resolve an optional partition.

    Args:
        parquet_path: Existing Parquet file or dataset directory.
        partition_path: Optional Hive partition path filter.

    Returns:
        Arrow dataset and its optional partition expression.

    Raises:
        FileNotFoundError: If the input contains no Parquet files.
        ValueError: If the partition selector is invalid or has no rows.
    """
    input_path = Path(parquet_path)
    parts = list_parquet_parts(input_path)
    physical_schema = pq.read_schema(parts[0])
    partition_values: dict[str, list[str]] = {}
    if input_path.is_dir():
        for part_path in parts:
            relative_parent = part_path.parent.relative_to(input_path)
            for component in relative_parent.parts:
                if "=" not in component:
                    continue
                key, value = component.split("=", 1)
                partition_values.setdefault(key, []).append(value)

    partition_fields: list[pa.Field] = []
    for key, values in partition_values.items():
        if key in physical_schema.names:
            field_type = physical_schema.field(key).type
        else:
            field_type = _infer_partition_type(values)
        partition_fields.append(pa.field(key, field_type))

    schema_fields = list(physical_schema)
    for partition_field in partition_fields:
        if partition_field.name not in physical_schema.names:
            schema_fields.append(partition_field)
    dataset_schema = pa.schema(
        schema_fields, metadata=physical_schema.metadata
    )
    partitioning = (
        ds.partitioning(pa.schema(partition_fields), flavor="hive")
        if partition_fields
        else None
    )
    dataset = ds.dataset(
        str(parquet_path),
        format="parquet",
        schema=dataset_schema,
        partitioning=partitioning,
    )
    return dataset, _partition_expression(dataset, partition_path)


def _infer_partition_type(values: Sequence[str]) -> pa.DataType:
    """Infer a stable Arrow type for a Hive key absent from part schemas.

    Args:
        values: Encoded values observed for one partition key.

    Returns:
        Boolean, integer, floating-point, or string Arrow type.
    """
    normalized = [
        value.strip()
        for value in values
        if value.strip() != "__HIVE_DEFAULT_PARTITION__"
    ]
    if normalized and all(
        value.lower() in {"true", "false"} for value in normalized
    ):
        return pa.bool_()
    try:
        for value in normalized:
            int(value)
    except ValueError:
        pass
    else:
        return pa.int64()
    try:
        for value in normalized:
            float(value)
    except ValueError:
        return pa.string()
    return pa.float64()


def open_scanner(
    dataset: ds.Dataset,
    required_columns: Sequence[str],
    *,
    batch_size: int,
    partition_expression: Any | None = None,
) -> ds.Scanner:
    """Create a bounded Arrow scanner over only the needed columns.

    Args:
        dataset: Opened Parquet or Hive dataset.
        required_columns: Ordered source columns needed for attributes and
            geometry construction.
        batch_size: Maximum number of rows yielded in one batch.
        partition_expression: Optional filter created from a Hive selector.

    Returns:
        Scanner that reads the requested columns in bounded record batches.

    Raises:
        ValueError: If a required column is missing from the dataset schema.
    """
    missing_columns = [
        name for name in required_columns if name not in dataset.schema.names
    ]
    if missing_columns:
        raise ValueError(
            "Required Parquet columns are missing from the dataset: "
            f"{', '.join(missing_columns)}."
        )
    return dataset.scanner(
        columns=list(required_columns),
        filter=partition_expression,
        batch_size=batch_size,
    )


def _text_lengths(
    dataset: ds.Dataset,
    columns: Sequence[str],
    *,
    batch_size: int,
    partition_expression: Any | None,
    complex_columns: Sequence[str],
) -> dict[str, int]:
    """Measure text field lengths in bounded scans instead of reading all data.

    Args:
        dataset: Opened Parquet or Hive dataset.
        columns: String and nested columns to inspect.
        batch_size: Maximum rows per scanner batch.
        partition_expression: Optional partition filter.
        complex_columns: Nested columns that will be stringified for import.

    Returns:
        Maximum observed string length for each requested field.
    """
    max_lengths = {name: 0 for name in columns}
    if not columns:
        return max_lengths

    scanner = open_scanner(
        dataset,
        columns,
        batch_size=batch_size,
        partition_expression=partition_expression,
    )
    for batch in scanner.to_batches():
        converted = pyarrow_utils.stringify_complex_columns(
            batch, list(complex_columns)
        )
        for name in columns:
            values = converted.column(name).to_pylist()
            max_lengths[name] = max(
                max_lengths[name],
                max(
                    (len(str(value)) for value in values if value is not None),
                    default=0,
                ),
            )
    return max_lengths


def _field_type(arrow_field: pa.Field) -> str:
    """Resolve a supported Arrow field to its ArcPy field type.

    Args:
        arrow_field: Arrow field from the dataset schema.

    Returns:
        ArcPy field type name.

    Raises:
        ValueError: If the Arrow field type has no supported mapping.
    """
    if pa.types.is_nested(arrow_field.type):
        return "TEXT"
    if pa.types.is_string(arrow_field.type) or pa.types.is_large_string(
        arrow_field.type
    ):
        return "TEXT"
    if pa.types.is_binary(arrow_field.type) or pa.types.is_large_binary(
        arrow_field.type
    ):
        return "BLOB"
    if pa.types.is_boolean(arrow_field.type):
        return "SHORT"
    if pa.types.is_timestamp(arrow_field.type) or pa.types.is_date(
        arrow_field.type
    ):
        return "DATE"
    if pa.types.is_decimal(arrow_field.type):
        return "DOUBLE"

    field_type = pyarrow_utils.import_dtype_dict.get(str(arrow_field.type))
    if field_type is None:
        raise ValueError(
            f"Parquet field {arrow_field.name!r} has unsupported Arrow type "
            f"{arrow_field.type}."
        )
    return field_type


def plan_target_schema(
    dataset: ds.Dataset,
    excluded_columns: Sequence[str],
    *,
    schema_file: Path | None,
    batch_size: int,
    partition_expression: Any | None = None,
) -> TargetSchema:
    """Plan ArcPy fields and text lengths without materializing the dataset.

    Args:
        dataset: Opened Parquet or Hive dataset.
        excluded_columns: Geometry-source columns that must not become fields.
        schema_file: Optional CSV schema or supported ``schema`` directory.
        batch_size: Maximum rows per text-length prepass batch.
        partition_expression: Optional partition filter shared with the import.

    Returns:
        Target field properties and source-column conversion details.

    Raises:
        ValueError: If a field type or schema definition is unsupported.
        FileNotFoundError: If a schema directory contains no CSV file.
    """
    schema_dict = pyarrow_utils.get_schema_dict(dataset.schema)
    for name in excluded_columns:
        schema_dict.pop(name, None)

    complex_columns = [
        name
        for name in schema_dict
        if pa.types.is_nested(dataset.schema.field(name).type)
    ]
    for name in complex_columns:
        schema_dict[name]["type"] = "string"

    schema_rows: dict[str, dict[str, Any]] = {}
    if schema_file is not None:
        csv_path = schema_file
        if csv_path.is_dir():
            csv_files = sorted(csv_path.glob("*.csv"))
            if not csv_files:
                raise FileNotFoundError(
                    f"No schema CSV file found in directory: {csv_path}"
                )
            csv_path = csv_files[0]
        schema_df = pd.read_csv(
            csv_path,
            usecols=[
                "field_name",
                "field_alias",
                "field_length",
                "field_type",
            ],
        )
        for row in schema_df.to_dict(orient="records"):
            schema_rows[str(row["field_name"])] = row

    text_columns = [
        name
        for name in schema_dict
        if name in complex_columns
        or pa.types.is_string(dataset.schema.field(name).type)
        or pa.types.is_large_string(dataset.schema.field(name).type)
    ]
    needs_length_scan = schema_file is None or any(
        not schema_rows.get(name, {}).get("field_length")
        for name in text_columns
    )
    max_lengths = (
        _text_lengths(
            dataset,
            text_columns,
            batch_size=batch_size,
            partition_expression=partition_expression,
            complex_columns=complex_columns,
        )
        if needs_length_scan
        else {}
    )

    field_properties: list[dict[str, Any]] = []
    source_aliases: dict[str, str] = {}
    for name, metadata in schema_dict.items():
        field_type = _field_type(dataset.schema.field(name))
        schema_row = schema_rows.get(name, {})
        alias = schema_row.get("field_alias")
        if not isinstance(alias, str) or not alias.strip():
            alias = name
        source_aliases[name] = alias
        properties: dict[str, Any] = {
            "field_name": metadata["arcpy_name"],
            "field_type": field_type,
            "field_alias": alias,
            "field_is_nullable": "NULLABLE",
        }
        if field_type == "TEXT":
            supplied_length = schema_row.get("field_length")
            try:
                length = int(supplied_length)
            except (TypeError, ValueError, OverflowError):
                length = 0
            if length <= 0:
                length = max_lengths.get(name, 0) or 512
            properties["field_length"] = length
        field_properties.append(properties)

    return TargetSchema(
        schema_dict=schema_dict,
        field_properties=field_properties,
        attribute_columns=list(schema_dict),
        source_aliases=source_aliases,
        complex_columns=complex_columns,
    )


def make_geometry_builder(
    geometry_format: str,
    *,
    geometry_column: str | None,
    coordinate_columns: tuple[str, str] | None,
    h3_column: str | None,
    crs_plan: CrsPlan,
    source_reference: Any,
    output_reference: Any,
    arcpy: Any,
    h3_geometry_factory: Callable[[str], Any],
) -> Callable[[Mapping[str, Any]], Any]:
    """Build a row-to-geometry callable for each supported import mode.

    Args:
        geometry_format: GEOPARQUET, COORDINATES, or H3.
        geometry_column: Selected WKB column in GeoParquet mode.
        coordinate_columns: X/Y pair in COORDINATES mode.
        h3_column: H3 index field in H3 mode.
        crs_plan: Source and output CRS plan.
        source_reference: ArcPy spatial reference for source coordinates.
        output_reference: ArcPy spatial reference for output coordinates.
        arcpy: ArcPy module from the active licensed environment.
        h3_geometry_factory: Function converting an H3 index into an ArcPy
            geometry in WGS 84.

    Returns:
        Callable that maps one scanner row to WKB bytes, ArcPy geometry, or
        ``None`` for null geometry.

    Raises:
        ValueError: If a required geometry source column is missing.
    """

    def project(geometry: Any) -> Any:
        """Transform a non-null geometry when the plan requires it.

        Args:
            geometry: Geometry in the source spatial reference.

        Returns:
            The input geometry or its projected equivalent.
        """
        if geometry is None or not crs_plan.project_coordinates:
            return geometry
        if crs_plan.transformation:
            return geometry.projectAs(
                output_reference,
                crs_plan.transformation,
            )
        return geometry.projectAs(output_reference)

    if geometry_format == "GEOPARQUET":
        if geometry_column is None:
            raise ValueError("A GeoParquet geometry column must be selected.")
        if crs_plan.project_coordinates:
            return lambda row: (
                None
                if row.get(geometry_column) is None
                else project(
                    arcpy.FromWKB(
                        bytes(row[geometry_column]),
                        source_reference,
                    )
                )
            )
        return lambda row: row.get(geometry_column)

    if geometry_format == "COORDINATES":
        if coordinate_columns is None:
            raise ValueError(
                "coordinate_columns must be set in COORDINATES mode."
            )

        def build_point(row: Mapping[str, Any]) -> Any:
            """Create and optionally project a coordinate-derived point.

            Args:
                row: Input record containing the configured X and Y values.

            Returns:
                Projected point geometry, or ``None`` for null coordinates.
            """
            x_value = row.get(coordinate_columns[0])
            y_value = row.get(coordinate_columns[1])
            if x_value is None or y_value is None:
                return None
            point = arcpy.PointGeometry(
                arcpy.Point(float(x_value), float(y_value)),
                source_reference,
            )
            return project(point)

        return build_point

    if h3_column is None:
        raise ValueError("h3_column must be set in H3 mode.")

    def build_h3(row: Mapping[str, Any]) -> Any:
        """Create an H3 polygon and optionally project it.

        Args:
            row: Input record containing the configured H3 cell index.

        Returns:
            Projected polygon geometry, or ``None`` for a null index.
        """
        index = row.get(h3_column)
        if index is None:
            return None
        return project(h3_geometry_factory(str(index)))

    return build_h3


def prepare_import(
    validation: ImportValidation,
    *,
    arcpy: Any,
    logger: Any,
    h3_geometry_factory: Callable[[str], Any],
) -> ImportPlan:
    """Resolve source metadata and prepare the bounded import execution plan.

    Args:
        validation: Normalized and validated public import options.
        arcpy: ArcPy module from the active licensed environment.
        logger: Package logger used for mode warnings and status messages.
        h3_geometry_factory: Converts one H3 index to an ArcPy geometry.

    Returns:
        Import plan ready to create and populate a staged feature class.

    Raises:
        GeometryColumnError: If the selected GeoParquet geometry is invalid.
        GeoParquetMetadataError: If GeoParquet metadata is invalid.
        ValueError: If required mode-specific columns or types are invalid.
    """
    dataset, partition_expression = open_parquet_dataset(
        validation.input_path,
        validation.parquet_partitions,
    )
    geometry_column = validation.geometry_column
    coordinate_columns = validation.coordinate_columns
    h3_column = validation.h3_column
    selected_geo_metadata = None

    if validation.geometry_format == "GEOPARQUET":
        (
            geometry_column,
            geometry_type,
            selected_geo_metadata,
            all_geometry_columns,
        ) = inspect_import_geometry(
            validation.input_path,
            dataset.schema.names,
            geometry_column,
        )
        primary_geometry_column = all_geometry_columns[0]
        if len(all_geometry_columns) > 1:
            logger.info(
                "Multiple geometry columns detected in GeoParquet metadata: "
                "%s. Using selected column %r; other geometry columns will "
                "be ignored.",
                ", ".join(all_geometry_columns),
                geometry_column,
            )
        geometry_columns = [geometry_column]
        geometry_cursor = "SHAPE@WKB"
    else:
        primary_geometry_column, all_geometry_columns = (
            pyarrow_utils.introspect_geoparquet_geometry_columns(
                dataset.schema
            )
        )
        geometry_columns = []

        if validation.geometry_format == "H3":
            if h3_column is None:
                raise ValueError("h3_column is required in H3 mode.")
            if h3_column not in dataset.schema.names:
                raise ValueError(
                    f"H3 column {h3_column!r} is missing from the input. "
                    f"Available columns: {', '.join(dataset.schema.names)}"
                )
            geometry_type = "POLYGON"
            geometry_columns = [h3_column]
            geometry_cursor = "SHAPE@"
            if primary_geometry_column is not None:
                logger.warning(
                    "The dataset declares GeoParquet geometry %r, but H3 "
                    "mode uses column %r.",
                    primary_geometry_column,
                    h3_column,
                )
        else:
            if coordinate_columns is None:
                raise ValueError(
                    "coordinate_columns must be set in COORDINATES mode."
                )
            missing = [
                name
                for name in coordinate_columns
                if name not in dataset.schema.names
            ]
            if missing:
                raise ValueError(
                    "Coordinate columns are missing from the input: "
                    f"{', '.join(missing)}."
                )
            for name in coordinate_columns:
                field_type = dataset.schema.field(name).type
                if not (
                    pa.types.is_integer(field_type)
                    or pa.types.is_floating(field_type)
                    or pa.types.is_decimal(field_type)
                ):
                    raise ValueError(
                        f"Coordinate column {name!r} must be numeric, not "
                        f"{field_type}."
                    )
            geometry_type = "POINT"
            geometry_columns = list(coordinate_columns)
            geometry_cursor = "SHAPE@"
            if primary_geometry_column is not None:
                logger.warning(
                    "The dataset declares GeoParquet geometry %r, but "
                    "COORDINATES mode uses columns %s.",
                    primary_geometry_column,
                    coordinate_columns,
                )

    crs_column = (
        geometry_column
        if validation.geometry_format == "GEOPARQUET"
        else (
            "x/y coordinates"
            if validation.geometry_format == "COORDINATES"
            else h3_column
        )
    )
    crs_plan = resolve_import_crs(
        validation.geometry_format,
        crs_column,
        selected_geo_metadata,
        validation.source_spatial_reference,
        validation.output_spatial_reference,
        validation.transformation,
    )
    source_reference = to_arcpy_spatial_reference(
        crs_plan.source_spatial_reference
    )
    output_reference = to_arcpy_spatial_reference(
        crs_plan.output_spatial_reference
    )
    if (
        validation.geometry_format == "GEOPARQUET"
        and crs_plan.project_coordinates
    ):
        geometry_cursor = "SHAPE@"

    excluded_columns = (
        all_geometry_columns
        if validation.geometry_format == "GEOPARQUET"
        else geometry_columns
    )
    target_schema = plan_target_schema(
        dataset,
        excluded_columns,
        schema_file=validation.schema_file,
        batch_size=validation.batch_size,
        partition_expression=partition_expression,
    )
    normalized_geometry_type = geometry_type.upper()
    geometry_properties = pyarrow_utils.geom_dict.get(normalized_geometry_type)
    if geometry_properties is None:
        raise ValueError(
            "Unsupported ArcPy geometry type from input: "
            f"{geometry_type!r}."
        )

    scanner_columns = list(
        dict.fromkeys([*target_schema.attribute_columns, *geometry_columns])
    )
    scanner = open_scanner(
        dataset,
        scanner_columns,
        batch_size=validation.batch_size,
        partition_expression=partition_expression,
    )
    geometry_builder = make_geometry_builder(
        validation.geometry_format,
        geometry_column=geometry_column,
        coordinate_columns=coordinate_columns,
        h3_column=h3_column,
        crs_plan=crs_plan,
        source_reference=source_reference,
        output_reference=output_reference,
        arcpy=arcpy,
        h3_geometry_factory=h3_geometry_factory,
    )

    return ImportPlan(
        geometry_type=normalized_geometry_type,
        geometry_properties=geometry_properties,
        output_spatial_reference=output_reference,
        geometry_cursor=geometry_cursor,
        target_schema=target_schema,
        scanner=scanner,
        geometry_builder=geometry_builder,
    )


def iter_insert_rows(
    scanner: ds.Scanner,
    attribute_columns: Sequence[str],
    geometry_builder: Callable[[Mapping[str, Any]], Any],
    *,
    complex_columns: Sequence[str],
    sample_count: int | None,
) -> Iterator[tuple[list[Any], int]]:
    """Yield attribute and geometry rows from bounded scanner record batches.

    Args:
        scanner: Scanner restricted to the required source columns.
        attribute_columns: Ordered fields written to the output feature class.
        geometry_builder: Converts one mapping of source values to geometry.
        complex_columns: Nested fields converted to string values per batch.
        sample_count: Optional maximum number of rows to produce.

    Yields:
        Tuple containing output cursor values and zero-based source row index.

    Raises:
        ValueError: If a required value cannot be found in a scanner batch.
    """
    row_index = 0
    for batch in scanner.to_batches():
        converted = pyarrow_utils.stringify_complex_columns(
            batch, list(complex_columns)
        )
        rows = converted.to_pylist()
        for source_row in rows:
            if sample_count is not None and row_index >= sample_count:
                return
            output_row = [source_row.get(name) for name in attribute_columns]
            output_row.append(geometry_builder(source_row))
            yield output_row, row_index
            row_index += 1


def create_and_populate_feature_class(
    output_path: Path,
    geometry_properties: Mapping[str, Any],
    spatial_reference: Any,
    target_schema: TargetSchema,
    scanner: ds.Scanner,
    geometry_builder: Callable[[Mapping[str, Any]], Any],
    *,
    geometry_cursor: str,
    sample_count: int | None,
    arcpy: Any,
    logger: Any,
) -> int:
    """Create a feature class and insert the scanner rows in bounded batches.

    Args:
        output_path: Staging feature class path to create and populate.
        geometry_properties: ArcPy geometry-type properties for
            CreateFeatureclass.
        spatial_reference: Output ArcPy spatial reference.
        target_schema: Planned attribute fields and source-column mapping.
        scanner: Bounded scanner containing only the required columns.
        geometry_builder: Converts one source row to output geometry.
        geometry_cursor: ArcPy geometry cursor token, such as ``SHAPE@WKB``.
        sample_count: Optional maximum number of inserted rows.
        arcpy: ArcPy module from the active licensed environment.
        logger: Package logger used to report progress and failures.

    Returns:
        Number of rows successfully inserted.

    Raises:
        RuntimeError: If ArcPy rejects an insert, including its source row
            position in the error message.
        ValueError: If ArcPy does not create one of the planned fields.
    """
    arcpy.management.CreateFeatureclass(
        out_path=str(output_path.parent),
        out_name=output_path.name,
        spatial_reference=spatial_reference,
        **geometry_properties,
    )
    logger.info("Created feature class at %s", output_path)

    for field_properties in target_schema.field_properties:
        arcpy.management.AddField(
            in_table=str(output_path),
            **field_properties,
        )
        logger.debug(
            "Field added to feature class %s: %s",
            output_path,
            field_properties,
        )

    actual_fields_by_alias = {
        field.aliasName: field.name
        for field in arcpy.ListFields(str(output_path))
    }
    try:
        output_attribute_columns = [
            actual_fields_by_alias[target_schema.source_aliases[source_name]]
            for source_name in target_schema.attribute_columns
        ]
    except KeyError as error:
        raise ValueError(
            f"ArcPy did not create an output field for source column "
            f"{error.args[0]!r}."
        ) from error

    arcpy.env.autoCancelling = False
    arcpy.SetProgressorLabel("Importing rows...")
    added_count = 0
    progress = tqdm(
        total=sample_count,
        unit="rows",
        desc="Importing rows",
    )
    started_at = time.monotonic()
    try:
        with arcpy.da.InsertCursor(
            str(output_path),
            output_attribute_columns + [geometry_cursor],
        ) as insert_cursor:
            for row, row_index in iter_insert_rows(
                scanner,
                target_schema.attribute_columns,
                geometry_builder,
                complex_columns=target_schema.complex_columns,
                sample_count=sample_count,
            ):
                if arcpy.env.isCancelled:
                    break
                try:
                    insert_cursor.insertRow(row)
                except Exception as error:
                    logger.exception(
                        "Could not import Parquet row %d: %s",
                        row_index,
                        error,
                    )
                    raise RuntimeError(
                        f"Could not import Parquet row {row_index}: {error}"
                    ) from error

                added_count += 1
                progress.update()
                if added_count % 1000 == 0:
                    elapsed = max(time.monotonic() - started_at, 0.001)
                    rate = round(added_count / elapsed * 3600)
                    arcpy.SetProgressorLabel(
                        f"Imported {added_count:,} rows at a rate of "
                        f"{rate:,} per hour."
                    )
    finally:
        progress.close()
        arcpy.ResetProgressor()

    success_message = f"Successfully imported {added_count:,} rows."
    arcpy.SetProgressorLabel(success_message)
    logger.info(success_message)
    return added_count
