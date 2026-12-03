"""Export validation and feature-class-to-Parquet helpers."""

from __future__ import annotations

import importlib
import importlib.util
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from ._crs import (
    spatial_reference_to_projjson,
    to_arcpy_spatial_reference,
    warn_assumed_wgs84,
)
from ._errors import ArcPyUnavailableError
from ._naming import new_run_token, part_filename
from ._output import _DATASET_METADATA_KEY
from .utils import pyarrow_utils
from .utils._h3 import h3_value_from_geometry
from .utils._pyarrow import (
    GEOPARQUET_VERSION,
    normalize_export_geometry_format,
)


@dataclass(frozen=True)
class ExportValidation:
    """Normalized export options and source description.

    Attributes:
        input_path: ArcPy-compatible input dataset path.
        output_path: Parquet dataset output path.
        description: ArcPy description of the source dataset.
        fields: Ordered source attribute fields to export.
        where_clause: Optional ArcPy SQL filter.
        partition_columns: Validated Hive partition field names.
        batch_size: Maximum number of source rows per part.
        geometry_format: Normalized output geometry mode.
        h3_module: Loaded optional H3 module when H3 geometry is requested.
        output_spatial_reference: Resolved ArcPy output CRS, if provided.
        overwrite: Whether the destination is staged for replacement.
    """

    input_path: str
    output_path: Path
    description: dict[str, Any]
    fields: list[str]
    where_clause: str | None
    partition_columns: list[str]
    batch_size: int
    geometry_format: str
    h3_module: Any | None
    output_spatial_reference: Any | None
    overwrite: bool


def _load_arcpy() -> Any:
    """Import ArcPy only when an export operation needs it.

    Returns:
        Imported ArcPy module.

    Raises:
        ArcPyUnavailableError: If ArcPy is unavailable.
    """
    try:
        return importlib.import_module("arcpy")
    except ModuleNotFoundError as error:
        raise ArcPyUnavailableError(
            "Feature-class export requires ArcPy from a supported, licensed "
            "ArcGIS environment."
        ) from error


def _ordinary_attribute_names(description: dict[str, Any]) -> list[str]:
    """Return default attribute fields, excluding ArcGIS-managed field types.

    Args:
        description: ArcPy dataset description.

    Returns:
        Field names suitable for ordinary attribute export.
    """
    excluded = {"OID", "Geometry", "Raster"}
    oid_name = description.get("OIDFieldName")
    generated_shape_fields = {
        description.get("lengthFieldName"),
        description.get("areaFieldName"),
    }
    return [
        field.name
        for field in description["fields"]
        if field.type not in excluded
        and field.name != oid_name
        and field.name not in generated_shape_fields
    ]


def resolve_export_fields(
    requested_fields: Sequence[str] | None,
    description: dict[str, Any],
) -> list[str]:
    """Resolve default fields or validate an explicit ordered selection.

    Args:
        requested_fields: Caller-selected fields, or ``None`` for ordinary
            attributes.
        description: ArcPy dataset description.

    Returns:
        Ordered field names that can be exported.

    Raises:
        TypeError: If ``requested_fields`` is not a sequence of strings.
        ValueError: If names are duplicated, missing, or not attributes.
    """
    default_fields = _ordinary_attribute_names(description)
    if requested_fields is None:
        return default_fields
    if isinstance(requested_fields, str) or not isinstance(
        requested_fields, Sequence
    ):
        raise TypeError("fields must be a sequence of field names or None.")
    if any(
        not isinstance(field_name, str) or not field_name
        for field_name in requested_fields
    ):
        raise ValueError("fields must contain only non-empty field names.")
    if len(set(requested_fields)) != len(requested_fields):
        raise ValueError("fields cannot contain duplicate field names.")

    fields_by_name = {field.name: field for field in description["fields"]}
    invalid = [
        field_name
        for field_name in requested_fields
        if field_name not in fields_by_name or field_name not in default_fields
    ]
    if invalid:
        raise ValueError(
            "Selected fields must be ordinary attributes in the source "
            "dataset. "
            f"Invalid fields: {', '.join(invalid)}."
        )
    return list(requested_fields)


def _normalize_partition_columns(
    partition_columns: Sequence[str] | str | None,
    export_fields: Sequence[str],
) -> list[str]:
    """Validate Hive partition fields against the selected attributes.

    Args:
        partition_columns: One field, a sequence of fields, or ``None``.
        export_fields: Ordered attribute fields selected for export.

    Returns:
        Normalized partition field names.

    Raises:
        TypeError: If partition columns are not a string or sequence of
            strings.
        ValueError: If partition fields are duplicated or not exported.
    """
    if partition_columns is None:
        return []
    if isinstance(partition_columns, str):
        columns = [partition_columns]
    elif isinstance(partition_columns, Sequence):
        columns = list(partition_columns)
    else:
        raise TypeError(
            "partition_columns must be a field name or a sequence."
        )

    if any(not isinstance(name, str) or not name for name in columns):
        raise ValueError(
            "partition_columns must contain non-empty field names."
        )
    if len(set(columns)) != len(columns):
        raise ValueError("partition_columns cannot contain duplicates.")
    missing = [name for name in columns if name not in export_fields]
    if missing:
        raise ValueError(
            "Partition fields must be included in the exported attributes. "
            f"Invalid partition fields: {', '.join(missing)}."
        )
    return columns


def validate_export_options(
    input_features: str | Path,
    output_parquet: str | Path,
    *,
    fields: Sequence[str] | None = None,
    where_clause: str | None = None,
    include_geometry: bool = True,
    geometry_format: str = "GEOPARQUET",
    centroid_column: str | None = None,
    h3_resolution: int = 9,
    output_spatial_reference: Any | None = None,
    partition_columns: Sequence[str] | str | None = None,
    batch_size: int = 300_000,
    overwrite: bool = False,
) -> ExportValidation:
    """Validate and normalize feature-class export options before writing.

    Args:
        input_features: ArcGIS feature class or table path.
        output_parquet: Parquet dataset directory.
        fields: Ordered attribute subset, or all ordinary attributes when
            omitted.
        where_clause: Optional ArcPy SQL filter.
        include_geometry: Whether the selected geometry representation is
            included.
        geometry_format: GEOPARQUET, XY, GEOJSON/JSON, or optional H3.
        centroid_column: Optional secondary WKB geometry name.
        h3_resolution: H3 resolution, from 0 through 15.
        output_spatial_reference: Optional target CRS for projected output.
        partition_columns: Hive partition attribute names.
        batch_size: Positive number of rows to buffer per output part.
        overwrite: Whether an existing dataset should be replaced explicitly.

    Returns:
        Normalized options and source description for the export orchestrator.

    Raises:
        ArcPyUnavailableError: If ArcPy is unavailable.
        FileNotFoundError: If the input feature class does not exist.
        TypeError: If options have invalid container or scalar types.
        ValueError: If fields, options, or mode combinations are invalid.
        ImportError: If an optional H3 dependency is unavailable.
    """
    arcpy = _load_arcpy()
    input_path = str(input_features)
    if not arcpy.Exists(input_path):
        raise FileNotFoundError(
            f"Input feature class does not exist: {input_path}"
        )

    description = arcpy.da.Describe(input_path)
    if not isinstance(include_geometry, bool):
        raise TypeError("include_geometry must be a boolean.")
    if not isinstance(overwrite, bool):
        raise TypeError("overwrite must be a boolean.")
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size <= 0
    ):
        raise ValueError("batch_size must be a positive integer.")

    normalized_format = normalize_export_geometry_format(geometry_format)
    if where_clause is not None and (
        not isinstance(where_clause, str) or not where_clause.strip()
    ):
        raise ValueError(
            "where_clause must be a non-empty SQL string or None."
        )

    export_fields = resolve_export_fields(fields, description)
    partitions = _normalize_partition_columns(partition_columns, export_fields)

    shape_field = description.get("shapeFieldName")
    if centroid_column is not None:
        if not isinstance(centroid_column, str) or not centroid_column.strip():
            raise ValueError(
                "centroid_column must be a non-empty string when supplied."
            )
        if normalized_format != "GEOPARQUET" or not include_geometry:
            raise ValueError(
                "centroid_column requires geometry_format='GEOPARQUET' and "
                "include_geometry=True."
            )
        if shape_field is None:
            raise ValueError(
                "centroid_column requires a feature class with geometry."
            )
        if centroid_column in export_fields or centroid_column == "geometry":
            raise ValueError(
                "centroid_column cannot collide with an exported attribute or "
                "the primary 'geometry' column."
            )

    if (
        normalized_format == "H3"
        and include_geometry
        and output_spatial_reference is not None
    ):
        raise ValueError(
            "output_spatial_reference is not supported with H3 export."
        )

    h3_module = None
    if normalized_format == "H3" and include_geometry:
        if importlib.util.find_spec("h3") is None:
            raise ImportError(
                "geometry_format='H3' requires the optional H3 dependency. "
                "Install arcpy-parquet[h3]."
            )
        h3_module = importlib.import_module("h3")
        if not hasattr(h3_module, "latlng_to_cell"):
            raise ImportError(
                "geometry_format='H3' requires h3-py 4.x with latlng_to_cell."
            )
        if (
            isinstance(h3_resolution, bool)
            or not isinstance(h3_resolution, int)
            or not 0 <= h3_resolution <= 15
        ):
            raise ValueError(
                "h3_resolution must be an integer from 0 through 15."
            )

    resolved_output_reference = None
    if output_spatial_reference is not None:
        try:
            resolved_output_reference = to_arcpy_spatial_reference(
                output_spatial_reference
            )
        except ValueError as error:
            raise ValueError(
                f"Invalid output_spatial_reference: {error}"
            ) from error
    return ExportValidation(
        input_path=input_path,
        output_path=Path(output_parquet),
        description=description,
        fields=export_fields,
        where_clause=where_clause,
        partition_columns=partitions,
        batch_size=batch_size,
        geometry_format=normalized_format,
        h3_module=h3_module,
        output_spatial_reference=resolved_output_reference,
        overwrite=overwrite,
    )


def iter_feature_batches(
    input_features: str,
    cursor_fields: Sequence[str],
    *,
    batch_size: int,
    where_clause: str | None = None,
    spatial_reference: Any | None = None,
) -> Iterator[list[tuple[Any, ...]]]:
    """Yield bounded row batches from an ArcPy search cursor.

    The cursor is opened only while the generator is being consumed and is
    closed when iteration finishes or the generator is closed.

    Args:
        input_features: ArcGIS feature class or table path.
        cursor_fields: ArcPy field names or geometry tokens to read.
        batch_size: Maximum number of rows yielded in each batch.
        where_clause: Optional ArcPy SQL filter.
        spatial_reference: Optional output reference for on-the-fly projection.

    Yields:
        Lists of cursor rows, including a final partial batch when needed.

    Raises:
        ArcPyUnavailableError: If ArcPy is unavailable.
        TypeError: If the cursor field list or filter has an invalid type.
        ValueError: If the batch size or filter is invalid.
    """
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size <= 0
    ):
        raise ValueError("batch_size must be a positive integer.")
    if isinstance(cursor_fields, str) or not isinstance(
        cursor_fields, Sequence
    ):
        raise TypeError("cursor_fields must be a sequence of field names.")
    if where_clause is not None and (
        not isinstance(where_clause, str) or not where_clause.strip()
    ):
        raise ValueError(
            "where_clause must be a non-empty SQL string or None."
        )

    arcpy = _load_arcpy()
    rows: list[tuple[Any, ...]] = []
    with arcpy.da.SearchCursor(
        input_features,
        list(cursor_fields),
        where_clause=where_clause,
        spatial_reference=spatial_reference,
    ) as cursor:
        for row in cursor:
            rows.append(row)
            if len(rows) == batch_size:
                yield rows
                rows = []
    if rows:
        yield rows


def _geometry_type_name(geometry: Any) -> str:
    """Return the GeoParquet geometry type represented by one ArcPy shape.

    Args:
        geometry: A non-null ArcPy geometry.

    Returns:
        GeoParquet geometry type name, including multipart variants.

    Raises:
        ValueError: If ArcPy reports an unsupported geometry type.
    """
    geometry_type = str(geometry.type).lower()
    if geometry_type == "point":
        return "Point"
    if geometry_type == "multipoint":
        return "MultiPoint"
    if geometry_type == "polyline":
        return "MultiLineString" if geometry.isMultipart else "LineString"
    if geometry_type == "polygon":
        return "MultiPolygon" if geometry.isMultipart else "Polygon"
    raise ValueError(f"Unsupported ArcPy geometry type: {geometry.type!r}.")


def _geometry_bbox(geometries: Sequence[Any]) -> list[float] | None:
    """Calculate a two-dimensional bounding box for non-null geometries.

    Args:
        geometries: ArcPy geometries from one output batch.

    Returns:
        ``[min_x, min_y, max_x, max_y]``, or ``None`` when no shapes exist.
    """
    extents = [
        geometry.extent for geometry in geometries if geometry is not None
    ]
    if not extents:
        return None
    return [
        min(extent.XMin for extent in extents),
        min(extent.YMin for extent in extents),
        max(extent.XMax for extent in extents),
        max(extent.YMax for extent in extents),
    ]


def _build_geometry_column_metadata(
    geometries: Sequence[Any],
    spatial_reference: Any | None,
    column_name: str,
) -> dict[str, Any]:
    """Build the GeoParquet declaration for one geometry column.

    Args:
        geometries: ArcPy geometries represented by this column.
        spatial_reference: CRS of the column's coordinates.
        column_name: Geometry column name used in warnings.

    Returns:
        GeoParquet geometry-column metadata.
    """
    present_geometries = [
        geometry for geometry in geometries if geometry is not None
    ]
    geometry_types = sorted(
        {_geometry_type_name(geometry) for geometry in present_geometries}
    )
    crs_value = spatial_reference
    if (
        crs_value is not None
        and getattr(crs_value, "factoryCode", None) == 0
        and (
            not str(getattr(crs_value, "name", "")).strip()
            or str(getattr(crs_value, "name", "")).casefold() == "unknown"
        )
    ):
        crs_value = None
    crs = spatial_reference_to_projjson(crs_value)
    if crs is None:
        warn_assumed_wgs84(
            column_name,
            "the exported feature class has an unknown spatial reference",
        )

    column_metadata: dict[str, Any] = {
        "encoding": "WKB",
        "geometry_types": geometry_types,
        "crs": crs,
    }
    bbox = _geometry_bbox(present_geometries)
    if bbox is not None:
        column_metadata["bbox"] = bbox
    return column_metadata


def build_part_geo_metadata(
    geometries: Sequence[Any],
    spatial_reference: Any | None,
    *,
    geometry_column: str = "geometry",
    secondary_geometries: Mapping[str, Sequence[Any]] | None = None,
) -> dict[str, Any]:
    """Build GeoParquet metadata for a single output part.

    Metadata describes only non-null geometries in the part. Unknown spatial
    references remain ``crs: null`` and produce the package's visible WGS 84
    assumption warning for readers of this dataset.

    Args:
        geometries: ArcPy geometries represented by the part's WKB column.
        spatial_reference: CRS of the coordinates, or ``None`` when unknown.
        geometry_column: Name of the primary geometry column.
        secondary_geometries: Optional additional geometry columns and their
            ArcPy geometries. They use the same CRS as the primary column.

    Returns:
        GeoParquet metadata mapping with geometry types and optional bbox.

    Raises:
        ValueError: If a geometry type or known spatial reference is invalid.
        ImportError: If GDAL is unavailable for PROJJSON encoding.
    """
    if secondary_geometries and geometry_column in secondary_geometries:
        raise ValueError(
            "The primary geometry column cannot also be declared as secondary."
        )
    columns = {
        geometry_column: _build_geometry_column_metadata(
            geometries,
            spatial_reference,
            geometry_column,
        )
    }
    for column_name, secondary_column_geometries in (
        secondary_geometries or {}
    ).items():
        if not isinstance(column_name, str) or not column_name:
            raise ValueError(
                "Secondary geometry column names must be non-empty strings."
            )
        columns[column_name] = _build_geometry_column_metadata(
            secondary_column_geometries,
            spatial_reference,
            column_name,
        )

    return {
        "version": GEOPARQUET_VERSION,
        "primary_column": geometry_column,
        "columns": columns,
    }


def _geometry_to_geojson(geometry: Any) -> str | None:
    """Convert an ArcPy geometry to a GeoJSON geometry string through GDAL.

    Args:
        geometry: ArcPy geometry or ``None``.

    Returns:
        Compact GeoJSON geometry string, or ``None`` for null shapes.

    Raises:
        ImportError: If GDAL's OGR module is unavailable.
        ValueError: If GDAL cannot parse the ArcPy WKB.
    """
    if geometry is None:
        return None
    try:
        from osgeo import ogr
    except ModuleNotFoundError as error:
        raise ImportError(
            "GEOJSON export requires GDAL's osgeo.ogr module in the ArcGIS "
            "environment."
        ) from error

    ogr_geometry = ogr.CreateGeometryFromWkb(bytes(geometry.WKB))
    if ogr_geometry is None:
        raise ValueError("GDAL could not parse an ArcPy geometry's WKB.")
    return ogr_geometry.ExportToJson()


def _centroid_xy(geometry: Any) -> tuple[float, float] | None:
    """Return a shape's centroid coordinates, or null coordinates for a null.

    Args:
        geometry: ArcPy geometry or ``None``.

    Returns:
        Centroid X/Y pair, or ``None`` for a null geometry.
    """
    if geometry is None:
        return None
    centroid = centroid_geometry(geometry)
    point = centroid.firstPoint
    return float(point.X), float(point.Y)


def centroid_geometry(geometry: Any) -> Any | None:
    """Return an ArcPy point geometry for a shape's centroid.

    Args:
        geometry: ArcPy geometry or ``None``.

    Returns:
        Centroid point geometry, or ``None`` for a null geometry.
    """
    if geometry is None:
        return None
    centroid = geometry.centroid
    if hasattr(centroid, "WKB"):
        return centroid

    arcpy = _load_arcpy()
    return arcpy.PointGeometry(centroid, geometry.spatialReference)


def batch_to_table(
    rows: Sequence[Sequence[Any]],
    attribute_fields: Sequence[Any],
    *,
    geometry_format: str,
    include_geometry: bool,
    has_shape: bool,
    input_shape_type: str,
    centroid_column: str | None = None,
    h3_module: Any | None = None,
    h3_resolution: int = 9,
) -> pa.Table:
    """Convert one ArcPy cursor batch into a typed Arrow table.

    Cursor rows must contain the selected attributes first and, when geometry
    is included for a feature class, one ``SHAPE@`` value last.

    Args:
        rows: Bounded rows yielded by :func:`iter_feature_batches`.
        attribute_fields: ArcPy field descriptors in output column order.
        geometry_format: Normalized output geometry representation.
        include_geometry: Whether a geometry representation is requested.
        has_shape: Whether the source dataset has a geometry field.
        input_shape_type: ArcPy shape type used by H3 conversion.
        centroid_column: Optional secondary WKB geometry column name.
        h3_module: Loaded optional H3 module for H3 output.
        h3_resolution: H3 resolution used for H3 output.

    Returns:
        Arrow table with selected attributes and the requested geometry data.

    Raises:
        ImportError: If GEOJSON conversion requires unavailable GDAL.
        ValueError: If geometry conversion or Arrow type mapping fails.
    """
    if centroid_column is not None and (
        geometry_format != "GEOPARQUET"
        or not include_geometry
        or not has_shape
    ):
        raise ValueError(
            "centroid_column requires GEOPARQUET output with source geometry."
        )

    columns: dict[str, list[Any]] = {
        field.name: [row[index] for row in rows]
        for index, field in enumerate(attribute_fields)
    }
    schema_fields = [
        pa.field(
            field.name,
            pyarrow_utils.export_dtype_dict.get(field.type, pa.string()),
        )
        for field in attribute_fields
    ]

    if include_geometry and has_shape:
        geometries = [row[len(attribute_fields)] for row in rows]
        if geometry_format == "GEOPARQUET":
            columns["geometry"] = [
                bytes(geometry.WKB) if geometry is not None else None
                for geometry in geometries
            ]
            schema_fields.append(pa.field("geometry", pa.binary()))
            if centroid_column is not None:
                centroids = [
                    centroid_geometry(geometry) for geometry in geometries
                ]
                columns[centroid_column] = [
                    bytes(centroid.WKB) if centroid is not None else None
                    for centroid in centroids
                ]
                schema_fields.append(pa.field(centroid_column, pa.binary()))
        elif geometry_format == "XY":
            centroids = [_centroid_xy(geometry) for geometry in geometries]
            columns["x_lon"] = [
                centroid[0] if centroid is not None else None
                for centroid in centroids
            ]
            columns["y_lat"] = [
                centroid[1] if centroid is not None else None
                for centroid in centroids
            ]
            schema_fields.extend(
                [
                    pa.field("x_lon", pa.float64()),
                    pa.field("y_lat", pa.float64()),
                ]
            )
        elif geometry_format == "GEOJSON":
            columns["geojson"] = [
                _geometry_to_geojson(geometry) for geometry in geometries
            ]
            schema_fields.append(pa.field("geojson", pa.string()))
        elif geometry_format == "H3":
            if h3_module is None:
                raise ValueError("H3 output requires a loaded H3 module.")
            columns["h3_index"] = [
                h3_value_from_geometry(
                    geometry,
                    input_shape_type,
                    h3_module,
                    h3_resolution,
                )
                for geometry in geometries
            ]
            schema_fields.append(pa.field("h3_index", pa.string()))
        else:
            raise ValueError(
                f"Unsupported normalized geometry format: {geometry_format!r}."
            )

    elif centroid_column is not None:
        raise ValueError(
            "centroid_column requires geometry_format='GEOPARQUET' and "
            "geometry."
        )

    schema = pa.schema(schema_fields)
    return pa.Table.from_pydict(columns, schema=schema)


def write_part(
    table: pa.Table,
    output_path: str | Path,
    *,
    partition_columns: Sequence[str],
    part_name: str | None,
    run_token: str,
    sequence: int,
    geometry_format: str,
) -> list[Path]:
    """Write one uniquely named Parquet batch, optionally using Hive folders.

    Args:
        table: Arrow table for one bounded source batch.
        output_path: Dataset directory receiving the part.
        partition_columns: Hive partition fields present in ``table``.
        part_name: Optional sanitized identifying name in each part filename.
        run_token: Unique token shared by parts from one export invocation.
        sequence: Zero-based source-batch number.
        geometry_format: Normalized output geometry mode, or ``NONE`` when
            geometry output is disabled.

    Returns:
        Paths written for this batch, including one per partition group.

    Raises:
        ValueError: If a supplied partition field is absent from the table.
    """
    missing_columns = [
        column
        for column in partition_columns
        if column not in table.column_names
    ]
    if missing_columns:
        raise ValueError(
            "Partition fields are missing from the Arrow table: "
            f"{', '.join(missing_columns)}."
        )

    manifest = {
        "version": 1,
        "schema": [[field.name, str(field.type)] for field in table.schema],
        "partition_columns": list(partition_columns),
        "geometry_format": geometry_format,
    }
    metadata = dict(table.schema.metadata or {})
    metadata[_DATASET_METADATA_KEY] = json.dumps(manifest).encode("utf-8")
    table = table.replace_schema_metadata(metadata)

    output_directory = Path(output_path)
    output_directory.mkdir(parents=True, exist_ok=True)
    base_name = part_filename(part_name, run_token, sequence)
    if not partition_columns:
        part_path = output_directory / base_name
        pq.write_table(
            table,
            part_path,
            compression="snappy",
            flavor="spark_session",
        )
        return [part_path]

    basename_template = f"{base_name[:-8]}-{{i}}.parquet"
    written_paths: list[Path] = []
    pq.write_to_dataset(
        table=table,
        root_path=str(output_directory),
        partition_cols=list(partition_columns),
        basename_template=basename_template,
        compression="snappy",
        file_visitor=lambda written_file: written_paths.append(
            Path(written_file.path)
        ),
    )
    return written_paths


def write_export_batches(
    validation: ExportValidation,
    output_path: str | Path,
    *,
    include_geometry: bool,
    centroid_column: str | None,
    h3_resolution: int,
    part_name: str | None,
) -> None:
    """Stream validated ArcPy rows into Parquet parts under one directory.

    Args:
        validation: Normalized export options and source description.
        output_path: Directory to receive the new parts.
        include_geometry: Whether the requested geometry representation is
            included.
        centroid_column: Optional secondary WKB geometry name.
        h3_resolution: H3 resolution used when H3 output is selected.
        part_name: Optional identifying name for generated part files.

    Raises:
        RuntimeError: If ArcPy reports that export was cancelled.
        ValueError: If a geometry cannot be represented in the requested mode.
        ImportError: If an optional conversion dependency is unavailable.
    """
    arcpy = _load_arcpy()
    description = validation.description
    fields_by_name = {field.name: field for field in description["fields"]}
    attribute_fields = [
        fields_by_name[field_name] for field_name in validation.fields
    ]
    has_shape = description.get("shapeFieldName") is not None
    cursor_fields = list(validation.fields)
    if include_geometry and has_shape:
        cursor_fields.append("SHAPE@")

    source_reference = description.get("spatialReference")
    output_reference = validation.output_spatial_reference or source_reference
    shape_type = (description.get("shapeType") or "").upper()
    output_format = (
        validation.geometry_format
        if include_geometry and has_shape
        else "NONE"
    )
    run_token = new_run_token()
    for sequence, rows in enumerate(
        iter_feature_batches(
            validation.input_path,
            cursor_fields,
            batch_size=validation.batch_size,
            where_clause=validation.where_clause,
            spatial_reference=validation.output_spatial_reference,
        )
    ):
        table = batch_to_table(
            rows,
            attribute_fields,
            geometry_format=validation.geometry_format,
            include_geometry=include_geometry,
            has_shape=has_shape,
            input_shape_type=shape_type,
            centroid_column=centroid_column,
            h3_module=validation.h3_module,
            h3_resolution=h3_resolution,
        )
        if include_geometry and has_shape and output_format == "GEOPARQUET":
            geometries = [row[len(attribute_fields)] for row in rows]
            secondary_geometries = (
                {
                    centroid_column: [
                        centroid_geometry(geometry) for geometry in geometries
                    ]
                }
                if centroid_column is not None
                else None
            )
            geo_metadata = build_part_geo_metadata(
                geometries,
                output_reference,
                secondary_geometries=secondary_geometries,
            )
            table = table.replace_schema_metadata(
                {b"geo": json.dumps(geo_metadata).encode("utf-8")}
            )

        if arcpy.env.isCancelled:
            raise RuntimeError("Feature-class export was cancelled.")
        write_part(
            table,
            output_path,
            partition_columns=validation.partition_columns,
            part_name=part_name,
            run_token=run_token,
            sequence=sequence,
            geometry_format=output_format,
        )

    Path(output_path).mkdir(parents=True, exist_ok=True)
