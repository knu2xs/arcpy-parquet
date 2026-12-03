from __future__ import annotations

__all__ = [
    "create_schema_file",
    "features_to_parquet",
    "parquet_to_features",
]

import importlib.util
import importlib
from pathlib import Path
from typing import Optional, Sequence, Union, Literal

try:
    import arcpy
except ModuleNotFoundError:
    arcpy = None
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .utils import get_logger, pyarrow_utils
from .utils._pyarrow import get_parquet_max_string_lengths
from ._errors import ArcPyUnavailableError, OutputExistsError
from ._export import validate_export_options, write_export_batches
from ._import import (
    create_and_populate_feature_class,
    prepare_import,
    validate_import_options,
)
from ._output import (
    build_export_contract,
    check_append_compatibility,
    inspect_existing_dataset,
    staged_directory,
    staged_feature_class,
)

# set up logging
logger = get_logger(level="DEBUG", logger_name="arcpy_parquet.main")


def _require_arcpy() -> None:
    """Ensure ArcPy-backed public operations have their GIS runtime.

    Raises:
        ArcPyUnavailableError: If ArcPy is unavailable.
    """
    if arcpy is None:
        raise ArcPyUnavailableError(
            "This operation requires ArcPy from a supported, licensed ArcGIS "
            "environment. ArcPy is not installable as a regular pip "
            "dependency."
        )


def create_schema_file(
    input_dataset: Optional[Union[Path, str]] = None,
    output_schema_file: Optional[Union[Path, str]] = None,
    template_feature_class_path: Optional[Union[Path, str]] = None,
) -> Path:
    """Create a CSV schema file suitable for parquet_to_features imports.

    This utility inspects either ArcGIS-native tabular data (feature
    class/table) or a Parquet dataset and writes a schema CSV that can be
    supplied to parquet_to_features through its schema_file parameter.

    For ArcGIS-native data sources, field metadata is taken directly from
    arcpy.ListFields. For Parquet inputs, the function derives ArcPy-compatible
    names and types from the Arrow schema and infers text lengths using
    get_parquet_max_string_lengths.

    !!! note
        The generated schema file is intended to control field creation during
        import. It does not transform source data itself.

    !!! warning
        OID, Geometry, and Raster fields are intentionally excluded from
        schema generation because they are managed separately by ArcGIS.

    ``` python
    schema_csv = create_schema_file(
        input_dataset=r"data/sample/main_fgdb_sample/parquet",
        output_schema_file=r"data/interim/schema/main_fgdb_sample.csv",
    )
    ```

    Args:
        input_dataset: Path to a source dataset. Supported inputs include an
            ArcGIS table/feature class path or a Parquet dataset
            directory/file.
        output_schema_file: Destination CSV path to write. Parent directories
            are created automatically when missing.
        template_feature_class_path: Backward-compatible alias for
            input_dataset. Used when older callers provide a template feature
            class path with the legacy parameter name.

    Returns:
        Path: Path to the written schema CSV.

    Raises:
        ValueError: If output_schema_file is missing.
        ValueError: If neither input_dataset nor template_feature_class_path
            is provided.
        ValueError: If the resolved input path does not exist.
        ValueError: If no writable fields are found when reading an ArcGIS
            dataset.
    """
    _require_arcpy()

    if output_schema_file is None:
        raise ValueError("output_schema_file is required.")

    if input_dataset is None:
        input_dataset = template_feature_class_path

    if input_dataset is None:
        raise ValueError(
            "You must provide input_dataset (or template_feature_class_path)."
        )

    dataset_path = Path(input_dataset)
    schema_path = Path(output_schema_file)
    schema_path.parent.mkdir(parents=True, exist_ok=True)

    # Build schema directly from ArcPy fields for geodatabase inputs.
    if arcpy.Exists(str(dataset_path)):
        try:
            field_rows = []
            for fld in arcpy.ListFields(str(dataset_path)):
                if fld.type in ("OID", "Geometry", "Raster"):
                    continue

                field_type = (
                    "TEXT"
                    if fld.type.lower() == "string"
                    else fld.type.upper()
                )
                field_rows.append(
                    {
                        "field_name": fld.name,
                        "field_type": field_type,
                        "field_length": (
                            fld.length if field_type == "TEXT" else None
                        ),
                        "field_alias": fld.aliasName,
                    }
                )

            if not field_rows:
                raise ValueError(
                    "No writable fields found in input dataset: "
                    f"{dataset_path}"
                )

            pd.DataFrame(field_rows).to_csv(
                schema_path, encoding="utf-8", index=False
            )
            return schema_path
        except RuntimeError:
            # ArcPy may report an unreadable path as an existing dataset.
            # In that case, continue and treat the input as parquet.
            pass

    # Otherwise infer a schema CSV from the Parquet input.
    if not dataset_path.exists():
        raise ValueError(f"Cannot locate input_dataset at {dataset_path}.")

    try:
        parquet_dataset = pq.ParquetDataset(dataset_path)
    except pa.ArrowTypeError as err:
        logger.warning(
            "Encountered ArrowTypeError while loading ParquetDataset with "
            "Hive partitioning: %s. "
            "Falling back to partitioning=None.",
            err,
        )
        parquet_dataset = pq.ParquetDataset(dataset_path, partitioning=None)

    schema_dict = pyarrow_utils.get_schema_dict(parquet_dataset.schema)
    max_lengths = get_parquet_max_string_lengths(parquet_dataset)

    rows = []
    for src_name, props in schema_dict.items():
        pa_type = props.get("type", "string")
        field_type = pyarrow_utils.import_dtype_dict.get(pa_type, "TEXT")
        row = {
            "field_name": props.get("arcpy_name", src_name),
            "field_type": field_type,
            "field_alias": src_name,
            "field_length": None,
        }
        if field_type == "TEXT":
            row["field_length"] = int(max_lengths.get(src_name, 512) or 512)
        rows.append(row)

    pd.DataFrame(rows).to_csv(schema_path, encoding="utf-8", index=False)
    return schema_path


def features_to_parquet(
    input_features: Union[Path, str],
    output_parquet: Union[Path, str],
    *,
    fields: Optional[Sequence[str]] = None,
    where_clause: Optional[str] = None,
    include_geometry: bool = True,
    geometry_format: Literal[
        "GEOPARQUET", "H3", "XY", "GEOJSON", "JSON"
    ] = "GEOPARQUET",
    centroid_column: Optional[str] = None,
    h3_resolution: int = 9,
    output_spatial_reference: Optional[
        Union["arcpy.SpatialReference", int, str]
    ] = None,
    partition_columns: Optional[Union[Sequence[str], str]] = None,
    part_name: Optional[str] = None,
    batch_size: int = 300_000,
    overwrite: bool = False,
) -> Path:
    """Export an ArcGIS feature class or table as a Parquet dataset.

    Conversion options are keyword-only and grouped by purpose. A compatible
    existing dataset is appended to by default; ``overwrite=True`` stages a
    replacement and destructively removes the previous dataset after success.

    Args:
        input_features: Path to an ArcGIS feature class or table.
        output_parquet: Directory for the output Parquet dataset.
        fields: Ordered subset of ordinary attributes; defaults to all
            ordinary attributes excluding geometry and object ID.
        where_clause: Optional ArcPy SQL filter applied to source records.
        include_geometry: Whether to include the selected geometry form.
        geometry_format: GEOPARQUET, XY, GEOJSON/JSON, or optional H3 output.
        centroid_column: Optional name for a secondary GeoParquet WKB centroid.
        h3_resolution: H3 cell resolution from 0 to 15.
        output_spatial_reference: Optional CRS to project output coordinates
            to.
        partition_columns: Optional attribute fields used for Hive
            partitioning.
        part_name: Optional sanitized identifier included in part filenames.
        batch_size: Maximum number of source records buffered per batch.
        overwrite: Whether to replace an existing dataset explicitly.

    Returns:
        Path: Output Parquet dataset directory.

    Raises:
        ArcPyUnavailableError: If ArcPy is unavailable.
        FileNotFoundError: If the input feature class does not exist.
        TypeError: If an option has an invalid type.
        ValueError: If fields, options, or mode combinations are invalid.
        ImportError: If H3 export is requested without the optional dependency.

    !!! warning
        ``overwrite=True`` replaces the existing dataset directory after a
        successful staged export. Do not enable it if the directory contains
        files that should be retained.
    """
    validation = validate_export_options(
        input_features,
        output_parquet,
        fields=fields,
        where_clause=where_clause,
        include_geometry=include_geometry,
        geometry_format=geometry_format,
        centroid_column=centroid_column,
        h3_resolution=h3_resolution,
        output_spatial_reference=output_spatial_reference,
        partition_columns=partition_columns,
        batch_size=batch_size,
        overwrite=overwrite,
    )
    output_path = validation.output_path
    description = validation.description
    fields_by_name = {field.name: field for field in description["fields"]}
    attribute_fields = [
        fields_by_name[field_name] for field_name in validation.fields
    ]
    has_shape = description.get("shapeFieldName") is not None
    source_spatial_reference = description.get("spatialReference")
    output_reference = (
        validation.output_spatial_reference or source_spatial_reference
    )
    shape_type = (description.get("shapeType") or "").upper()
    export_contract = build_export_contract(
        attribute_fields,
        geometry_format=validation.geometry_format,
        include_geometry=include_geometry,
        has_shape=has_shape,
        shape_type=shape_type,
        centroid_column=centroid_column,
        partition_columns=validation.partition_columns,
        spatial_reference=output_reference,
    )
    if not overwrite:
        existing_dataset = inspect_existing_dataset(output_path)
        if existing_dataset is not None:
            check_append_compatibility(existing_dataset, export_contract)

    arcpy.AddMessage("Starting export.")
    arcpy.env.autoCancelling = False
    with staged_directory(output_path, overwrite=overwrite) as working_output:
        write_export_batches(
            validation,
            working_output,
            include_geometry=include_geometry,
            centroid_column=centroid_column,
            h3_resolution=h3_resolution,
            part_name=part_name,
        )
    return output_path


def h3_index_to_geometry(
    h3_index: str, geometry_type: Optional[str] = "polygon"
) -> arcpy.Geometry:
    """
    Create an ``arcpy.Geometry`` object from a hexadecimal H3 index.

    Args:
        h3_index: Single hexadecimal H3 index.
        geometry_type: Type of ``arcpy.Geometry`` desired. Use ``polygon``
            for ``arcpy.Polygon`` or ``point`` for the centroid.

    Returns:
        ``arcpy.Geometry``: Either a polygon delineating the area or a point
        at the centroid, depending on ``geometry_type``.
    """
    _require_arcpy()

    # Import late because H3 is an optional dependency.
    if importlib.util.find_spec("h3") is None:
        raise EnvironmentError(
            "The h3-py package is not available in the current Python "
            "environment. Creating H3 geometries requires h3-py to be "
            "installed in the current environment."
        )
    h3 = importlib.import_module("h3")
    if not (hasattr(h3, "cell_to_latlng") and hasattr(h3, "cell_to_boundary")):
        raise EnvironmentError(
            "h3_index_to_geometry requires h3-py 4.x APIs "
            "(cell_to_latlng and cell_to_boundary)."
        )

    # all coordinates are in WGS84
    sr = arcpy.SpatialReference(4326)

    # ensure geometry type is lowercase for comparisons
    geometry_type = geometry_type.lower()

    # since inner H3 errors are strange, catch at higher level
    try:
        if geometry_type == "point":
            # get the coordinates
            y, x = h3.cell_to_latlng(h3_index)

            # create a point geometry
            geom = arcpy.PointGeometry(arcpy.Point(x, y), spatial_reference=sr)

        elif geometry_type == "poly" or geometry_type == "polygon":
            # Get the coordinate pairs for the H3 cell boundary.
            h3_boundary = h3.cell_to_boundary(h3_index)

            # switch the coordinate order for esri geometry
            h3_boundary = reversed(h3_boundary)

            # Reverse y/x pairs to ArcPy's x/y point order.
            pt_arr = arcpy.Array([arcpy.Point(x, y) for y, x in h3_boundary])

            # add the first point to the end to close the polygon
            pt_arr.append(pt_arr[0])

            # use the array to create the polygon geometry
            geom = arcpy.Polygon(pt_arr, spatial_reference=sr)

        else:
            raise ValueError(
                f'geometry_type must be "point" or "polygon"; received '
                f'"{geometry_type}".'
            )

    except (ValueError, RuntimeError) as error:
        logger.warning(
            'Cannot create geometry for H3 index "%s": %s',
            h3_index,
            error,
        )
        raise ValueError(
            f'Cannot create geometry for H3 index "{h3_index}": {error}'
        ) from error

    return geom


def parquet_to_features(
    parquet_path: Union[Path, str],
    output_feature_class: Union[Path, str],
    *,
    parquet_partitions: Optional[str] = None,
    schema_file: Optional[Union[Path, str]] = None,
    sample_count: Optional[int] = None,
    geometry_format: Literal["GEOPARQUET", "COORDINATES", "H3"] = "GEOPARQUET",
    geometry_column: Optional[str] = None,
    coordinate_columns: Optional[tuple[str, str]] = None,
    h3_column: Optional[str] = None,
    source_spatial_reference: Optional[
        Union["arcpy.SpatialReference", str, int]
    ] = None,
    output_spatial_reference: Optional[
        Union["arcpy.SpatialReference", str, int]
    ] = None,
    transformation: Optional[str] = None,
    batch_size: int = 300_000,
    overwrite: bool = False,
    build_spatial_index: bool = True,
    compact: bool = True,
) -> Path:
    """Convert Parquet or GeoParquet datasets into an ArcGIS feature class.

    This function reads from a Parquet dataset (or specific partition),
    builds a destination feature class schema, then inserts rows in batches
    using an ArcPy insert cursor. It supports three geometry interpretation
    modes:

    - GEOPARQUET: Reads geometry from GeoParquet metadata + primary geometry
      column.
    - COORDINATES: Creates point geometry from user-specified X/Y columns.
    - H3: Creates polygon geometry from an H3 index column.

    !!! note
        Complex Arrow types (arrays/structs) are stringified for import.

    !!! note
        GEOPARQUET mode uses the primary geometry column by default. Select a
        declared secondary geometry with ``geometry_column``.

    !!! warning
        If a schema_file has mismatched field names or insufficient text
        lengths, field creation may still succeed but can truncate values
        depending on geodatabase rules.

    ``` python
    out_fc = parquet_to_features(
        parquet_path=r"data/sample/geoparquet_example",
        output_feature_class=r"data/interim/interim.gdb/geoparquet_example",
        geometry_format="GEOPARQUET",
        build_spatial_index=True,
    )
    ```

    Args:
        parquet_path: Path to a Parquet dataset directory or individual Parquet
            part file.
        output_feature_class: Destination feature class path (typically in a
            file geodatabase).
        schema_file: Optional CSV schema definition used to control field
            aliases, lengths, and types during field creation.
        geometry_format: Geometry interpretation mode: GEOPARQUET,
            COORDINATES, or H3.
        parquet_partitions: Optional hive-style partition selector, for example
            year=2023/month=01.
        geometry_column: Optional declared GeoParquet geometry selection.
        coordinate_columns: Required ``(x, y)`` pair in COORDINATES mode.
        h3_column: Required H3 index field in H3 mode.
        source_spatial_reference: CRS assigned to source coordinates. It
            overrides GeoParquet metadata but does not transform coordinates.
        output_spatial_reference: Optional CRS to transform coordinates into.
        transformation: Optional named ArcGIS geographic transformation.
        sample_count: Optional row limit for partial imports.
        batch_size: Maximum number of Parquet rows processed per batch.
        overwrite: Whether to replace an existing target explicitly.
        build_spatial_index: If True, build a spatial index on the output
            feature class after load.
        compact: If True, compact the destination geodatabase after load.

    Returns:
        Path: Output feature class path.

    Raises:
        ValueError: If geometry_format is unsupported.
        ValueError: If parquet_partitions is invalid or not present.
        ValueError: If required geometry columns are missing or incompatible
            with the selected geometry_format.
        ValueError: If GeoParquet metadata is required but missing/inconsistent
            when geometry_format is GEOPARQUET.
    """
    _require_arcpy()
    validation = validate_import_options(
        parquet_path,
        output_feature_class,
        parquet_partitions=parquet_partitions,
        schema_file=schema_file,
        sample_count=sample_count,
        geometry_format=geometry_format,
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
    output_feature_class = validation.output_path

    if arcpy.Exists(str(output_feature_class)) and not validation.overwrite:
        raise OutputExistsError(
            f"Output feature class already exists: {output_feature_class}. "
            "Pass overwrite=True to replace it."
        )

    arcpy.SetProgressorLabel("Warming up the Flux Capacitor...")
    import_plan = prepare_import(
        validation,
        arcpy=arcpy,
        logger=logger,
        h3_geometry_factory=h3_index_to_geometry,
    )

    with staged_feature_class(
        output_feature_class,
        arcpy=arcpy,
        overwrite=validation.overwrite,
    ) as staged_output:
        added_count = create_and_populate_feature_class(
            staged_output,
            import_plan.geometry_properties,
            import_plan.output_spatial_reference,
            import_plan.target_schema,
            import_plan.scanner,
            import_plan.geometry_builder,
            geometry_cursor=import_plan.geometry_cursor,
            sample_count=validation.sample_count,
            arcpy=arcpy,
            logger=logger,
        )

    # declare success, and track failure if necessary
    success_msg = f"Successfully imported {added_count:,} rows."
    arcpy.SetProgressorLabel(success_msg)
    logger.info(success_msg)

    # build spatial index if requested
    if validation.build_spatial_index:
        arcpy.SetProgressorLabel("Building spatial index.")
        arcpy.management.AddSpatialIndex(str(output_feature_class))
        logger.info("Completed building spatial index.")

    # if compacting, do it
    if validation.compact:
        arcpy.SetProgressorLabel("Compacting data.")
        arcpy.management.Compact(str(output_feature_class.parent))
        logger.info("Successfully compacted data.")

    return output_feature_class
