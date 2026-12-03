"""Parquet dataset output inspection and append compatibility checks."""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from ._crs import spatial_reference_to_projjson
from ._errors import (
    GeoParquetMetadataError,
    IncompatibleDatasetError,
    OutputExistsError,
)
from ._metadata import read_file_geo_metadata
from ._naming import new_run_token
from .utils import pyarrow_utils

_DATASET_METADATA_KEY = b"arcpy_parquet.dataset"


@dataclass(frozen=True)
class DatasetContract:
    """Expected schema and layout for one export invocation.

    Attributes:
        schema: Ordered Arrow field names and types, including partitions.
        partition_columns: Ordered Hive partition fields.
        geometry_format: Geometry representation used by this dataset.
        geo_columns: Geometry declarations without per-part bounds or types.
        allowed_geometry_types: GeoParquet types compatible with source shapes.
    """

    schema: tuple[tuple[str, str], ...]
    partition_columns: tuple[str, ...]
    geometry_format: str
    geo_columns: dict[str, Any] | None
    allowed_geometry_types: dict[str, tuple[str, ...]]


@dataclass(frozen=True)
class ExistingDataset:
    """Footer-derived description of an existing Parquet dataset.

    Attributes:
        path: Dataset root directory.
        parts: Recognized Parquet part files.
        physical_schema: Ordered schema stored in each part footer.
        schema: Full ordered schema from the package manifest when available.
        partition_columns: Ordered Hive partition fields.
        geometry_format: Detected geometry representation.
        geo_columns: Geometry declarations without per-part bounds or types.
        geometry_types: Union of declared geometry types across parts.
    """

    path: Path
    parts: tuple[Path, ...]
    physical_schema: tuple[tuple[str, str], ...]
    schema: tuple[tuple[str, str], ...] | None
    partition_columns: tuple[str, ...]
    geometry_format: str
    geo_columns: dict[str, Any] | None
    geometry_types: dict[str, tuple[str, ...]]


def _partition_columns_for_part(root: Path, part: Path) -> tuple[str, ...]:
    """Extract ordered Hive partition keys from one part's relative path.

    Args:
        root: Dataset directory.
        part: Parquet part file within the dataset.

    Returns:
        Partition keys in path order.

    Raises:
        IncompatibleDatasetError: If a parent directory is not Hive-style.
    """
    columns: list[str] = []
    for component in part.relative_to(root).parts[:-1]:
        if "=" not in component:
            raise IncompatibleDatasetError(
                f"Unrecognized directory content in dataset: {component!r}."
            )
        key, value = component.split("=", 1)
        if not key or not value:
            raise IncompatibleDatasetError(
                f"Invalid Hive partition directory in dataset: {component!r}."
            )
        columns.append(key)
    return tuple(columns)


def _geo_declarations(metadata: dict[str, Any]) -> dict[str, Any]:
    """Remove per-part values that are expected to vary from metadata.

    Args:
        metadata: Validated metadata for one Parquet part.

    Returns:
        Primary column and stable column declarations.
    """
    return {
        "primary_column": metadata["primary_column"],
        "columns": {
            name: {
                key: value
                for key, value in column.items()
                if key not in {"bbox", "geometry_types"}
            }
            for name, column in metadata["columns"].items()
        },
    }


def _geometry_format_from_schema(
    schema_names: Sequence[str], has_geo_metadata: bool
) -> str:
    """Identify the supported geometry mode from schema fields and metadata.

    Args:
        schema_names: Physical Parquet field names.
        has_geo_metadata: Whether a valid GeoParquet declaration exists.

    Returns:
        GEOPARQUET, XY, GEOJSON, H3, or NONE.
    """
    if has_geo_metadata:
        return "GEOPARQUET"
    names = set(schema_names)
    if {"x_lon", "y_lat"}.issubset(names):
        return "XY"
    if "geojson" in names:
        return "GEOJSON"
    if "h3_index" in names:
        return "H3"
    return "NONE"


def inspect_existing_dataset(
    output_path: str | Path,
) -> ExistingDataset | None:
    """Inspect an existing Parquet dataset using directory names and footers.

    Only ``.parquet`` files and Hive-style partition directories are
    recognized. Data pages are not read.

    Args:
        output_path: Candidate output directory.

    Returns:
        Dataset description, or ``None`` for a missing or empty directory.

    Raises:
        IncompatibleDatasetError: If the directory contains unrecognized
            content, invalid Parquet files, inconsistent schemas, or malformed
            GeoParquet declarations.
        NotADirectoryError: If the output path exists but is not a directory.
    """
    root = Path(output_path)
    if not root.exists():
        return None
    if not root.is_dir():
        raise IncompatibleDatasetError(
            f"Existing output is not a dataset directory: {root}"
        )

    files = [path for path in root.rglob("*") if path.is_file()]
    if not files:
        directories = [path for path in root.rglob("*") if path.is_dir()]
        if directories:
            raise IncompatibleDatasetError(
                f"Unrecognized directory content in dataset: {directories[0]}."
            )
        return None

    unrecognized = [
        path for path in files if path.suffix.lower() != ".parquet"
    ]
    if unrecognized:
        raise IncompatibleDatasetError(
            f"Unrecognized file in output dataset: {unrecognized[0]}."
        )
    parts = tuple(sorted(files))

    first_schema: tuple[tuple[str, str], ...] | None = None
    full_schema: tuple[tuple[str, str], ...] | None = None
    manifest_partitions: tuple[str, ...] | None = None
    manifest_format: str | None = None
    has_manifest: bool | None = None
    partition_columns: tuple[str, ...] | None = None
    geo_declarations: dict[str, Any] | None = None
    geometry_types: dict[str, set[str]] = {}
    has_geo_metadata: bool | None = None

    for part in parts:
        try:
            schema = pq.read_schema(part)
        except (pa.ArrowException, OSError) as error:
            raise IncompatibleDatasetError(
                f"Could not inspect Parquet footer {part}: {error}"
            ) from error
        physical = tuple((field.name, str(field.type)) for field in schema)
        if first_schema is None:
            first_schema = physical
        elif physical != first_schema:
            raise IncompatibleDatasetError(
                f"Parquet part schemas differ within dataset: {part}."
            )

        current_partitions = _partition_columns_for_part(root, part)
        if partition_columns is None:
            partition_columns = current_partitions
        elif current_partitions != partition_columns:
            raise IncompatibleDatasetError(
                f"Hive partition layouts differ within dataset: {part}."
            )

        footer_metadata = schema.metadata or {}
        raw_manifest = footer_metadata.get(_DATASET_METADATA_KEY)
        current_has_manifest = raw_manifest is not None
        if has_manifest is None:
            has_manifest = current_has_manifest
        elif current_has_manifest != has_manifest:
            raise IncompatibleDatasetError(
                "Dataset contract metadata is inconsistent across parts: "
                f"{part}."
            )
        if raw_manifest is not None:
            try:
                manifest = json.loads(raw_manifest.decode("utf-8"))
                current_schema = tuple(
                    (item[0], item[1]) for item in manifest["schema"]
                )
                current_manifest_partitions = tuple(
                    manifest["partition_columns"]
                )
                current_format = manifest["geometry_format"]
            except (
                UnicodeDecodeError,
                json.JSONDecodeError,
                KeyError,
                TypeError,
                IndexError,
            ) as error:
                raise IncompatibleDatasetError(
                    "Malformed arcpy-parquet footer metadata in "
                    f"{part}: {error}"
                ) from error
            if full_schema is None:
                full_schema = current_schema
                manifest_partitions = current_manifest_partitions
                manifest_format = current_format
            elif (
                current_schema != full_schema
                or current_manifest_partitions != manifest_partitions
                or current_format != manifest_format
            ):
                raise IncompatibleDatasetError(
                    f"Dataset contract metadata differs between parts: {part}."
                )
        has_geo = b"geo" in footer_metadata
        if has_geo_metadata is None:
            has_geo_metadata = has_geo
        elif has_geo != has_geo_metadata:
            raise IncompatibleDatasetError(
                f"GeoParquet metadata is inconsistent across parts: {part}."
            )
        if has_geo:
            try:
                metadata = read_file_geo_metadata(part)
            except (GeoParquetMetadataError, FileNotFoundError) as error:
                raise IncompatibleDatasetError(str(error)) from error
            current_declarations = _geo_declarations(metadata)
            if geo_declarations is None:
                geo_declarations = current_declarations
            elif current_declarations != geo_declarations:
                raise IncompatibleDatasetError(
                    "GeoParquet geometry declarations differ between "
                    f"parts: {part}."
                )
            for name, column_metadata in metadata["columns"].items():
                geometry_types.setdefault(name, set()).update(
                    column_metadata.get("geometry_types", [])
                )

    if full_schema is not None and manifest_partitions != partition_columns:
        raise IncompatibleDatasetError(
            "Dataset contract partition fields do not match its Hive "
            "directory layout."
        )
    schema_names = [name for name, _ in first_schema or ()]
    geometry_format = manifest_format or _geometry_format_from_schema(
        schema_names,
        bool(has_geo_metadata),
    )
    if geometry_format == "GEOPARQUET" and not has_geo_metadata:
        raise IncompatibleDatasetError(
            "GeoParquet format was declared without GeoParquet metadata."
        )

    return ExistingDataset(
        path=root,
        parts=parts,
        physical_schema=first_schema or (),
        schema=full_schema,
        partition_columns=partition_columns or (),
        geometry_format=geometry_format,
        geo_columns=geo_declarations,
        geometry_types={
            name: tuple(sorted(types))
            for name, types in geometry_types.items()
        },
    )


@contextmanager
def staged_directory(
    output_path: str | Path,
    *,
    overwrite: bool,
) -> Iterator[Path]:
    """Yield a dataset write path and atomically replace output when requested.

    With overwrite disabled, the caller writes directly to the target after
    performing its append-compatibility check. With overwrite enabled, this
    context writes to a sibling staging directory and swaps it into place only
    after the caller completes successfully.

    Args:
        output_path: Final dataset directory.
        overwrite: Whether to stage and replace an existing dataset.

    Yields:
        Directory the caller should write the completed dataset to.

    Raises:
        IncompatibleDatasetError: If an existing target contains unrecognized
            content or is not a valid dataset directory.
        OSError: If the staging or rename operations fail.
        ValueError: If the requested output path is a filesystem root.
    """
    target = Path(output_path)
    if not overwrite:
        yield target
        return
    if target == target.parent or not target.name:
        raise ValueError(
            "A filesystem root cannot be used as a dataset output."
        )

    target.parent.mkdir(parents=True, exist_ok=True)
    inspect_existing_dataset(target)
    token = new_run_token()
    staging = target.parent / f".{target.name}.staging-{token}"
    backup = target.parent / f".{target.name}.backup-{token}"
    if staging.exists() or backup.exists():
        raise FileExistsError(
            f"Staging or backup path already exists for output {target}."
        )
    staging.mkdir()

    try:
        yield staging
        if target.exists():
            inspect_existing_dataset(target)
            target.rename(backup)
        try:
            staging.rename(target)
        except OSError:
            if backup.exists():
                try:
                    backup.rename(target)
                except OSError as restore_error:
                    raise RuntimeError(
                        "Could not install staged output or restore the "
                        f"previous dataset; the backup remains at {backup}."
                    ) from restore_error
            raise
        if backup.exists():
            try:
                shutil.rmtree(backup)
            except OSError as error:
                raise OSError(
                    f"New dataset installed at {target}, but the old dataset "
                    f"could not be removed from {backup}: {error}"
                ) from error
    except BaseException:
        if staging.exists():
            shutil.rmtree(staging)
        raise


@contextmanager
def staged_feature_class(
    output_path: str | Path,
    *,
    arcpy: Any,
    overwrite: bool,
) -> Iterator[Path]:
    """Build a feature class beside its target and install it after success.

    The staging and backup feature classes are created in the target workspace
    so ArcGIS can rename them without copying data between workspaces.

    Args:
        output_path: Final feature class path.
        arcpy: ArcPy module from the active licensed environment.
        overwrite: Whether an existing target may be replaced.

    Yields:
        Temporary feature class path for the caller to populate.

    Raises:
        OutputExistsError: If the target exists and overwrite is disabled.
        RuntimeError: If installing the staged class fails and restoration also
            fails.
        OSError: If the old feature class cannot be removed after replacement.
    """
    target = Path(output_path)
    if arcpy.Exists(str(target)) and not overwrite:
        raise OutputExistsError(
            f"Output feature class already exists: {target}. "
            "Pass overwrite=True to replace it."
        )

    token = new_run_token()
    staging = target.parent / f"arcpy_parquet_stage_{token[:16]}"
    backup = target.parent / f"arcpy_parquet_backup_{token[:16]}"
    if arcpy.Exists(str(staging)) or arcpy.Exists(str(backup)):
        raise FileExistsError(
            f"Staging or backup feature class already exists for {target}."
        )

    try:
        yield staging
        if not arcpy.Exists(str(staging)):
            raise RuntimeError(
                f"The staged feature class was not created: {staging}"
            )

        if arcpy.Exists(str(target)):
            if not overwrite:
                raise OutputExistsError(
                    f"Output feature class appeared during import: {target}."
                )
            arcpy.management.Rename(str(target), str(backup))

        try:
            arcpy.management.Rename(str(staging), str(target))
        except Exception:
            if arcpy.Exists(str(backup)):
                try:
                    arcpy.management.Rename(str(backup), str(target))
                except Exception as restore_error:
                    raise RuntimeError(
                        "Could not install staged feature class or restore "
                        "the previous target; the backup remains at "
                        f"{backup}."
                    ) from restore_error
            raise

        if arcpy.Exists(str(backup)):
            try:
                arcpy.management.Delete(str(backup))
            except Exception as error:
                raise OSError(
                    f"New feature class installed at {target}, but the old "
                    "feature class could not be removed from "
                    f"{backup}: {error}"
                ) from error
    except BaseException:
        if arcpy.Exists(str(staging)):
            arcpy.management.Delete(str(staging))
        if arcpy.Exists(str(backup)) and not arcpy.Exists(str(target)):
            arcpy.management.Rename(str(backup), str(target))
        raise


def build_export_contract(
    attribute_fields: Sequence[Any],
    *,
    geometry_format: str,
    include_geometry: bool,
    has_shape: bool,
    shape_type: str,
    centroid_column: str | None,
    partition_columns: Sequence[str],
    spatial_reference: Any | None,
) -> DatasetContract:
    """Build the expected full schema and geometry declaration for append.

    Args:
        attribute_fields: Selected ArcPy field descriptors.
        geometry_format: Normalized output geometry mode.
        include_geometry: Whether a geometry output is requested.
        has_shape: Whether the source is a feature class.
        shape_type: ArcPy shape type.
        centroid_column: Optional secondary WKB geometry name.
        partition_columns: Ordered Hive partition fields.
        spatial_reference: CRS of the output coordinates.

    Returns:
        A footer-comparable dataset contract.
    """
    schema_fields = [
        pa.field(
            field.name,
            pyarrow_utils.export_dtype_dict.get(field.type, pa.string()),
        )
        for field in attribute_fields
    ]
    geometry_mode = (
        geometry_format if include_geometry and has_shape else "NONE"
    )
    geo_columns: dict[str, Any] | None = None
    allowed_types: dict[str, tuple[str, ...]] = {}
    if geometry_mode == "GEOPARQUET":
        schema_fields.append(pa.field("geometry", pa.binary()))
        if centroid_column is not None:
            schema_fields.append(pa.field(centroid_column, pa.binary()))

        crs_reference = spatial_reference
        if (
            crs_reference is not None
            and getattr(crs_reference, "factoryCode", None) == 0
            and (
                not str(getattr(crs_reference, "name", "")).strip()
                or str(getattr(crs_reference, "name", "")).casefold()
                == "unknown"
            )
        ):
            crs_reference = None
        crs = spatial_reference_to_projjson(crs_reference)
        geo_columns = {
            "primary_column": "geometry",
            "columns": {
                "geometry": {"encoding": "WKB", "crs": crs},
            },
        }
        shape_types = {
            "POINT": ("Point",),
            "MULTIPOINT": ("MultiPoint",),
            "POLYLINE": ("LineString", "MultiLineString"),
            "POLYGON": ("Polygon", "MultiPolygon"),
        }.get(shape_type, ())
        allowed_types["geometry"] = shape_types
        if centroid_column is not None:
            geo_columns["columns"][centroid_column] = {
                "encoding": "WKB",
                "crs": crs,
            }
            allowed_types[centroid_column] = ("Point",)
    elif geometry_mode == "XY":
        schema_fields.extend(
            [pa.field("x_lon", pa.float64()), pa.field("y_lat", pa.float64())]
        )
    elif geometry_mode == "GEOJSON":
        schema_fields.append(pa.field("geojson", pa.string()))
    elif geometry_mode == "H3":
        schema_fields.append(pa.field("h3_index", pa.string()))

    return DatasetContract(
        schema=tuple((field.name, str(field.type)) for field in schema_fields),
        partition_columns=tuple(partition_columns),
        geometry_format=geometry_mode,
        geo_columns=geo_columns,
        allowed_geometry_types=allowed_types,
    )


def check_append_compatibility(
    existing: ExistingDataset,
    expected: DatasetContract,
) -> None:
    """Reject appends that would mix incompatible schemas or geometry metadata.

    Args:
        existing: Existing dataset description from footer inspection.
        expected: Contract derived from the requested export.

    Raises:
        IncompatibleDatasetError: If any schema, partition, format, or geometry
            declaration would conflict with the existing dataset.
    """
    if existing.schema is not None:
        existing_schema = existing.schema
    else:
        existing_schema = tuple(
            field
            for field in expected.schema
            if field[0] not in existing.partition_columns
        )
        if existing_schema != existing.physical_schema:
            raise IncompatibleDatasetError(
                "Existing Parquet field names or types are incompatible with "
                "the requested export."
            )

    if existing.schema is not None and existing_schema != expected.schema:
        raise IncompatibleDatasetError(
            "Existing Parquet field names or types are incompatible with "
            "the requested export."
        )
    if existing.partition_columns != expected.partition_columns:
        raise IncompatibleDatasetError(
            "Existing Hive partition fields are incompatible with the "
            "requested export."
        )
    if existing.geometry_format != expected.geometry_format:
        raise IncompatibleDatasetError(
            "Existing geometry format is incompatible with the requested "
            "export."
        )

    if existing.geo_columns != expected.geo_columns:
        raise IncompatibleDatasetError(
            "Existing GeoParquet geometry declarations or CRS are "
            "incompatible "
            "with the requested export."
        )
    for column_name, types in existing.geometry_types.items():
        allowed = expected.allowed_geometry_types.get(column_name)
        if allowed is not None and not set(types).issubset(allowed):
            raise IncompatibleDatasetError(
                f"Existing geometry types for {column_name!r} are "
                "incompatible "
                "with the requested export."
            )
