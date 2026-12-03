# geoparquet-import Specification

## Purpose

Extends `parquet_to_features` so that GeoParquet files and datasets (the default `geometry_format="GEOPARQUET"`) import into ArcGIS feature classes. The import uses an explicitly selected declared geometry, makes every WGS 84 assumption visible, preserves attributes and partition values, and does not load the complete dataset into memory.

## Requirements

### Requirement: Import files and dataset directories through the existing function
`parquet_to_features` SHALL accept either one GeoParquet file or a dataset directory, including Hive-partitioned datasets. A missing path, or a directory without Parquet parts, SHALL produce an explicit error before the output target is changed.

#### Scenario: Single-file input
- **WHEN** a single GeoParquet file is supplied
- **THEN** its features are imported into the requested feature class

#### Scenario: Dataset input
- **WHEN** a GeoParquet directory contains multiple parts and Hive partitions
- **THEN** features from all selected parts are imported, with their partition values

#### Scenario: Missing or empty input
- **WHEN** the input path is missing, or a directory contains no Parquet parts
- **THEN** the call reports the invalid input and does not change the target

### Requirement: Order import parameters logically
The input path and the output feature class SHALL be the only positional parameters of `parquet_to_features`. All other options SHALL be keyword-only, in this order:

1. what to read: `parquet_partitions`, `schema_file`, `sample_count`;
2. geometry: `geometry_format`, `geometry_column`, `coordinate_columns`, `h3_column`;
3. CRS: `source_spatial_reference`, `output_spatial_reference`, `transformation`;
4. execution: `batch_size`;
5. output: `overwrite`, `build_spatial_index`, `compact`.

#### Scenario: Removed keyword
- **WHEN** a caller passes the removed `spatial_reference` keyword
- **THEN** the call raises `TypeError` and does not change the target

### Requirement: Select a declared geometry column
In GEOPARQUET mode, the import SHALL use the primary geometry column declared in the metadata by default. A caller SHALL be able to name another declared geometry column with `geometry_column`. A name that is undeclared, absent from the data schema, or not a single string SHALL cause the call to fail without falling back to another column.

#### Scenario: Default primary geometry
- **WHEN** the caller does not select a geometry column
- **THEN** features are built from the primary column declared in the GeoParquet metadata

#### Scenario: Explicit secondary geometry
- **WHEN** the caller selects another geometry column declared in the metadata
- **THEN** features are built from that column

#### Scenario: Invalid selection
- **WHEN** the requested geometry column is undeclared, absent from the data schema, or not a single string
- **THEN** the call reports the declared geometry columns and does not create or change the target

### Requirement: Derive geometry properties from the selected column
The import SHALL take the output geometry type and the source CRS from the metadata of the selected geometry column, not from any other column. No declared geometry column SHALL be imported as an ordinary attribute.

#### Scenario: Secondary column has a different type and CRS
- **WHEN** the primary and the selected secondary geometry columns declare different geometry types or CRS values
- **THEN** the output feature class uses the selected column's geometry type and CRS

#### Scenario: Geometry columns are not attributes
- **WHEN** a dataset declares multiple geometry columns
- **THEN** none of them is added as an ordinary feature class field

### Requirement: Validate geometry metadata
Before modifying the output target, the import SHALL report:
- missing or malformed GeoParquet metadata,
- an invalid primary column declaration,
- an unsupported encoding,
- geometry column declarations that disagree across parts.

#### Scenario: Missing metadata
- **WHEN** a Parquet input in GEOPARQUET mode has no GeoParquet metadata
- **THEN** the import fails with an explicit metadata error

#### Scenario: Malformed metadata
- **WHEN** the GeoParquet metadata is invalid JSON or references a missing geometry column
- **THEN** the import fails with an explicit metadata error naming the problem

#### Scenario: Inconsistent dataset metadata
- **WHEN** dataset parts disagree about the primary geometry, the declared columns, the encoding or the CRS
- **THEN** the import reports the inconsistent part and leaves the target unchanged

### Requirement: Resolve the source CRS, assuming WGS 84 visibly
The import SHALL resolve the selected column's source CRS in this order: an explicit `source_spatial_reference`, which assigns meaning without changing coordinates; then the column's `crs` metadata, by identifier and then by PROJJSON definition; otherwise WGS 84 (OGC:CRS84). WGS 84 SHALL be assumed when `crs` is absent, `null`, or unresolvable.

#### Scenario: CRS from metadata
- **WHEN** the selected geometry column declares a resolvable CRS and no source override is given
- **THEN** the coordinates are unchanged, the feature class uses that CRS, and no assumption warning is issued

#### Scenario: CRS member absent
- **WHEN** the selected geometry column's metadata omits `crs`
- **THEN** the coordinates are interpreted as WGS 84, and a `CrsAssumptionWarning` is emitted and logged

#### Scenario: CRS is null
- **WHEN** the selected geometry column's metadata has `crs: null` and no source override is given
- **THEN** the coordinates are interpreted as WGS 84, and a `CrsAssumptionWarning` is emitted and logged

#### Scenario: CRS cannot be resolved
- **WHEN** the selected geometry column's `crs` has no usable identifier and its definition cannot be resolved
- **THEN** the coordinates are interpreted as WGS 84, and a `CrsAssumptionWarning` naming the unresolved definition is emitted and logged

#### Scenario: Source CRS override
- **WHEN** the caller provides `source_spatial_reference`
- **THEN** it overrides the metadata, the coordinates are not changed, and no assumption warning is issued

### Requirement: Warn and log every WGS 84 assumption
Every time WGS 84 is assumed, the package SHALL emit a `CrsAssumptionWarning` (a `UserWarning` subclass) through Python `warnings` and SHALL log a WARNING-level message through the package logger, which reaches ArcGIS geoprocessing messages when ArcPy is active. Both messages SHALL name the column and the reason. No warning SHALL be issued when the CRS is resolved or overridden.

#### Scenario: Warning and log emitted together
- **WHEN** an import assumes WGS 84 for the selected geometry column
- **THEN** exactly one `CrsAssumptionWarning` and one WARNING log record, each naming the column and reason, are produced

#### Scenario: Resolved CRS is silent
- **WHEN** the CRS is resolved from metadata or supplied by the caller
- **THEN** no `CrsAssumptionWarning` is emitted

### Requirement: Transform only on an explicit output CRS
The import SHALL transform coordinates only when `output_spatial_reference` is supplied and differs from the resolved source CRS. It SHALL then label the feature class with the output CRS. When a datum change requires it, the caller's named `transformation` SHALL be applied. Without `output_spatial_reference`, the feature class SHALL use the resolved source CRS and the coordinates SHALL be unchanged. Coordinates SHALL never be relabelled with a CRS different from the one they are actually in.

#### Scenario: Output CRS transformation
- **WHEN** the caller provides an output CRS that differs from the resolved source CRS
- **THEN** the coordinates are transformed to the output CRS, and the feature class is labelled with it

#### Scenario: Source and output both provided
- **WHEN** a source override and a different output CRS are both provided
- **THEN** the source override defines the input coordinates, and the output CRS defines the transformed result

#### Scenario: Assumed source with an output CRS
- **WHEN** the source CRS is assumed to be WGS 84 and an output CRS is provided
- **THEN** the assumption warning is issued, and the coordinates are transformed from WGS 84 to the output CRS

#### Scenario: Invalid CRS argument
- **WHEN** `source_spatial_reference`, `output_spatial_reference` or `transformation` cannot be resolved
- **THEN** the call fails before changing the target

### Requirement: Preserve supported attributes and partition values
The import SHALL preserve supported attribute values, null values and Hive partition attributes. It SHALL report an attribute type it does not support, rather than silently converting it to another type.

#### Scenario: Attribute values and nulls
- **WHEN** a dataset contains supported scalar attributes and null values
- **THEN** the imported fields keep the supported values and the nulls

#### Scenario: Partition values
- **WHEN** rows are read from Hive-style partition directories
- **THEN** each partition key and its value are present on the corresponding output features

### Requirement: Read and insert bounded batches
The import SHALL read the needed columns through a Parquet dataset scanner and SHALL insert each batch of at most `batch_size` records before reading the next. It SHALL NOT load the complete dataset into memory. Any pass that is needed to size text fields SHALL also run in bounded batches. A `batch_size` that is not a positive integer SHALL be rejected before the target changes.

#### Scenario: Dataset exceeds batch size
- **WHEN** the dataset contains more rows than the batch size
- **THEN** every row is imported through bounded batches

#### Scenario: Batch size independence
- **WHEN** the same dataset is imported with a batch size of 1, an intermediate size, and a size larger than the dataset
- **THEN** the imported features are identical

#### Scenario: Invalid batch size
- **WHEN** the batch size is not a positive integer
- **THEN** the call reports the invalid option and leaves the target unchanged

### Requirement: Preserve an existing target by default
With `overwrite=False` (the default), the import SHALL fail without deleting or modifying an existing target feature class. This SHALL hold regardless of ArcPy's global `overwriteOutput` setting.

#### Scenario: Existing target without overwrite
- **WHEN** the target already exists and overwrite is not enabled, even if `arcpy.env.overwriteOutput` is `True`
- **THEN** the call fails, and the existing feature class and its data are unchanged

### Requirement: Replace a target only on explicit overwrite
With `overwrite=True`, the import SHALL first build the result in a staging feature class in the same workspace. Only after the import succeeds SHALL it replace the target. The documentation SHALL state that the replacement is destructive. A validation or insertion failure SHALL leave the existing target unchanged and SHALL remove the staging output.

#### Scenario: Explicit overwrite
- **WHEN** a valid import is requested with overwrite enabled
- **THEN** the old target is replaced by the imported feature class

#### Scenario: Invalid input with overwrite
- **WHEN** overwrite is enabled but the input metadata or the geometry selection is invalid
- **THEN** the call fails, and the old target is unchanged

#### Scenario: Insert failure with overwrite
- **WHEN** overwrite is enabled and inserting rows fails partway through
- **THEN** the old target is unchanged, the staging feature class is removed, and the error reports the failing row position
