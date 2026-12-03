# geoparquet-export Specification

## Purpose

Extends `features_to_parquet` so that its GeoParquet output (the default format) supports field selection, filtering, projection, bounded batches, partitions, secondary centroid geometry, part naming, and explicit handling of any existing output.

## Requirements

### Requirement: Export feature classes as GeoParquet through the existing function
`features_to_parquet` SHALL accept an ArcGIS feature class and, with the default `geometry_format="GEOPARQUET"`, write a directory of GeoParquet part files. Each part SHALL contain valid GeoParquet metadata for its geometry columns.

#### Scenario: Export to a new directory
- **WHEN** a feature class is exported to a new output directory with default options
- **THEN** the directory contains GeoParquet part files with valid metadata and all rows

#### Scenario: Invalid source
- **WHEN** the input does not exist or is not a feature class
- **THEN** the call fails with a clear error before writing any part file

### Requirement: Order export parameters logically
The input feature class and the output directory SHALL be the only positional parameters of `features_to_parquet`. All other options SHALL be keyword-only, in this order:

1. what to read: `fields`, `where_clause`;
2. geometry: `include_geometry`, `geometry_format`, `centroid_column`, `h3_resolution`;
3. CRS: `output_spatial_reference`;
4. output organisation: `partition_columns`, `part_name`, `batch_size`;
5. existing output: `overwrite`.

#### Scenario: Extra positional argument
- **WHEN** a caller passes an option positionally after the output path
- **THEN** the call raises `TypeError` and writes nothing

### Requirement: Select exported attributes
The export SHALL accept an optional ordered `fields` selection. With no selection, it SHALL export all ordinary attribute fields and SHALL exclude the geometry and object ID fields. A field that does not exist, or that is not an exportable attribute, SHALL cause the call to fail before writing.

#### Scenario: Default field selection
- **WHEN** a feature class has ordinary attributes, a shape field and an object ID, and `fields` is omitted
- **THEN** the export contains the ordinary attributes and omits the shape and object ID fields

#### Scenario: Explicit subset
- **WHEN** the caller selects a subset of valid attribute fields
- **THEN** only those fields are exported, in the requested order

#### Scenario: Invalid field
- **WHEN** a selected field does not exist or is not an exportable attribute
- **THEN** the call fails and no part file is written

### Requirement: Filter source rows
The export SHALL accept an ArcPy SQL `where_clause` and SHALL write only the rows that match it.

#### Scenario: Filtered export
- **WHEN** the caller supplies a valid where clause
- **THEN** the dataset contains only the matching source rows

#### Scenario: No matching rows
- **WHEN** a valid where clause matches no rows
- **THEN** the call completes without writing data parts and reports that zero rows were exported

#### Scenario: Invalid where clause
- **WHEN** the caller supplies an invalid where clause
- **THEN** the call reports the invalid clause and writes no part file

### Requirement: Project output geometry
The export SHALL accept an optional `output_spatial_reference` and project all written geometry to it. Without one, the export SHALL keep the source coordinates and CRS. Every written geometry column SHALL record the CRS of its coordinates.

#### Scenario: Requested projection
- **WHEN** the caller requests an output spatial reference that differs from the source
- **THEN** the stored coordinates are projected, and the metadata of every geometry column describes the output spatial reference

#### Scenario: Source spatial reference retained
- **WHEN** the caller omits the output spatial reference
- **THEN** coordinates stay in the source spatial reference, and the metadata identifies that CRS

#### Scenario: Unknown source spatial reference
- **WHEN** the source spatial reference is unknown and no output spatial reference is requested
- **THEN** the geometry metadata records `crs: null`, and a `CrsAssumptionWarning` is emitted and logged stating that readers of this package will interpret the coordinates as WGS 84

### Requirement: Write Hive-partitioned datasets
The export SHALL support partitioning by the attributes named in `partition_columns`, using Hive-style `field=value` directory names. Partition values SHALL remain available as attributes when the dataset is read.

#### Scenario: Partitioned export
- **WHEN** the caller selects one or more partition fields
- **THEN** parts are written under the matching Hive-style directories, and readers recover each row's partition values

#### Scenario: Invalid partition field
- **WHEN** a selected partition field does not exist in the source
- **THEN** the call fails before writing any part file

### Requirement: Bound export memory by batch size
The export SHALL hold no more than `batch_size` records in its in-memory batch at a time. It SHALL decide when to flush from the rows actually read, not from a count of all rows in the source, and SHALL always write the final partial batch. A `batch_size` that is not a positive integer SHALL be rejected before writing.

#### Scenario: Multiple batches
- **WHEN** the number of matching rows exceeds the batch size
- **THEN** all matching rows are written across multiple parts without loading the complete dataset into memory

#### Scenario: Final partial batch
- **WHEN** the last batch holds fewer rows than the batch size, including after filtering
- **THEN** those remaining rows are written

#### Scenario: Invalid batch size
- **WHEN** `batch_size` is zero, negative or not an integer
- **THEN** the call fails before writing

### Requirement: Include secondary centroid geometry
When `centroid_column` is set, the export SHALL write a secondary WKB geometry column with that name, containing each feature's centroid. The original geometry SHALL remain the primary geometry column. `centroid_column` SHALL be rejected when the geometry format is not GEOPARQUET, when geometry is excluded, or when the name collides with an exported field or with the primary geometry column.

#### Scenario: Centroid geometry requested
- **WHEN** `centroid_column` is set for a feature class
- **THEN** each non-null source geometry has a centroid in the secondary WKB column, each null geometry has a null centroid, and the original geometry stays primary

#### Scenario: Both geometry columns declared
- **WHEN** centroid output is enabled
- **THEN** valid GeoParquet metadata declares both the primary and the centroid column, each with its own geometry types, CRS and per-part bounding box, and the original geometry is declared primary

#### Scenario: No centroid requested
- **WHEN** `centroid_column` is omitted
- **THEN** only the original geometry column is written and declared

#### Scenario: Centroid with an incompatible option
- **WHEN** `centroid_column` is combined with a non-GEOPARQUET format, with `include_geometry=False`, or with a colliding name
- **THEN** the call fails before writing

### Requirement: Record accurate per-part geometry metadata
For every geometry column, each part's GeoParquet metadata SHALL declare the geometry types actually encoded in that part, including multipart types, and a bounding box computed only from that part's non-null geometries. A part with no non-null geometries SHALL NOT claim a bounding box.

#### Scenario: Multipart batched output
- **WHEN** a multipart geometry dataset is exported across several parts
- **THEN** each part declares matching geometry types and a bounding box limited to that part

#### Scenario: All geometries null in a part
- **WHEN** a part holds only null geometries
- **THEN** its metadata omits the bounding box

### Requirement: Name output parts
The export SHALL accept an optional `part_name`. It SHALL include a filesystem-safe form of that name in the generated part filenames and SHALL keep the filenames unique across runs.

#### Scenario: Named parts
- **WHEN** the caller provides `part_name`
- **THEN** the generated part filenames contain the sanitised name

#### Scenario: Repeated export name
- **WHEN** repeated exports into one dataset use the same `part_name`
- **THEN** the new parts have unique filenames and do not replace existing parts

### Requirement: Append only to compatible datasets
With `overwrite=False` (the default), the export SHALL leave existing files untouched. It SHALL append uniquely named parts only when the existing output is a compatible dataset: same attribute names and types, partition fields, geometry format, geometry column declarations and CRS. It SHALL reject incompatible or unrelated output before writing.

#### Scenario: Compatible append
- **WHEN** the output already contains a compatible dataset and overwrite is disabled
- **THEN** every existing file is unchanged and the new rows are added as uniquely named parts

#### Scenario: Incompatible append
- **WHEN** the existing dataset's schema, partitioning, geometry declarations or CRS do not match the new export
- **THEN** the call reports the specific incompatibility and leaves every existing file unchanged

#### Scenario: Unrelated directory content
- **WHEN** the output directory exists and contains files that are not part of a recognised Parquet dataset
- **THEN** the call fails without modifying those files

### Requirement: Explicit destructive overwrite
Overwrite SHALL be disabled by default. With `overwrite=True`, the export SHALL write the new dataset to a staging location. Only after every part succeeds SHALL it replace the existing dataset content. It SHALL never remove files outside the recognised dataset. The documentation SHALL state that overwrite permanently removes the previous dataset.

#### Scenario: Default preserves output
- **WHEN** output already exists and overwrite is not enabled
- **THEN** no existing file is removed or replaced

#### Scenario: Explicit overwrite
- **WHEN** overwrite is enabled for an existing dataset
- **THEN** after a successful export, the output contains only the new dataset

#### Scenario: Failure during overwrite
- **WHEN** an export with overwrite enabled fails before completing
- **THEN** the previous dataset remains intact and the staging output is removed
