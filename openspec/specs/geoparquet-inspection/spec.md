# geoparquet-inspection Specification

## Purpose

Lets callers discover declared GeoParquet geometry columns in files and datasets through a stable public API, with deterministic ordering and explicit metadata errors.

## Requirements

### Requirement: List geometry columns in stable order
The package SHALL export a public `get_geometry_columns(parquet_path)` function. The function SHALL accept a GeoParquet file or a dataset directory. It SHALL return a list containing the primary geometry column first, followed by the other declared geometry columns in their metadata order. It SHALL use the same ArcPy-free metadata helpers as `parquet_to_features` and append validation, so that inspection, import and append agree on what counts as valid metadata.

#### Scenario: Primary and secondary geometries
- **WHEN** metadata declares a primary `geometry` column and secondary `centroid` column
- **THEN** the function returns `["geometry", "centroid"]`

#### Scenario: Primary listed after secondary
- **WHEN** the metadata columns list places the primary after another declared geometry column
- **THEN** the primary is still returned first

#### Scenario: Dataset directory
- **WHEN** a dataset directory contains GeoParquet parts with consistent geometry metadata
- **THEN** the same ordered geometry column names are returned

### Requirement: Report invalid or missing geometry metadata
The function SHALL explicitly report missing, malformed or structurally invalid metadata, and SHALL report missing input paths or directories without Parquet parts.

#### Scenario: Missing metadata
- **WHEN** the input file has no GeoParquet metadata
- **THEN** the function raises an explicit metadata error

#### Scenario: Malformed metadata
- **WHEN** metadata is invalid JSON, lacks a valid primary column or references an undeclared geometry column
- **THEN** the function raises an explicit metadata error identifying the problem

#### Scenario: Invalid path
- **WHEN** the path does not exist or a directory contains no Parquet files
- **THEN** the function raises a clear path or dataset error

### Requirement: Validate geometry declarations across parts
For a dataset directory, geometry inspection SHALL validate that all parts agree on their primary geometry and declared geometry columns. A disagreement SHALL identify the affected part.

#### Scenario: Inconsistent part metadata
- **WHEN** a dataset part declares a different primary geometry or geometry-column set
- **THEN** the function raises an explicit error identifying the inconsistent part

### Requirement: Inspect metadata without ArcPy
Geometry inspection SHALL be usable in a Python environment that does not contain ArcPy or an Esri licence.

#### Scenario: ArcPy is unavailable
- **WHEN** a caller imports the package and inspects a valid GeoParquet file without ArcPy installed
- **THEN** geometry column names are returned successfully
