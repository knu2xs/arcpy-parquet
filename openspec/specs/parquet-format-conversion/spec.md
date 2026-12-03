# parquet-format-conversion Specification

## Purpose

Keeps the non-GeoParquet conversion modes inside the extended `features_to_parquet` and `parquet_to_features`, gives each mode its own explicit parameters, and rejects options that do not apply to the selected mode.

## Requirements

### Requirement: Preserve export formats
`features_to_parquet` SHALL continue to support the `GEOPARQUET` (default), `XY`, `GEOJSON` and optional `H3` geometry formats, as well as `include_geometry=False`. It SHALL keep accepting `JSON` as an alias for `GEOJSON`. The `fields`, `where_clause`, `partition_columns`, `part_name`, `batch_size` and `overwrite` options SHALL apply to every format.

#### Scenario: XY export
- **WHEN** a caller exports using `XY`
- **THEN** the output contains the coordinate columns and does not claim GeoParquet geometry metadata

#### Scenario: GEOJSON and H3 export
- **WHEN** a caller exports using `GEOJSON` or the optional `H3` format
- **THEN** the respective representation is written

#### Scenario: Projection with XY or GEOJSON
- **WHEN** `output_spatial_reference` is supplied with `XY` or `GEOJSON`
- **THEN** the written coordinates are projected to that spatial reference

#### Scenario: H3 without the optional dependency
- **WHEN** `H3` is requested and the optional H3 package is not installed
- **THEN** the call fails before writing, with an error naming the optional dependency to install

### Requirement: Reject export options that do not apply
`features_to_parquet` SHALL reject:
- `centroid_column` unless the format is `GEOPARQUET` and geometry is included;
- `output_spatial_reference` with `H3`, because H3 cells are defined in WGS 84;
- `h3_resolution` values outside 0–15 when the format is `H3`.

#### Scenario: Centroid with XY
- **WHEN** a caller sets `centroid_column` with `geometry_format="XY"`
- **THEN** the call fails before writing

#### Scenario: Output CRS with H3
- **WHEN** a caller sets `output_spatial_reference` with `geometry_format="H3"`
- **THEN** the call fails before writing

### Requirement: Preserve import modes with explicit mode parameters
`parquet_to_features` SHALL keep the `GEOPARQUET` (default), `COORDINATES` and `H3` modes, plus partition selection, schema files, sample counts, spatial index and compact options. Each mode SHALL read geometry from its own parameter: `geometry_column` (GEOPARQUET, defaulting to the primary column), `coordinate_columns` (a required `(x, y)` pair for COORDINATES) or `h3_column` (required for H3). A parameter belonging to another mode SHALL be rejected before the target changes.

#### Scenario: Coordinate import
- **WHEN** a caller imports with `geometry_format="COORDINATES"` and `coordinate_columns=("lon", "lat")`
- **THEN** a point feature class is created from those columns, and the two columns are not imported as attributes

#### Scenario: H3 import
- **WHEN** a caller imports with `geometry_format="H3"` and `h3_column="h3_09"`
- **THEN** a polygon feature class is created from the H3 cells in WGS 84

#### Scenario: Mismatched mode parameter
- **WHEN** a caller supplies `coordinate_columns` in GEOPARQUET mode, or `geometry_column` in COORDINATES mode
- **THEN** the call fails before changing the target

#### Scenario: Partition selection
- **WHEN** a caller selects a Hive partition
- **THEN** only the records in that partition are imported

#### Scenario: Schema creation
- **WHEN** a caller creates a schema CSV from ArcGIS data or from Parquet
- **THEN** the CSV describes the writable attributes and excludes geometry and raster fields

### Requirement: Apply CRS rules to non-GeoParquet import modes
In `COORDINATES` mode, the source CRS SHALL be `source_spatial_reference` when supplied. Otherwise, WGS 84 SHALL be assumed, with the same `CrsAssumptionWarning` and log entry as in GeoParquet import. In `H3` mode, the source CRS SHALL be WGS 84 by definition, without an assumption warning, and `source_spatial_reference` SHALL be rejected. In both modes, `output_spatial_reference` SHALL transform the coordinates.

#### Scenario: Coordinates without a source CRS
- **WHEN** coordinates are imported without `source_spatial_reference`
- **THEN** they are interpreted as WGS 84, and a `CrsAssumptionWarning` is emitted and logged

#### Scenario: Coordinates with a source CRS
- **WHEN** coordinates are imported with `source_spatial_reference`
- **THEN** that CRS labels the points, the coordinates are not changed, and no assumption warning is issued

#### Scenario: H3 with a source CRS
- **WHEN** `source_spatial_reference` is supplied in H3 mode
- **THEN** the call fails before changing the target

### Requirement: Share batching and target safety across modes
All import modes SHALL use the bounded scanner batches, `batch_size` validation and non-destructive `overwrite` behaviour defined for GeoParquet import. All export formats SHALL use the batching, part naming, append-compatibility and staged-overwrite behaviour defined for GeoParquet export.

#### Scenario: Large coordinate import
- **WHEN** a COORDINATES import reads a dataset larger than one batch
- **THEN** all selected rows are imported in bounded batches

#### Scenario: Existing target in H3 mode
- **WHEN** an H3 import targets an existing feature class without `overwrite=True`
- **THEN** the call fails and the target is unchanged

#### Scenario: Append with a different format
- **WHEN** an `XY` export targets an existing `GEOPARQUET` dataset with overwrite disabled
- **THEN** the call reports the incompatibility and leaves the existing files unchanged

### Requirement: Keep the toolbox consistent with the API
The ArcGIS Python toolbox SHALL call the extended functions with their renamed keyword parameters. The toolbox documentation SHALL describe the new overwrite and CRS behaviour.

#### Scenario: Toolbox import
- **WHEN** the toolbox is loaded in ArcGIS Pro and its conversion tools run with valid parameters
- **THEN** the tools call the extended functions successfully, without passing the removed keywords
