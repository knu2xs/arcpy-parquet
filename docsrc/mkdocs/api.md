---
title: Python API
---
# Python API

The package exposes one conversion function per direction, plus metadata
inspection and schema generation. Only input and output paths are positional;
all options are keyword-only.

## Export

`features_to_parquet` exports feature classes in bounded batches. By default,
it writes GeoParquet, selects all ordinary attributes (excluding geometry and
object ID), keeps the source CRS, and appends to a compatible existing dataset.
`where_clause`, `fields`, `output_spatial_reference`, Hive `partition_columns`,
`part_name`, and `batch_size` refine the export. `centroid_column` adds a
secondary WKB Point geometry while keeping the source geometry primary.

With `overwrite=True`, output is staged and replaces the previous dataset only
after a successful export. This is destructive.

::: arcpy_parquet.__main__.features_to_parquet

## Inspect geometry columns

`get_geometry_columns` works without ArcPy. It accepts a GeoParquet file or
dataset directory, validates metadata, and returns the primary geometry first,
followed by other declared geometry columns.

::: arcpy_parquet._metadata.get_geometry_columns

## Import

`parquet_to_features` accepts a Parquet file or dataset directory, including
Hive partitions. In GeoParquet mode it selects the metadata primary geometry
unless `geometry_column` names another declared geometry. COORDINATES mode
uses `coordinate_columns=(x, y)` and H3 mode uses `h3_column`.

`source_spatial_reference` assigns meaning to stored coordinates without
changing them. `output_spatial_reference` requests a transformation; an
optional `transformation` names the ArcGIS datum transformation. An absent,
null, or unresolved GeoParquet CRS and COORDINATES input without an explicit
source CRS are assumed to be WGS 84, with both a `CrsAssumptionWarning` and a
WARNING-level log. This package deliberately interprets GeoParquet
`crs: null` as WGS 84, although the specification defines it as unknown. H3
uses WGS 84 by definition and does not issue an assumption warning.

An existing feature class raises `OutputExistsError` by default, regardless
of `arcpy.env.overwriteOutput`. `overwrite=True` builds a staging feature class
and destructively replaces the target after a successful import.

::: arcpy_parquet.__main__.parquet_to_features

## Schema generation

::: arcpy_parquet.__main__.create_schema_file

## Migration and prerequisites

Conversion requires ArcPy from a supported, licensed ArcGIS environment.
ArcPy and Esri licensing are not pip dependencies. The optional H3 dependency
is installed with the `h3` extra. Review the root
[README migration guide](https://github.com/knu2xs/arcpy-parquet/blob/main/README.md#migration-from-03x-to-100)
before upgrading from 0.3.x because the option order, CRS names, geometry
selection, and output defaults have changed.
