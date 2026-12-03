---
title: ArcGIS Pro Toolbox
---
# ArcGIS Pro Toolbox

Most ArcGIS Pro users should start here.

The ArcPy Parquet toolbox file ArcPy-Parquet-Tools.pyt is designed to make the package features available in ArcGIS Pro geoprocessing workflows without writing Python code.

## What This Is

The toolbox is included in this repository under arcgis and can be opened directly in ArcGIS Pro.

Run the toolbox in a supported ArcGIS Pro environment with valid Esri
licensing. ArcPy is supplied by ArcGIS and is not installed from pip.

Primary tools:

- FeatureClassToParquet: Export ArcGIS feature classes to Parquet with GeoParquet as the default geometry standard.
- GeoparquetToFeatureClass: Import Parquet or GeoParquet datasets into ArcGIS feature classes.
- CreateSchemaFile: Generate CSV schema templates to support consistent data conversion workflows.

## How It Maps To The Python Package

Tool execution is aligned to the same public Python functions used by developers:

- FeatureClassToParquet maps to features_to_parquet.
- GeoparquetToFeatureClass maps to parquet_to_features.
- CreateSchemaFile maps to create_schema_file.

This means ArcGIS Pro and Python users share the same conversion behavior.

## CRS and overwrite options

The import tool's source spatial reference assigns a CRS to stored coordinates;
the separate output spatial reference transforms them. The primary declared
GeoParquet geometry is selected by default, and an advanced parameter can
select a declared secondary geometry. Missing or null CRS metadata is assumed
to be WGS 84 with a warning.

The toolbox passes `arcpy.env.overwriteOutput` to the conversion APIs. Export
appends to compatible datasets when overwrite is disabled and stages a
destructive replacement when enabled. Import preserves an existing feature
class unless overwrite is enabled, then replaces it only after staging
succeeds.

See the [Python API](api.md) and root README for parameter defaults, examples,
and migration details.

## Packaging For Distribution

If you need to distribute the toolbox to non-technical users, use the packaging workflow in scripts/make_pyt_archive.py (invoked by make pyt_pkg). This bundles:

- ArcPy-Parquet-Tools.pyt
- src/arcpy_parquet
- Package dependencies declared by the project

Keep toolbox XML docs and package versioning aligned so parameter behavior is consistent across releases.

## Next Step

- If you are using ArcGIS Pro tools: continue with this toolbox page and the toolbox XML help in arcgis.
- If you are developing in Python: go to the Python API page at api.md.
