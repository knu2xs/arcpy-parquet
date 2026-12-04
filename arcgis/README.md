# ArcPy Parquet Python Toolbox

The `ArcPy-Parquet-Tools.pyt` toolbox exposes the package's existing
`features_to_parquet`, `parquet_to_features`, and `create_schema_file` APIs.
Run it in a supported ArcGIS Pro Python environment with valid Esri licensing.
ArcPy is supplied by ArcGIS and is not installed from pip.

## Conversion tools

- **Feature Class to Parquet** exports a feature class as GeoParquet by default.
  It supports optional Hive partition fields and the XY, GEOJSON, and H3
  representations. The tool passes `arcpy.env.overwriteOutput` to the API:
  with overwrite disabled, compatible datasets are appended to; with overwrite
  enabled, the existing dataset is replaced after staging succeeds.
- **Geoparquet to Feature Class** imports the selected dataset directory using
  its primary GeoParquet geometry by default. It also supports COORDINATES and
  optional H3 input. Use the advanced geometry-column selector to import a
  declared secondary geometry. The source spatial reference assigns meaning to
  stored coordinates; the separate output spatial reference transforms them.
  If no CRS is declared or supplied, the package assumes WGS 84 and emits a
  Python warning and a log warning. The tool passes
  `arcpy.env.overwriteOutput`; an existing feature class is otherwise
  preserved.
- **Create Schema File** creates a CSV schema for supported import fields.

The Python API also accepts a single GeoParquet file as import input. The
toolbox's dataset input is a folder parameter, so use the Python API for
single-file imports.

## Source and installed toolbox

The `.pyt` and its registered-tool XML help files in this directory are the
canonical source. Package builds copy the `.pyt`, toolbox-level XML, and one
XML file for each registered tool into
`arcpy_parquet/esri/toolboxes/`, where ArcGIS Pro discovers the installed
toolbox. Edit the canonical files here; do not maintain a separate packaged
copy.

## API reference

See the repository's [README](../README.md) for signatures, installation,
CRS behavior, overwrite semantics, examples, and migration guidance.
