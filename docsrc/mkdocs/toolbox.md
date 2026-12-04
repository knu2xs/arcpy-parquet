---
title: ArcGIS Pro Toolbox
---
# ArcGIS Pro Toolbox

Most ArcGIS Pro users should start here.

The ArcPy Parquet toolbox file ArcPy-Parquet-Tools.pyt is designed to make the package features available in ArcGIS Pro geoprocessing workflows without writing Python code.

## What This Is

The canonical toolbox and its XML help files are kept in the repository's
`arcgis/` directory and can be opened directly in ArcGIS Pro for development.
Package builds copy the toolbox and the XML files for its registered tools into
`arcpy_parquet/esri/toolboxes/`. After installing `arcpy-parquet` into an
ArcGIS Pro 3.5+ cloned environment, Pro discovers the installed copy under
**System Toolboxes**; users do not need to browse to or add the `.pyt`
manually.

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
Scripts can also load the installed toolbox by its alias:

```python
import arcpy
from pathlib import Path
import arcpy_parquet

toolbox = (
    Path(arcpy_parquet.__file__).parent
    / "esri"
    / "toolboxes"
    / "ArcPy-Parquet-Tools.pyt"
)
arcpy.ImportToolbox(str(toolbox), "arcpyParquetTools")
```

The generated tool functions are available as
`arcpy.FeatureClassToParquet_arcpyParquetTools`,
`arcpy.GeoparquetToFeatureClass_arcpyParquetTools`, and
`arcpy.CreateSchemaFile_arcpyParquetTools`.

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

## Maintainer release checklist

The release workflow is `.github/workflows/release.yml`. Configure trusted
publishers for the `knu2xs/arcpy-parquet` repository and that workflow on both
PyPI and TestPyPI. Use GitHub environments named `pypi` and `testpypi`,
respectively, and enable OIDC publishing. The `pypi` environment also provides
the `ANACONDA_API_KEY` secret used to upload conda packages to the `knu2xs`
channel.

Tag pre-releases such as `v1.1.0rc1` to publish to TestPyPI and the conda
`dev` label. Tag final versions such as `v1.1.0` to publish to PyPI and the
conda `main` label. To install a specific candidate into a Pro clone while
using PyPI for its dependencies:

```shell
python -m pip install --pre --index-url https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ "arcpy-parquet==1.1.0rc1"
```

Before a final release, validate the candidate in a clean ArcGIS Pro 3.5
environment:

1. Clone `arcgispro-py3` and save `conda list` output before installation.
2. Install the pinned TestPyPI candidate, then activate the clone in Pro and
   restart the application.
3. Confirm **ArcPy-Parquet-Tools** appears under **System Toolboxes**, and that
   all three tools show their XML help.
4. Run each tool once and run `python -m pytest testing/integration`.
5. Capture `conda list` again and compare it with the original. The pip install
   should add only `arcpy-parquet`; investigate any changes to Esri-managed
   packages.
6. Repeat the check with the same candidate from the conda `dev` label:

   ```shell
   conda install -c knu2xs/label/dev -c esri -c conda-forge arcpy-parquet
   ```

Keep the canonical toolbox and registered-tool XML files in `arcgis/`; the
build configuration copies those sources into the installed package.

## Next Step

- If you are using ArcGIS Pro tools: continue with this toolbox page and the
  canonical toolbox XML help in `arcgis/`.
- If you are developing in Python: go to the Python API page at api.md.
