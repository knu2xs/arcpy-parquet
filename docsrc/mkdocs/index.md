---
title: Home
---
# arcpy-parquet 1.0.0

`arcpy-parquet` converts ArcGIS feature classes to Parquet/GeoParquet datasets
and imports Parquet/GeoParquet files or datasets into ArcGIS feature classes.
It supports bounded batches, Hive partitioning, explicit geometry selection,
CRS projection, and non-destructive defaults for existing outputs.

The package can be imported without ArcPy for metadata-only operations.
Conversion requires a supported ArcGIS environment and valid Esri licensing;
ArcPy is supplied by ArcGIS and is not installed from pip.

ArcGIS Pro **3.5 or later** is required; earlier releases are unsupported.
Do not install into the default `arcgispro-py3` environment, which is managed
by Pro. Clone it from the ArcGIS Pro Python Command Prompt, then activate the
clone:

```shell
conda create --clone arcgispro-py3 --name arcpy-parquet-env
conda activate arcpy-parquet-env
```

Install from PyPI:

```shell
python -m pip install arcpy-parquet
```

Alternatively, install from the personal conda channel:

```shell
conda install -c knu2xs -c esri -c conda-forge arcpy-parquet
```

In ArcGIS Pro, choose `arcpy-parquet-env` as the active environment and
restart Pro. The toolbox then appears under **System Toolboxes** as
**ArcPy-Parquet-Tools**. For optional H3 input/output, install the
`arcpy-parquet[h3]` PyPI extra in the clone. Start with the
[ArcGIS Pro Toolbox](toolbox.md) or the [Python API](api.md). The root
[README](https://github.com/knu2xs/arcpy-parquet/blob/main/README.md) contains
examples, output behavior, and 0.3.x-to-1.0.0 migration instructions.
