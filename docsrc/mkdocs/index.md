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

Install from a specific, immutable commit:

```shell
python -m pip install "git+https://github.com/knu2xs/arcpy-parquet.git@<full-commit-sha>"
```

For H3 support, install the optional extra:

```shell
python -m pip install "arcpy-parquet[h3] @ git+https://github.com/knu2xs/arcpy-parquet.git@<full-commit-sha>"
```

Start with the [ArcGIS Pro Toolbox](toolbox.md) or the
[Python API](api.md). The root [README](https://github.com/knu2xs/arcpy-parquet/blob/main/README.md)
contains the full installation guide, examples, output behavior, and
0.3.x-to-1.0.0 migration instructions.
