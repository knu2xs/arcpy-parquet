# arcpy-parquet

`arcpy-parquet` converts ArcGIS feature classes to Parquet/GeoParquet datasets
and imports Parquet/GeoParquet files or datasets into ArcGIS feature classes.
It preserves the existing XY, GeoJSON, H3, coordinate, and schema-file
workflows while providing bounded-memory conversion and explicit output
lifecycle behavior.

## Installation and prerequisites

ArcGIS Pro **3.5 or later** is required. Earlier Pro versions are unsupported.
Do not install packages into the default `arcgispro-py3` environment: Pro
manages it and it is read-only. Create a clone from the ArcGIS Pro Python
Command Prompt:

```shell
conda create --clone arcgispro-py3 --name arcpy-parquet-env
conda activate arcpy-parquet-env
```

Install from PyPI:

```shell
python -m pip install arcpy-parquet
```

Alternatively, install from the `knu2xs` conda channel:

```shell
conda install -c knu2xs -c esri -c conda-forge arcpy-parquet
```

In ArcGIS Pro, select `arcpy-parquet-env` as the active environment and restart
Pro. The toolbox is installed with the package and appears under **System
Toolboxes** as **ArcPy-Parquet-Tools**. The Python package depends on pandas,
PyArrow and tqdm; ArcPy and Esri licensing are provided by ArcGIS Pro, not
installed from PyPI or the conda channel. Optional H3 input/output requires
`h3-py` 4.x and can be installed with `python -m pip install "arcpy-parquet[h3]"`.

The package and metadata inspection API can be imported without ArcPy:

```python
from arcpy_parquet import get_geometry_columns

columns = get_geometry_columns(r"data\geoparquet_dataset")
```

## Public API

Only the two input/output paths are positional. All options are keyword-only.

### Export feature classes

```python
from arcpy_parquet import features_to_parquet

dataset = features_to_parquet(
    r"data\source.gdb\roads",
    r"data\roads_geoparquet",
    fields=["ROAD_NAME", "CLASS"],
    where_clause="CLASS IS NOT NULL",
    output_spatial_reference=4326,
    partition_columns=["CLASS"],
    part_name="roads",
    batch_size=50_000,
)
```

`features_to_parquet(input_features, output_parquet, *, fields=None,
where_clause=None, include_geometry=True, geometry_format="GEOPARQUET",
centroid_column=None, h3_resolution=9, output_spatial_reference=None,
partition_columns=None, part_name=None, batch_size=300_000, overwrite=False)`

| Option | Behavior |
|---|---|
| `fields` | Ordered source attribute subset. By default, all ordinary attributes are exported; geometry and object ID fields are excluded. |
| `where_clause` | ArcPy SQL filter applied to source records. |
| `include_geometry` | Include the selected geometry representation. |
| `geometry_format` | `GEOPARQUET` (default), `XY`, `GEOJSON`/`JSON`, or optional `H3`. |
| `centroid_column` | Add a secondary WKB `Point` geometry column in GeoParquet output. The original geometry stays primary. |
| `output_spatial_reference` | Project output coordinates and write matching CRS metadata. |
| `partition_columns` | Hive partition fields; partition values remain available when reading the dataset. |
| `part_name` | Sanitized identifier included in generated part filenames. |
| `batch_size` | Maximum source records held in an export batch. |
| `overwrite` | `False` appends to a compatible dataset; `True` stages and replaces the dataset. |

Example with both primary and centroid geometry:

```python
features_to_parquet(
    r"data\source.gdb\parcels",
    r"data\parcel_dataset",
    centroid_column="centroid",
    batch_size=25_000,
)
```

### Inspect geometry columns

`get_geometry_columns(parquet_path)` accepts a GeoParquet file or dataset
directory and returns the primary geometry column first, followed by other
declared geometry columns. It validates metadata without requiring ArcPy and
raises `GeoParquetMetadataError` for missing, malformed, or inconsistent
metadata.

```python
from arcpy_parquet import get_geometry_columns

print(get_geometry_columns(r"data\parcel_dataset"))
# ["geometry", "centroid"]
```

### Import files and datasets

```python
from arcpy_parquet import parquet_to_features

feature_class = parquet_to_features(
    r"data\parcel_dataset",
    r"data\output.gdb\parcels",
    batch_size=25_000,
)
```

`parquet_to_features(parquet_path, output_feature_class, *,
parquet_partitions=None, schema_file=None, sample_count=None,
geometry_format="GEOPARQUET", geometry_column=None,
coordinate_columns=None, h3_column=None, source_spatial_reference=None,
output_spatial_reference=None, transformation=None, batch_size=300_000,
overwrite=False, build_spatial_index=True, compact=True)`

The input can be one Parquet file or a dataset directory, including
Hive-partitioned datasets. GeoParquet mode selects the primary geometry by
default. Select a declared secondary geometry explicitly:

```python
parquet_to_features(
    r"data\parcel_dataset",
    r"data\output.gdb\parcel_centroids",
    geometry_column="centroid",
)
```

`geometry_column` is only for declared GeoParquet geometry. For other modes:

```python
# XY source columns; source_spatial_reference assigns the coordinate CRS.
parquet_to_features(
    r"data\coordinates",
    r"data\output.gdb\points",
    geometry_format="COORDINATES",
    coordinate_columns=("longitude", "latitude"),
    source_spatial_reference=4326,
)

# H3 indices; H3 cells are defined in WGS 84.
parquet_to_features(
    r"data\h3_dataset",
    r"data\output.gdb\cells",
    geometry_format="H3",
    h3_column="h3_09",
)
```

`schema_file` accepts a schema CSV or a supported `schema` directory.
`parquet_partitions` selects Hive partitions using a path such as
`year=2024/month=01`. `sample_count` limits the number of imported records.
Complex Arrow attribute values are stringified; unsupported scalar types
produce an error instead of being silently coerced.

### CRS assignment, projection, and assumptions

`source_spatial_reference` defines the CRS of stored coordinates without
changing those coordinates. In GeoParquet mode it takes precedence over that
geometry column's metadata. `output_spatial_reference` requests a coordinate
transformation from the resolved source CRS; coordinates are never merely
relabelled as though a transformation had happened. `transformation` optionally
selects an ArcGIS geographic transformation when projection is requested.

| Source | Result when no explicit source CRS is supplied |
|---|---|
| Selected GeoParquet geometry has a resolvable CRS | Use that CRS; no assumption warning. |
| GeoParquet `crs` is absent, `null`, or cannot be resolved | Assume WGS 84 (OGC:CRS84) and warn. This package deliberately treats `crs: null` as WGS 84, although GeoParquet defines it as unknown. |
| COORDINATES mode | Assume WGS 84 and warn. |
| H3 mode | Use WGS 84 by definition; no assumption warning. |
| Explicit `source_spatial_reference` supplied | It overrides GeoParquet metadata or the coordinate-mode assumption; no assumption warning. |

Every WGS 84 assumption emits `CrsAssumptionWarning` and a WARNING-level log
record naming the geometry column (or coordinate pair) and the reason. A
caller can filter or escalate the warning:

```python
import warnings
from arcpy_parquet import CrsAssumptionWarning

warnings.filterwarnings("error", category=CrsAssumptionWarning)
```

## Existing-output behavior and risks

### Export

With `overwrite=False` (the default), a recognized compatible dataset is
appended to using unique part names. Existing part files are not changed.
Append checks the schema, partition layout, geometry format, geometry
declarations, and CRS before writing. Incompatible datasets and directories
with unrelated content are rejected.

With `overwrite=True`, export writes to a staging directory and swaps it into
place after a successful conversion. This is destructive: the prior dataset
is permanently removed after replacement. Only recognized dataset content at
the requested output path is replaced; keep unrelated files outside that
directory. Concurrent writers to one dataset are not supported.

### Import

With `overwrite=False` (the default), an existing feature class raises
`OutputExistsError`, regardless of `arcpy.env.overwriteOutput`. With
`overwrite=True`, the new feature class is built in a staging location within
the target workspace and replaces the old class only after successful import.
Replacement is destructive. Validation and insertion failures preserve the
existing target.

The ArcGIS toolbox passes `arcpy.env.overwriteOutput` to both conversion
functions, so toolbox users can control replacement through the standard
ArcGIS environment setting.

## Migration from 0.3.x to 1.0.0

Version 1.0.0 makes breaking signature and default changes. Only source and
destination paths remain positional; all other options must be keywords.

### Positional options become keyword-only

```python
# 0.3.x
features_to_parquet(source, destination, None, "XY", 1000)

# 1.0.0
features_to_parquet(
    source,
    destination,
    geometry_format="XY",
    batch_size=1000,
)
```

### Import `spatial_reference` is split into assignment and transformation

```python
# 0.3.x: ambiguous CRS behavior
parquet_to_features(source, target, spatial_reference=4326)

# 1.0.0: assign source CRS without changing coordinates
parquet_to_features(source, target, source_spatial_reference=4326)

# 1.0.0: transform coordinates to a new CRS
parquet_to_features(
    source,
    target,
    source_spatial_reference=4326,
    output_spatial_reference=3857,
)
```

### Geometry selection is mode-specific

```python
# 0.3.x: overloaded geometry_column
parquet_to_features(source, target, geometry_format="COORDINATES",
                    geometry_column=["longitude", "latitude"])
parquet_to_features(source, target, geometry_format="H3",
                    geometry_column="h3_09")

# 1.0.0
parquet_to_features(source, target, geometry_format="COORDINATES",
                    coordinate_columns=("longitude", "latitude"))
parquet_to_features(source, target, geometry_format="H3", h3_column="h3_09")
```

In GeoParquet mode, `geometry_column` now selects a declared geometry column;
an invalid selection raises an error instead of silently falling back. Geometry
type and CRS come from the selected column, not necessarily the primary.

### CRS defaults and warnings

Older COORDINATES imports implicitly assigned WGS 84. Version 1.0.0 makes that
assumption visible with both `CrsAssumptionWarning` and a logged warning.
GeoParquet columns with absent or null CRS are likewise interpreted as WGS 84
with a warning (a deliberate deviation from the specification's unknown-CRS
meaning). Supply `source_spatial_reference` to override the metadata or
assumption. H3 remains WGS 84 by definition and does not warn.

```python
# 0.3.x: a missing GeoParquet CRS was treated as unknown, without warning
parquet_to_features(source, target)

# 1.0.0: a missing or null GeoParquet CRS is assumed to be WGS 84 and warned
parquet_to_features(source, target)

# 1.0.0: explicitly assign a known source CRS instead of assuming WGS 84
parquet_to_features(source, target, source_spatial_reference=26910)
```

### Existing outputs are non-destructive by default

```python
# 0.3.x: behavior could follow ArcPy's global overwrite setting
parquet_to_features(source, target)

# 1.0.0: existing targets are preserved and raise OutputExistsError
parquet_to_features(source, target)

# 1.0.0: opt in to destructive replacement
parquet_to_features(source, target, overwrite=True)
```

Export to an existing directory now appends only to a compatible dataset.
`overwrite=True` requests staged replacement. These explicit semantics replace
implicit or unchecked overwrite/append behavior.

### Additional export options and metadata behavior

Export now supports `fields`, `where_clause`, `output_spatial_reference`,
`centroid_column`, `part_name`, and `overwrite`. Per-part geometry types and
bounding boxes describe only that part. Options that do not apply to a selected
geometry format are rejected instead of ignored.

### Selected geometry controls type and CRS

Older versions did not reliably honor a secondary geometry selection and could
derive the feature class type and CRS from the primary column. In 1.0.0, the
selected declared column controls both:

```python
# 0.3.x: secondary selection was ignored or not implemented
parquet_to_features(source, target, geometry_column="centroid")

# 1.0.0: imports the declared centroid column and uses its own type and CRS
parquet_to_features(source, target, geometry_column="centroid")
```

### Export append compatibility and overwrite

Unchecked appends are no longer allowed. The default preserves existing parts
and appends only when the existing dataset is compatible. Explicit overwrite
stages a new dataset before replacing the old one:

```python
# 0.3.x: appends without checking existing schema or CRS compatibility
features_to_parquet(source, destination)

# 1.0.0: compatible append; raises IncompatibleDatasetError otherwise
features_to_parquet(source, destination)

# 1.0.0: destructive replacement after a successful staged export
features_to_parquet(source, destination, overwrite=True)
```

### Unknown export CRS and metadata corrections

An unknown ArcGIS spatial reference is written as `crs: null`; this package
warns and logs that its readers will assume WGS 84. Each part's geometry types
and bounding box now describe only geometries actually present in that part.
The output call remains the same, but the CRS assumption is visible:

```python
# 1.0.0: unknown source CRS produces crs: null and CrsAssumptionWarning
features_to_parquet(source, destination)
```

```python
# 0.3.x: part metadata could include geometry types or bounds from other batches
part_schema = pq.read_schema(old_part)

# 1.0.0: each file's metadata describes only that part's contents
part_schema = pq.read_schema(new_part)
part_geo = json.loads(part_schema.metadata[b"geo"])
print(part_geo["columns"][part_geo["primary_column"]]["bbox"])
```

### Mode-specific options are validated

Options that were previously ignored or overloaded now fail before output is
created if they do not apply to the selected format:

```python
# 0.3.x: unsupported option combinations could be ignored
features_to_parquet(source, destination, geometry_format="XY",
                    centroid_column="centroid")

# 1.0.0: rejected; centroid_column is only valid for GeoParquet geometry
features_to_parquet(source, destination, geometry_format="XY",
                    centroid_column="centroid")

# 1.0.0: H3 uses WGS 84 and cannot be projected during export
features_to_parquet(source, destination, geometry_format="H3",
                    output_spatial_reference=3857)
```

## Implementation layout

- `_metadata.py`: ArcPy-free GeoParquet validation and geometry inspection.
- `_crs.py`: CRS precedence, projection planning, warnings and ArcPy CRS conversion.
- `_naming.py`: safe unique part names.
- `_export.py`: export validation, cursor batches, Arrow conversion and part output.
- `_import.py`: import validation, dataset scanning, schema planning, geometry
  construction and row insertion.
- `_output.py`: append compatibility and staged output replacement.
- `__main__.py`: public conversion orchestrators and schema-file API.

Run offline tests with `python -m pytest testing/unit`. The licensed integration
test procedure is in [`testing/README_TESTS.md`](testing/README_TESTS.md).
