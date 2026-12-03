# Proposal

## Why

`arcpy-parquet` already converts between ArcGIS data and Parquet, but several paths are incomplete or unsafe for reusable GeoParquet workflows:

- Imports load the whole dataset into memory.
- A requested secondary geometry column is ignored.
- CRS handling can silently relabel coordinates.
- Neither direction has an explicit, safe policy for existing output.
- Packaging is blocked by invalid project metadata and undeclared runtime dependencies.

This change finishes the converter by extending the two existing conversion functions instead of adding parallel APIs. The conversion logic is split into small, documented helpers so each step can be understood and tested on its own. Because the signatures and defaults change, this is a major release (`1.0.0`).

## Current Implementation Assessment

This assessment is based on the source, tests and existing project documentation. Tests were not run while preparing this proposal.

| Capability | Current state |
|---|---|
| `features_to_parquet` | **Implemented:** batch cursor export, GeoParquet WKB metadata, Hive partitioning, XY/GEOJSON output, optional H3, and unique `uuid` part names appended to any existing directory.<br>**Gaps:** no field selection, SQL filter, projection, centroid geometry or part-name option. Appends without checking that the existing data is compatible. Batch flushing uses an unfiltered `GetCount`, which is unsafe for filtered exports. Parts may record a bounding box that has accumulated across earlier batches. Logic is concentrated in one long function. |
| `parquet_to_features` | **Implemented:** file or directory input, primary GeoParquet geometry, COORDINATES and H3 modes, partition selection, schema CSV, sample count, spatial index and compact.<br>**Gaps:** `dataset.read()` loads the whole dataset. In GEOPARQUET mode the `geometry_column` argument is ignored. Geometry type and CRS always come from the primary column. Metadata overrides the CRS argument. Overwrite follows ArcPy's global `overwriteOutput` setting. `geometry_column` is overloaded to mean an XY pair, an H3 column or (unimplemented) a GeoParquet geometry column. |
| GeoParquet metadata helpers (`utils/_pyarrow.py`) | **Implemented:** reading metadata, finding the primary column, mapping geometry type and CRS to ArcPy.<br>**Gaps:** assume valid JSON. Use only the primary column. An absent or `null` `crs` becomes WKID 0 (unknown). A CRS object without an `id` becomes WGS 84 with a log message only. |
| Geometry inspection | Not implemented as a public function. |
| Non-GeoParquet formats and `create_schema_file` | Implemented, and must remain supported. |
| Automated tests | ArcPy integration tests exist, but several depend on gitignored sample data, and newer tests are skipped placeholders. `testing/conftest.py` imports ArcPy and sets the global overwrite flag. |
| Packaging | `pyproject.toml` is invalid TOML (`h3-py` is unquoted). It does not declare the imported `pyarrow`, `pandas` or `tqdm`. Package discovery may omit `arcpy_parquet.utils`. Importing the package always requires ArcPy and GDAL. The version is `0.3.0`. |

An older planning file, `specs/main/tasks.md`, marks similar work complete, but the referenced modules and APIs do not exist in the source.

## What Changes

- **Extend `features_to_parquet`** with:
  - ordered field selection,
  - an ArcPy SQL `where_clause`,
  - `output_spatial_reference` projection,
  - an optional secondary WKB centroid column (`centroid_column`),
  - `part_name` in part filenames,
  - append that is validated for compatibility,
  - explicit staged `overwrite`.
- **Extend `parquet_to_features`** with:
  - an explicit, validated `geometry_column` selection among the declared GeoParquet geometry columns,
  - geometry type and CRS taken from the selected column,
  - `source_spatial_reference` (assign a CRS) kept separate from `output_spatial_reference` (transform coordinates),
  - an optional datum `transformation`,
  - bounded scanner batches (`batch_size`),
  - an explicit, staged `overwrite`.
- **Add `get_geometry_columns`**, a public function that works without ArcPy. It returns the primary geometry column first, then the other declared geometry columns, and reports missing or invalid metadata explicitly.
- **Assume WGS 84 visibly.** Whenever WGS 84 is assumed rather than declared, the package emits a `CrsAssumptionWarning` with Python `warnings` and also logs it at WARNING level, which reaches ArcGIS geoprocessing messages through the existing `ArcpyHandler`. This applies to:
  - a `null` `crs`,
  - an absent `crs` member,
  - an `id`-less CRS that cannot be resolved,
  - COORDINATES imports with no source CRS given.

  A caller-supplied `source_spatial_reference` suppresses the assumption.
- **Reorder signatures logically.** Each function takes:
  1. input and output paths, positionally;
  2. then keyword-only options grouped as: what to read → how geometry is handled → CRS → output organisation and execution → existing-output policy.
- **Split the work into helpers.** Break both functions into small, single-purpose helpers in focused internal modules (metadata, CRS, export, import, output lifecycle). Each helper has a full Google-style docstring, and comments explain non-obvious logic. The public functions become short orchestrators.
- **Fix packaging:**
  - Correct `pyproject.toml`, declare audited runtime and optional dependencies, include all subpackages, and bump to `1.0.0`.
  - Make the package import, and `get_geometry_columns`, work without ArcPy or GDAL.
  - Document ArcPy, licensing and GDAL as prerequisites supplied by the environment.
- **Update the toolbox.** Change `arcgis/ArcPy-Parquet-Tools.pyt` and its documentation to use the renamed keywords.
- **Add tests:** offline unit tests; integration tests that create real temporary feature classes in a licensed ArcGIS environment; a clean build and install check; and a documented procedure for the licensed tests.

## Breaking Changes

All of these ship in `1.0.0` and are documented in a migration section.

1. **Keyword-only options and new order.** Only the input and output paths stay positional. Positional calls beyond those raise `TypeError` instead of binding to the wrong parameter.
2. **`parquet_to_features(spatial_reference=...)` is removed** and replaced by:
   - `source_spatial_reference`, which assigns the meaning of the stored coordinates, and
   - `output_spatial_reference`, which transforms the coordinates.

   The old keyword fails loudly. The former default of 4326 for COORDINATES input is replaced by an assumed WGS 84 with a warning.
3. **`parquet_to_features(geometry_column=...)` now only selects a declared GeoParquet geometry column.** COORDINATES mode uses `coordinate_columns=(x, y)` and H3 mode uses `h3_column=...`. An undeclared selection raises an error instead of falling back to the primary column.
4. **Geometry type and CRS come from the selected geometry column.**
5. **CRS precedence and interpretation:**
   - An explicit `source_spatial_reference` overrides metadata.
   - An absent `crs` member and `crs: null` are both treated as WGS 84 (OGC:CRS84 lon/lat), with a warning. Previously an absent or `null` `crs` produced an unknown spatial reference.
   - **Deliberate deviation:** the GeoParquet specification defines `crs: null` as *unknown*. This package treats it as WGS 84, with a warning.
   - An `id`-less PROJJSON CRS is resolved from its definition. If that fails, the package falls back to WGS 84 with a warning, as before, but the warning is now also raised as a Python warning.
6. **Import overwrite:** the import fails if the target exists unless `overwrite=True` is passed, regardless of `arcpy.env.overwriteOutput`. With `overwrite=True`, the result is staged first and the target is replaced only after the import succeeds.
7. **Export to an existing directory:**
   - Appending still preserves existing files, but an incompatible existing dataset is now rejected.
   - `overwrite=True` is new. It replaces only recognised dataset content, and only after staging succeeds.
8. **Export metadata corrections:** each part records its own bounding box and the geometry types it actually contains, including multipart types.
9. **Export of a source with an unknown spatial reference** writes `crs: null` and warns that readers of this package will treat those coordinates as WGS 84.
10. **Options that do not apply to the chosen mode are rejected, not ignored.** For example, `centroid_column` with XY/GEOJSON/H3 output, `geometry_column` outside GEOPARQUET mode, or `output_spatial_reference` with H3 export.

## Capabilities

### New Capabilities

- `geoparquet-export`: GeoParquet output from the extended `features_to_parquet`. Covers selection, filtering, projection, batching, partitions, centroid geometry, naming and output lifecycle.
- `geoparquet-import`: GeoParquet input to the extended `parquet_to_features`. Covers declared geometry selection, CRS semantics including warned WGS 84 assumptions, partitions, batching and safe target handling.
- `geoparquet-inspection`: the public `get_geometry_columns` function, returning columns in a fixed order, with metadata validation that does not need ArcPy.
- `parquet-format-conversion`: keeps the XY, GEOJSON, H3, COORDINATES and schema-file modes inside the extended functions, with mode-specific option validation and streaming.
- `package-distribution`: valid build metadata, the `1.0.0` major version, complete dependencies, an ArcPy-free import, the helper and documentation structure, migration notes, and the test procedure.

### Modified Capabilities

None. There are no existing OpenSpec capability specs.

## Impact

- **Source:**
  - `src/arcpy_parquet/__init__.py`: lazy exports and version.
  - `src/arcpy_parquet/__main__.py`: reduced to thin public orchestrators.
  - New internal helper modules under `src/arcpy_parquet/`.
  - `src/arcpy_parquet/utils/_pyarrow.py`: helpers reused, corrected, or moved.
- **Toolbox:** keyword updates in `arcgis/ArcPy-Parquet-Tools.pyt` and the matching tool XML and README.
- **Tests:** `testing/` is split into offline unit tests and licensed ArcPy integration tests that use generated temporary feature classes.
- **Packaging:** `pyproject.toml` (version `1.0.0`) and CI build and install validation.
- **Documentation:** `README.md` with installation, API and migration sections, API docs, and `testing/README_TESTS.md`.
- **Downstream callers:** must migrate according to the Breaking Changes list. Consumers that need the old behaviour can pin `0.3.0` or the last commit before this change.
