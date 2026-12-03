# Tasks

## 1. Package foundation and test separation

- [x] 1.1 Audit the third-party imports. Then fix `pyproject.toml`: TOML syntax, runtime dependencies, the optional `h3` extra, package discovery, and version `1.0.0` (also in `__init__.py`). Verify: the TOML parses, and a clean build produces an sdist and a wheel with matching versions.
- [x] 1.2 Add `_errors.py` with the exception types and `CrsAssumptionWarning`. Make the `__init__.py` exports lazy so that importing the package needs no ArcPy or GDAL, and make ArcPy-dependent helpers raise `ArcPyUnavailableError`. Verify: an offline test imports the package and the error types without ArcPy.
- [x] 1.3 Split `testing/` into `unit/` (no ArcPy) and `integration/` (licensed ArcPy). Remove the global overwrite setting from the shared fixtures. Add fixtures that create real temporary file geodatabase point, line and polygon feature classes. Verify: unit tests are collected without ArcPy, and the integration fixtures create the feature classes.
- [x] 1.4 Add CI for the build, a clean wheel install, `pip check` and the offline tests. Document installation from an immutable commit SHA. Verify: the CI workflow passes without ArcPy.

## 2. Shared metadata, CRS and naming helpers (ArcPy-free where possible)

- [x] 2.1 Implement `_metadata.py`:
  - listing parts;
  - reading file metadata with explicit errors for missing or malformed JSON;
  - validating the primary and declared columns;
  - checking consistency across parts.

  Reuse or move the existing `utils/_pyarrow.py` helpers. Every helper has a full docstring. Verify: unit tests cover missing, malformed and inconsistent metadata.
- [x] 2.2 Implement and export the public `get_geometry_columns`, with the primary column first and clear errors for bad paths or metadata. Verify: unit tests cover a single file, a partitioned directory, a primary column listed later, missing metadata and invalid paths, all without ArcPy.
- [x] 2.3 Implement `select_geometry_column` (declared and present columns only, no fallback) and per-column lookup of geometry type and CRS metadata. Verify: unit tests cover primary and secondary selection and the errors for undeclared, absent and non-string selections.
- [x] 2.4 Implement `_crs.py` following the design's decision table:
  - the `CrsResolution` dataclass;
  - `resolve_source_crs`;
  - `plan_crs`;
  - `warn_assumed_wgs84`, which emits the warning and logs it at WARNING level;
  - `spatial_reference_to_projjson`.

  Verify: unit tests cover each row of the table, check that the warning and the log record are produced together with the column and reason, check that no warning is issued when the CRS is resolved or overridden, and check that a warning escalated to an error aborts before output.
- [x] 2.5 Implement `_naming.py` (sanitised part names, run token, part filename). Verify: unit tests cover unsafe characters, uniqueness across runs and the default name.

## 3. Extend `features_to_parquet`

- [x] 3.1 Replace the signature with the design's keyword-only order. Implement `validate_export_options`, which checks the source, fields, partition fields, batch size, format-specific options (`centroid_column`, `output_spatial_reference` with H3, `h3_resolution`), the optional H3 dependency and the output spatial reference. Verify: real-ArcPy tests cover invalid paths and options, rejected option combinations, and `TypeError` on positional options.
- [x] 3.2 Implement `resolve_export_fields` (default: ordinary attributes, excluding shape and object ID; or the explicit ordered selection) and `iter_feature_batches` (a `SearchCursor` with `where_clause` and spatial reference that yields bounded batches, including the final partial one). Verify: real-ArcPy tests cover default and explicit fields, filtering, zero matches, and batch sizes of 1, a size that divides the row count exactly, and a size that leaves a remainder.
- [x] 3.3 Implement `batch_to_table` for the GEOPARQUET, XY, GEOJSON/JSON and H3 formats, mapping types and nulls. Implement `build_part_geo_metadata`, which records per-part geometry types (including multipart), CRS (PROJJSON or `null` with a warning) and bbox. Verify: real-ArcPy tests cover points, lines and polygons; null attributes and shapes; projected coordinates; per-part bbox and types; omission of the bbox when all geometries are null; and regression output for every format.
- [x] 3.4 Implement the optional `centroid_column` as a secondary WKB `Point` column declared alongside the primary geometry. Verify: real-ArcPy tests compare centroid coordinates and confirm that both metadata entries have the correct primary column, types and CRS.
- [x] 3.5 Implement `write_part` with Hive partitioning and named part files. Verify: real-ArcPy tests cover multi-level partitions, partition values restored on read, and repeated exports with the same `part_name`.
- [x] 3.6 Reduce `features_to_parquet` to a documented orchestrator: validate → plan → prepare output → stream → finalise. Verify: the function body reads as named helper calls, and all section 3 tests pass.

## 4. Export output lifecycle

- [x] 4.1 Implement `inspect_existing_dataset` and `check_append_compatibility` using only footers (fields and types, partitions, format, geometry declarations and CRS). Verify: real-ArcPy tests confirm that a compatible append leaves existing file hashes unchanged and adds new parts; that an incompatible schema, CRS, format or geometry declaration is rejected without writing; and that unrecognised directory content is rejected without changes.
- [x] 4.2 Implement `overwrite=True` with a staging directory and a rename-aside swap that only ever deletes recognised dataset content. Verify: real-ArcPy tests show an explicit overwrite replaces the data, an injected failure leaves the previous dataset intact and removes the staging directory, and unrelated sibling files survive.

## 5. Extend `parquet_to_features`

- [x] 5.1 Replace the signature with the design's keyword-only order. Split the geometry selection into `geometry_column`, `coordinate_columns` and `h3_column`, and replace `spatial_reference` with `source_spatial_reference`, `output_spatial_reference` and `transformation`. Implement `validate_import_options`, which rejects mismatched mode parameters, bad CRS arguments, an invalid batch size and `source_spatial_reference` in H3 mode. Verify: real-ArcPy tests cover each rejected combination and the `TypeError` for the removed `spatial_reference` keyword, with the target unchanged in every case.
- [x] 5.2 Use the selected geometry column in GEOPARQUET mode to set the output geometry type and source CRS. Exclude every declared geometry column from the attributes. Verify: real-ArcPy tests on file and directory inputs cover the primary and a secondary column with different types and CRS, plus missing and undeclared selections.
- [x] 5.3 Connect `_crs.plan_crs` to the import:
  - assign the CRS without transforming;
  - transform to an output CRS with an optional datum transformation;
  - assume WGS 84 with a warning for an absent `crs`, `crs: null`, an unresolvable `crs` and COORDINATES input without a source CRS;
  - use WGS 84 for H3 without a warning.

  Verify: real-ArcPy tests check the coordinates and the feature class spatial reference for each case, and assert the warning and log record (using `pytest.warns` and `caplog`).
- [x] 5.4 Implement `open_scanner` (required columns, Hive partitioning, partition filter, sample count), `plan_target_schema` (schema file or bounded text-length pass), `make_geometry_builder` for each mode, and `iter_insert_rows` feeding an `InsertCursor`. Verify: real-ArcPy tests produce identical results at batch sizes of 1, an intermediate size and a size larger than the dataset; a test confirms that `read()` is never called on the whole dataset; and supported values, nulls and partition values are preserved from single-file and partitioned input.
- [x] 5.5 Implement non-destructive target handling (`OutputExistsError`, regardless of `arcpy.env.overwriteOutput`) and staged `overwrite=True` (staging feature class in the target workspace, swap after success, cleanup on failure, failing row reported), followed by the spatial index and compact steps. Verify: real-ArcPy tests show the target survives the default case, a validation failure and an injected insert failure, and is replaced only by a successful explicit overwrite.
- [x] 5.6 Reduce `parquet_to_features` to a documented orchestrator. Verify: the function body reads as named helper calls, and the COORDINATES, H3, schema file, partition selection, sample count, spatial index and compact regression tests pass.

## 6. Toolbox and documentation

- [x] 6.1 Update `arcgis/ArcPy-Parquet-Tools.pyt` to the renamed keywords, passing `overwrite=arcpy.env.overwriteOutput`, and update the tool XML and `arcgis/README.md`. Verify: the toolbox loads and its tools run against generated data in ArcGIS Pro.
- [x] 6.2 Write the `README.md` and API documentation:
  - installation, including commit-SHA installation, and the ArcPy, licensing and GDAL prerequisites;
  - signatures and defaults for each public function;
  - append and overwrite semantics, with their risks;
  - the CRS decision table, the WGS 84 assumption warnings, and how to filter or escalate them;
  - the deviation from the GeoParquet `crs: null` definition;
  - examples of both conversion directions and of selecting a secondary geometry;
  - a short architecture overview of the helper modules.

  Verify: the documentation build succeeds and the examples run in the licensed environment.
- [x] 6.3 Write the `0.3.x` → `1.0.0` migration section, covering every breaking change in the proposal. Verify: each breaking change has before-and-after code.
- [x] 6.4 Document the licensed integration test procedure in `testing/README_TESTS.md`. Verify: following it runs the integration suite.

## 7. End-to-end verification

- [x] 7.1 Add licensed round-trip tests for point, line and polygon data covering:
  - attributes and nulls;
  - primary and secondary geometries;
  - partitions;
  - CRS projection and assumptions;
  - filtering and field selection;
  - batch boundaries;
  - naming;
  - append and overwrite.

  Verify: a licensed run uses real temporary feature classes and contains no skipped placeholders.
- [x] 7.2 Review the documentation of every public function and helper (type hints, Google-style `Args`/`Returns`/`Raises`, explanatory comments). Verify: a lint and docstring check passes, and no helper lacks a docstring.
- [x] 7.3 Run the offline tests, a clean build and install, `pip check`, and the full licensed integration suite. Record the results in CI or the PR test report. Run `openspec validate complete-geoparquet-converter --strict`. Verify: no errors or warnings.

## Workflow follow-up

- Archive the change after review and a successful licensed integration run, then tag `v1.0.0`.
