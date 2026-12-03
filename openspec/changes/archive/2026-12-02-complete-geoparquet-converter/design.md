# Design

## Context

See `proposal.md` for the implementation assessment and the list of breaking changes.

**Where the code lives today:**
- `src/arcpy_parquet/__main__.py` holds the conversion code in two long functions.
- `src/arcpy_parquet/utils/_pyarrow.py` holds the GeoParquet metadata helpers.
- `src/arcpy_parquet/utils/_logging.py` provides `get_logger` and `ArcpyHandler`. `ArcpyHandler` sends WARNING records to `arcpy.AddWarning`.

**Constraints:**
- The toolbox (`arcgis/ArcPy-Parquet-Tools.pyt`) calls both functions by keyword.
- Importing the package currently requires ArcPy and GDAL.
- The actual third-party imports are `pyarrow`, `pandas`, `tqdm` and, optionally, `h3`. `arcpy` and `osgeo` are supplied by the ArcGIS environment.

The user has approved merging the new capabilities into the existing functions, reordering the signatures logically, and releasing a major version (`1.0.0`). They also asked for the logic to be split into small, documented helpers. A `null` GeoParquet CRS is treated as WGS 84, and every WGS 84 assumption must issue a warning and log it.

## Goals / Non-Goals

**Goals:**

- One export function and one import function. Each is a short, readable orchestrator built from single-purpose helpers.
- Logically ordered, keyword-only options, with mode-specific options validated up front.
- One consistent, observable rule for when WGS 84 is assumed.
- Bounded memory use in both directions. No destructive behaviour by default, and staged replacement when the caller explicitly asks for it.
- ArcPy-free metadata inspection and offline-testable helpers.

**Non-Goals:**

- Keeping the `0.3.x` signatures compatible. This is a major release.
- Reworking the `create_schema_file` behaviour beyond what the moved helpers require.
- Supporting several processes writing to one output dataset at the same time.
- Adding new toolbox tools. Only keyword updates and documentation are in scope.

## Decisions

### 1. Extend the existing functions; add only `get_geometry_columns`

There are no new conversion functions. Duplicating them would mean two code paths with different defaults and CRS rules. Because breaking changes are acceptable, one path with corrected defaults is simpler to understand and maintain. `get_geometry_columns` is new because it does not need ArcPy and serves a different purpose.

**Alternative:** add separate `features_to_geoparquet`/`geoparquet_to_features` functions and keep the old ones frozen. Rejected because it duplicates logic, splits the documentation, and leaves the old functions unsafe.

### 2. Target signatures

Inputs come first and are positional. Every option is keyword-only, grouped as: what to read → geometry → CRS → organisation and execution → existing output. The `*` makes `0.3.x` positional calls fail loudly instead of binding arguments to the wrong parameters.

```python
SpatialReferenceLike = Union["arcpy.SpatialReference", int, str]

def features_to_parquet(
    input_features: Union[Path, str],
    output_parquet: Union[Path, str],
    *,
    # what to read
    fields: Optional[Sequence[str]] = None,
    where_clause: Optional[str] = None,
    # geometry
    include_geometry: bool = True,
    geometry_format: Literal["GEOPARQUET", "XY", "GEOJSON", "JSON", "H3"] = "GEOPARQUET",
    centroid_column: Optional[str] = None,
    h3_resolution: int = 9,
    # coordinate reference system
    output_spatial_reference: Optional[SpatialReferenceLike] = None,
    # output organisation and execution
    partition_columns: Optional[Union[Sequence[str], str]] = None,
    part_name: Optional[str] = None,
    batch_size: int = 300_000,
    # existing output
    overwrite: bool = False,
) -> Path: ...

def parquet_to_features(
    parquet_path: Union[Path, str],
    output_feature_class: Union[Path, str],
    *,
    # what to read
    parquet_partitions: Optional[str] = None,
    schema_file: Optional[Union[Path, str]] = None,
    sample_count: Optional[int] = None,
    # geometry
    geometry_format: Literal["GEOPARQUET", "COORDINATES", "H3"] = "GEOPARQUET",
    geometry_column: Optional[str] = None,
    coordinate_columns: Optional[tuple[str, str]] = None,
    h3_column: Optional[str] = None,
    # coordinate reference system
    source_spatial_reference: Optional[SpatialReferenceLike] = None,
    output_spatial_reference: Optional[SpatialReferenceLike] = None,
    transformation: Optional[str] = None,
    # execution
    batch_size: int = 300_000,
    # output
    overwrite: bool = False,
    build_spatial_index: bool = True,
    compact: bool = True,
) -> Path: ...

def get_geometry_columns(parquet_path: Union[Path, str]) -> list[str]: ...
```

**Parameter changes for import:**
- `geometry_column` is split into three parameters, one per mode, so each has a single meaning and type.
- `spatial_reference` is removed. It is replaced by `source_spatial_reference` (assigns a CRS) and `output_spatial_reference` (transforms coordinates).
- Because the old keyword no longer exists, old calls raise `TypeError`. The change in meaning therefore cannot happen silently.

### 3. Module layout and helper decomposition

The public functions become orchestrators of roughly 30–60 lines. Each reads as a series of named steps:

1. Validate the options.
2. Plan the work.
3. Prepare the output.
4. Stream the batches.
5. Finalise.

Helpers live in internal modules grouped by concern:

| Module | ArcPy? | Responsibility | Representative helpers |
|---|---|---|---|
| `_errors.py` | No | Exception and warning types | `GeoParquetMetadataError`, `GeometryColumnError`, `IncompatibleDatasetError`, `OutputExistsError`, `ArcPyUnavailableError`, `CrsAssumptionWarning` |
| `_metadata.py` | No | Read, validate and query GeoParquet metadata | `list_parquet_parts`, `read_file_geo_metadata`, `read_dataset_geo_metadata` (validated across parts), `ordered_geometry_columns`, `select_geometry_column`, `get_geometry_columns` |
| `_crs.py` | Optional (GDAL/ArcPy only for resolution) | CRS decisions | `CrsResolution` dataclass, `resolve_source_crs`, `warn_assumed_wgs84`, `plan_crs` (source, output, transform?), `spatial_reference_to_projjson` |
| `_naming.py` | No | Part file names | `sanitize_part_name`, `new_run_token`, `part_filename` |
| `_export.py` | Yes | Export steps | `validate_export_options`, `resolve_export_fields`, `iter_feature_batches` (generator over a `SearchCursor` with `where_clause` and spatial reference), `batch_to_table` (dispatches by format), `build_part_geo_metadata` (per-part types and bbox), `write_part` |
| `_import.py` | Yes | Import steps | `validate_import_options`, `open_scanner`, `plan_target_schema` (bounded text-length pass), `make_geometry_builder` (dispatches by mode), `iter_insert_rows` (generator feeding `InsertCursor`) |
| `_output.py` | Partly | Output lifecycle | `inspect_existing_dataset`, `check_append_compatibility`, `staged_directory` (context manager), `swap_dataset`, `staged_feature_class` (context manager), `replace_feature_class` |

**Existing code:**
- `utils/_pyarrow.py` helpers are moved into or reused by these modules. Moved helpers keep working import shims within the package for the duration of this change.
- `__main__.py` keeps `create_schema_file` and the public orchestrators.

**Documentation standard (AGENTS.md):**
- Type hints everywhere.
- Google-style docstrings with `Args`/`Returns`/`Raises`, using `!!! note`/`!!! warning` blocks where they help.
- Comments explain *why* for non-obvious logic, such as CRS precedence, staging and the swap order, per-part bbox calculation, and the flush boundary.
- Comments do not restate the code.

**Additional rules:**
- ArcPy is imported lazily inside the ArcPy-dependent helpers. If it is missing, those helpers raise `ArcPyUnavailableError`.
- Following AGENTS.md:
  - attribute writes use `arcpy.da` cursors fed by generators;
  - intermediate ArcPy datasets use the `memory` workspace when a step needs one, such as staging geometry repairs. A staged *target* feature class must live in the target workspace so that replacement is a rename within that workspace.

**Alternative:** keep the logic in `__main__.py` and add inner functions. Rejected because inner functions cannot be unit-tested offline and the file would stay hard to read.

### 4. One rule for assuming WGS 84

`resolve_source_crs(column_metadata, source_override)` returns `CrsResolution(spatial_reference, assumed: bool, reason: str | None)`:

| Input | Result | Warning |
|---|---|---|
| `source_override` given | the override | none |
| `crs` resolves by identifier (`EPSG:n`, `OGC:CRS84`) | that CRS | none |
| `crs` object without a usable id, but its PROJJSON resolves through GDAL/ArcPy | that CRS | none |
| `crs` object that cannot be resolved | WGS 84 | yes, naming the definition |
| `crs` member absent | WGS 84 (OGC:CRS84) | yes |
| `crs: null` | WGS 84 | yes (deviation from GeoParquet's "unknown" meaning) |
| COORDINATES mode without an override | WGS 84 | yes |
| H3 mode | WGS 84 by definition | none |

Whenever `assumed` is true, the orchestrator calls `warn_assumed_wgs84(column, reason)`. This one helper:
- calls `warnings.warn(..., CrsAssumptionWarning, stacklevel=...)`, so the warning points at the caller's line;
- logs the same message through `get_logger(logger_name="arcpy_parquet")` at WARNING level, which `ArcpyHandler` sends to `arcpy.AddWarning`.

Resolution, and therefore the warning, happens during validation, before any output is touched. A caller who turns the warning into an error with a warnings filter therefore aborts safely.

`plan_crs(resolution, output_override, transformation)` decides:
- the CRS of the input geometry;
- the CRS of the feature class;
- whether to project, and with which transformation.

Projection happens only when the output CRS differs from the source CRS. Coordinates are never relabelled.

On export, a source whose spatial reference is unknown writes `crs: null` (correct under the GeoParquet specification). Export then calls the same warning helper with a message that this package's readers will interpret the coordinates as WGS 84.

**Alternative:** treat `crs: null` as unknown and fail, as GeoParquet specifies. Rejected by the user in favour of a warned WGS 84 assumption.

### 5. Streaming in both directions

**Export:**
- `iter_feature_batches` yields lists of at most `batch_size` rows from one `SearchCursor`, created with the selected fields, `where_clause` and output spatial reference.
- Flushing is driven by the generator, so the last partial batch is always yielded.
- No `GetCount` is involved.

**Import:**
- `open_scanner` builds a `pyarrow.dataset` scanner over only the required columns, with Hive partitioning and the partition filter.
- Each record batch is converted and inserted before the next is read.
- If text field lengths must be found by a pre-pass, that pass scans only the string columns, in bounded batches. When a schema file supplies the lengths, the pre-pass is skipped.

**Alternative:** `dataset.read().to_batches()`. Rejected because it loads the whole table into memory.

### 6. Per-part, per-column metadata

`build_part_geo_metadata` computes, for each geometry column in the batch being written:
- the encoding;
- the geometry types actually present, including the `Multi*` forms;
- the CRS (PROJJSON from the output spatial reference, or `null` when it is unknown);
- the bbox, from that batch's non-null geometries only.

The original geometry is primary. `centroid_column` is a second WKB column, filled from each feature's `centroid`, or null for a null shape. It is declared as `Point` with the same CRS.

**Alternative:** write centroid X/Y columns. Rejected because they are not a declared geometry and cannot be selected on import.

### 7. Output lifecycle

**Export:**

| Situation | Behaviour |
|---|---|
| Output missing or empty | Create it. |
| Recognised dataset, `overwrite=False` | `check_append_compatibility` reads only the existing footers and compares field names/types, partition fields, the geometry format and the geometry declarations including CRS. If compatible, write new uniquely named parts. Otherwise raise `IncompatibleDatasetError` before writing. |
| Unrecognised content | Raise without changes. |
| `overwrite=True` | Write to a sibling staging directory (`.<name>.staging-<token>`). After success, rename the old dataset aside, rename the staging directory into place, then delete the old dataset. On failure, delete only the staging directory. Only recognised Parquet dataset content is ever deleted. |

Part filenames follow `part-{sanitized part_name or "data"}-{run_token}-{seq:05d}.parquet`.

**Import:**
- All validation happens before any ArcPy write: input path, metadata, geometry selection, CRS, options and target existence.
- With `overwrite=False`, an existing target raises `OutputExistsError`, whatever `arcpy.env.overwriteOutput` is set to.
- With `overwrite=True`, the import writes to a uniquely named staging feature class in the target workspace. After success, it deletes the target and renames the staging feature class into its place. On failure, it deletes the staging feature class and reports the failing row position.
- The spatial index and compact steps run after the swap.

**Toolbox:** the toolbox passes `overwrite=arcpy.env.overwriteOutput`, so the geoprocessing overwrite setting still applies to tool users. It also passes the renamed CRS and geometry keywords.

### 8. Packaging, version and tests

**Packaging:**
- Fix the TOML syntax and set the version to `1.0.0` in both `pyproject.toml` and `__init__.py`.
- Declare the audited dependencies (`pyarrow`, `pandas`, `tqdm`), with `h3` as an extra.
- Use package discovery that includes `arcpy_parquet.utils` and any new modules.
- ArcPy and GDAL are not pip requirements.
- `__init__.py` exports the conversion functions lazily, so `import arcpy_parquet` and `get_geometry_columns` work without ArcPy.

**Tests:**
- `testing/unit/` needs no ArcPy. It covers metadata, ordering, the CRS decision table, the warning helper, naming, compatibility comparison and option validation.
- `testing/integration/` creates real temporary file geodatabase point, line and polygon feature classes under a licensed ArcGIS environment. Its fixtures do not set the global overwrite flag.
- CI builds the package, installs the wheel into a clean environment, runs `pip check` and runs the offline tests.
- The procedure for the licensed integration tests, and installation from a commit SHA, are documented and run before release.

## Risks / Trade-offs

- **Breaking signature changes affect existing scripts.** Mitigations:
  - keyword-only options and the removed keywords fail loudly;
  - a migration table is published;
  - the version is `1.0.0`;
  - callers who need the old behaviour can pin `0.3.0`.
- **Treating `crs: null` as WGS 84 can mislabel data that is genuinely unknown.** Mitigations:
  - a warning is always issued and logged;
  - `source_spatial_reference` overrides the assumption;
  - callers can turn the warning into an error;
  - the deviation from the GeoParquet specification is documented.
- **Warning on an absent `crs` may be noisy for spec-compliant CRS84 files.** This is accepted, to satisfy "warn whenever WGS 84 is assumed". The documentation shows how to filter the warning.
- **Many small modules increase the number of files.** Mitigation: each module documents its purpose, and the README includes a short architecture overview.
- **Pip dependencies can conflict with packages managed by ArcGIS.** Mitigations: check dependency floors against the supported ArcGIS Pro Python, never install ArcPy or GDAL through pip, and document a cloned environment.
- **The rename-based swap can fail between steps.** Mitigations: keep the old dataset until the new one is in place, test the swap behaviour of each workspace type, and document the guarantees as tested.
- **Concurrent writers can race between the compatibility check and the write.** Mitigation: unique run tokens. Concurrent writing to one dataset is documented as unsupported.
- **Some ArcPy field types have no lossless Arrow equivalent.** Mitigation: fail clearly instead of silently changing the type.

## Migration Plan

1. Publish a `0.3.x` to `1.0.0` migration table in `README.md`. It maps the following to their replacements:
   - the positional arguments;
   - `spatial_reference` → `source_spatial_reference`/`output_spatial_reference`;
   - `geometry_column` (COORDINATES/H3) → `coordinate_columns`/`h3_column`;
   - import overwrite → `overwrite=True`;
   - CRS assumption warnings and how to filter or escalate them.
2. Update the toolbox in the same change, so the shipped tools keep working.
3. Validate the build, installation and offline tests in clean environments, and run the licensed integration tests before tagging `v1.0.0`.
4. To roll back, pin consumers to the `0.3.0` commit. Datasets written by `1.0.0` remain readable GeoParquet. Any per-part metadata corrections are valid under the specification.
