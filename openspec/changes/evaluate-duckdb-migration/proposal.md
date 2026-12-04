# Proposal

## Why

`arcpy-parquet` currently uses PyArrow for Parquet metadata, dataset scanning, writing, Arrow schemas, and batch interchange. ArcGIS Pro 3.5 includes `python-duckdb`, so this change will evaluate where DuckDB can replace PyArrow processing while preserving the package's GeoParquet behavior, bounded-memory guarantees, and public API.

## What Changes

- Evaluate the compatibility, performance, and deployment implications of using DuckDB for substantial portions of Parquet processing in supported ArcGIS Pro environments.
- Define an incremental migration approach that keeps Arrow as the interchange format where it is useful and separates engine-specific work from ArcPy conversion and GeoParquet metadata handling.
- Identify which PyArrow responsibilities should remain, which are candidates for DuckDB, and which require package-owned logic regardless of engine.
- Establish parity tests, benchmarks, dependency strategy, and acceptance criteria before any production migration.
- Keep current user-visible behavior and public function signatures unchanged. Do not add DuckDB as a dependency unless the evaluation supports migrating production functionality.

## Capabilities

### New Capabilities

None. The change is an internal feasibility evaluation and implementation plan; it introduces no new user-visible behavior.

### Modified Capabilities

None. Existing GeoParquet import, export, and inspection requirements remain the compatibility baseline.

## Impact

- **Code areas to evaluate:** `src/arcpy_parquet/_export.py`, `_import.py`, `_metadata.py`, `_output.py`, `utils/_pyarrow.py`, and `__main__.py`.
- **Runtime environments:** ArcGIS Pro 3.5 and later, where Esri supplies `python-duckdb`; development and CI environments must also be able to install the appropriate DuckDB distribution.
- **Packaging:** PyPI calls the package `duckdb`, while the Esri/conda package is named `python-duckdb`. Do not add either dependency until the migration decision is made.
- **Compatibility:** Existing public API, GeoParquet metadata, partitioning, filtering, CRS handling, output safety, and bounded-memory behavior must be retained.
- **Scope:** This draft plans evaluation and a gated migration. It does not replace PyArrow wholesale or implement an engine abstraction before the candidate operations and acceptance criteria are established.
