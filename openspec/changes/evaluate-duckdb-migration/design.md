# Design

## Context

See `proposal.md` for motivation and scope. The current implementation uses PyArrow in several distinct roles:

| Responsibility | Current areas | DuckDB evaluation |
|---|---|---|
| Read file schemas and GeoParquet metadata | `_metadata.py`, `_output.py`, `utils/_pyarrow.py` | Compare DuckDB metadata functions with the metadata guarantees currently enforced across parts |
| Scan datasets, select columns, filter, and read batches | `_import.py`, `utils/_pyarrow.py` | Strong candidate for DuckDB scans, subject to partition and bounded-batch parity |
| Build Arrow tables and map Arrow types to ArcPy fields | `_export.py`, `_import.py` | Keep Arrow as a possible interchange/type boundary; evaluate whether replacing these pieces adds value |
| Write Parquet parts and partitioned datasets | `_export.py` | Candidate for DuckDB writes, but GeoParquet metadata and transactional output behavior must remain package-owned and verified |
| Public API and toolbox orchestration | `__main__.py`, `__init__.py`, `.pyt` | Keep engine selection and connection objects out of public signatures and toolbox parameters |

ArcGIS Pro 3.5 ships Python 3.11.11 and `python-duckdb` 1.2.1. Esri's conda package name is `python-duckdb`; the PyPI distribution is `duckdb`. Availability in Pro is promising, but does not by itself prove that pip metadata, conda resolution, or upgrades in cloned Pro environments will use the Esri-managed build safely.

## Goals / Non-Goals

**Goals:**
- Determine which PyArrow responsibilities DuckDB can replace without changing the existing import, export, and inspection contracts.
- Compare correctness, memory use, performance, and install behavior in the supported Pro environment.
- Specify a small internal boundary for any operations selected for migration, without exposing either engine's types through public APIs.
- Keep Arrow as an interchange option and retain package-owned GeoParquet metadata handling where DuckDB cannot meet the required contract.

**Non-Goals:**
- Replace PyArrow wholesale or add DuckDB to current package dependencies before the evaluation passes its decision gate.
- Change public function signatures, GeoParquet behavior, ArcPy field mapping, or overwrite/append guarantees.
- Introduce a general plugin system or an engine abstraction for operations that remain unchanged.
- Depend on DuckDB's `spatial` extension or downloading extensions at runtime.

## Decisions

### D1. Evaluate by responsibility, not by replacing the library name

Run the evaluation against the responsibilities in the Context table. Prioritize dataset scanning, column projection, filtering, and partition reads first. Evaluate writing and metadata separately, because DuckDB's ability to process Parquet data does not establish that it preserves the package's GeoParquet metadata or staged-output guarantees.

**Alternative:** Replace every PyArrow call with DuckDB in one migration. Rejected for the draft because it combines independent compatibility risks and could discard useful Arrow-native operations without evidence.

### D2. Preserve a narrow engine-neutral boundary

If the evaluation supports production migration, keep public entry points path-and-options based. Internal helpers may use backend-specific connections and schema objects, but they must return or consume bounded Arrow record batches (or another explicitly agreed interchange contract) at the ArcPy conversion boundary. Add only the internal helpers needed for the chosen operations; do not create a generic engine registry.

Audit existing public and toolbox-facing helpers for PyArrow-specific argument or return types before changing them. Do not expose DuckDB connections, cursors, or PyArrow dataset objects as new public API.

**Alternative:** Keep DuckDB SQL and connections directly inside the public orchestration functions. Rejected because it couples the package interface to one engine and makes parity testing and future replacement harder.

### D3. Keep GeoParquet metadata and file lifecycle under explicit contract tests

The package remains responsible for validating geometry declarations and CRS metadata across all dataset parts, and for writing or verifying the `geo` metadata required by its output contract. Do not assume a DuckDB Parquet scan or write automatically preserves this metadata. Do not rely on the DuckDB spatial extension for WKB conversion or metadata, since extension installation may require network access.

Before adopting DuckDB for writes, prove that the resulting files meet the existing per-part geometry type, CRS, bounding-box, partition, append-compatibility, staging, and overwrite requirements. PyArrow may remain responsible for metadata inspection or final Arrow-based writes if that is the simpler reliable path.

**Alternative:** Treat DuckDB's Parquet output as GeoParquet without package-side checks. Rejected because the existing format contract includes metadata beyond ordinary Parquet columns.

### D4. Require behavioral parity before performance comparison

Use the existing export, import, and inspection tests as the baseline. Add parity cases only for behavior that is currently under-tested in a candidate path, including partitioned data, null and multiple geometry columns, mixed part metadata, CRS metadata, bounded batches, and failed staged writes. Compare both engines on identical inputs and outputs.

Measure representative Pro workloads for elapsed time and peak memory, including small files where startup cost matters and larger datasets where scanning and writing dominate. Agree on quantitative acceptance thresholds before deciding to migrate; do not infer success from a faster isolated query.

**Alternative:** Select DuckDB based only on benchmark speed. Rejected because a speedup is not sufficient if metadata, memory bounds, or Pro environment stability regress.

### D5. Treat dependency resolution in Pro as a release blocker

Test the Pro 3.5 cloned environment with its Esri-provided `python-duckdb` and the package's proposed pip and conda metadata. The evaluation must determine whether pip can safely recognize/reuse the Esri package or would install a conflicting PyPI `duckdb`, and whether the personal conda recipe can express the correct conda dependency name. Record the resolved versions and a before/after package-list diff.

Do not add an unconditional DuckDB dependency until both install channels resolve without replacing or upgrading Esri-managed packages. If that cannot be guaranteed, consider an optional extra or a documented conda-only dependency only after assessing the UX and support cost.

**Alternative:** Declare `duckdb` in `pyproject.toml` immediately because Pro 3.5 includes `python-duckdb`. Rejected until distribution-name and resolver behavior have been verified.

### D6. Keep PyArrow available as the interchange layer during migration

The initial migration, if approved, may use DuckDB for relational Parquet operations while retaining Arrow batches/tables at the boundary with existing conversion code. Remove PyArrow only if a separate test-backed decision demonstrates that it is no longer needed for metadata, types, interoperability, or efficient transfer.

**Alternative:** Remove PyArrow as soon as one scan or write path moves to DuckDB. Rejected because current code uses PyArrow for multiple independent roles.

## Risks / Trade-offs

- **[DuckDB or its Parquet behavior differs from PyArrow on partitions, types, nulls, or metadata]** -> Run the existing suite and targeted parity tests on Pro-compatible data before adopting each operation.
- **[DuckDB's Pro-supplied build is not recognized or selected by pip]** -> Test pip resolution in a cloned Pro 3.5 environment and inspect the resulting package list before adding a dependency.
- **[DuckDB writes ordinary Parquet but omits or changes GeoParquet metadata]** -> Keep metadata ownership in package code and validate every generated part; retain PyArrow for writing if needed.
- **[A single benchmark hides startup or memory regressions]** -> Benchmark small and large representative datasets, bounded and partitioned cases, and peak memory as well as elapsed time.
- **[Supporting both engines increases maintenance burden]** -> Keep any dual-engine period temporary, scoped to candidate operations, and remove the superseded path only after the migration decision and parity checks pass.
- **[Pro installations are offline or locked down]** -> Do not require runtime extension downloads or network access for core reads and writes.

## Migration Plan

1. Inventory PyArrow operations and separate data scanning/writing from metadata validation, Arrow/ArcPy conversion, and output staging.
2. Prototype DuckDB on the highest-value scan and filter path using Pro 3.5's shipped version; verify Arrow batch transfer and bounded memory.
3. Evaluate write and metadata paths independently, including package-owned `geo` metadata, partitioning, append compatibility, and staged overwrite behavior.
4. Run correctness parity tests and representative elapsed-time/peak-memory benchmarks. Agree on acceptance thresholds before selecting operations for migration.
5. Test PyPI and personal-conda dependency resolution in a cloned Pro 3.5 environment. Do not publish a required DuckDB dependency unless the Esri-managed package remains intact.
6. If the gate passes, implement only the selected operations behind the narrow internal boundary, run the full offline suite, then validate with the licensed Pro integration suite and both install channels.
7. If the gate fails, retain PyArrow and document the specific blocker; no production migration is required by this evaluation.

**Rollback:** If migrated operations fail parity, performance, or install checks, switch those operations back to the existing PyArrow path. Do not remove the fallback until validation on the supported Pro environment is complete.

## Open Questions

- Which representative dataset sizes, geometry mixes, and storage media should define the benchmark set?
- What performance threshold justifies the additional dependency and maintenance cost?
- Should DuckDB be a required dependency, an optional extra, or installed only through the Pro/conda environment if pip cannot safely reuse Esri's package?
- Which responsibilities, if any, can be removed from PyArrow after migration without weakening metadata validation or Arrow interoperability?
