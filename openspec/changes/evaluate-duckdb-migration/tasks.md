# Tasks

## 1. Establish the baseline

- [ ] 1.1 Audit current PyArrow call sites, public and toolbox-facing signatures, test coverage, and existing GeoParquet guarantees; record the responsibility-to-module map in `design.md` and verify it against the current source.
- [ ] 1.2 Agree on representative datasets and measurable acceptance criteria for correctness, bounded memory, runtime, and peak memory; record the thresholds in `design.md` before running comparative benchmarks.

## 2. Evaluate Pro compatibility

- [ ] 2.1 In a disposable ArcGIS Pro 3.5 clone, prototype DuckDB 1.2.1 reads for the highest-value scan, projection, filtering, and partition cases; verify bounded Arrow batches and do not modify production modules.
- [ ] 2.2 Prototype DuckDB Parquet writes separately; verify output schema, partition layout, and whether GeoParquet `geo` metadata can be preserved or must remain package-owned, including confirmation that no spatial extension download is required.
- [ ] 2.3 Compare dependency resolution for the Esri `python-duckdb` package and PyPI `duckdb` through both pip and the personal conda channel; record versions and verify a before/after package-list diff shows no Esri-managed package changed.

## 3. Test parity and performance

- [ ] 3.1 Run candidate operations against the existing PyArrow baseline for filtering, partitioned datasets, nulls, multiple geometry columns, CRS metadata, and inconsistent part metadata; record any behavior differences and verify all current contracts remain testable.
- [ ] 3.2 Benchmark the agreed small and large workloads for elapsed time and peak memory, including bounded batches; compare results to the thresholds from 1.2 and record the measurements in `design.md`.
- [ ] 3.3 Review write behavior for per-part GeoParquet geometry types and bounding boxes, append compatibility, staged overwrite, and failure rollback; verify each guarantee has a parity test or a documented reason to retain PyArrow for that responsibility.

## 4. Make the migration recommendation

- [ ] 4.1 Update `design.md` with the evaluation results, dependency recommendation, selected candidate responsibilities, proposed internal reader/writer boundary, and any operations that should remain on PyArrow; verify the recommendation cites the measured results.
- [ ] 4.2 Present a go/no-go recommendation to the maintainer; if proceeding, create a separate implementation change with concrete tasks and tests, and verify this evaluation change itself contains no production-engine migration.

## Workflow follow-up

- Archive this evaluation after the go/no-go decision and review.
- If approved, implement the selected DuckDB responsibilities in a separate change; keep the existing PyArrow path available until parity and Pro installation checks pass.
