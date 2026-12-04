# Design

## Context

See `proposal.md` (Why) for motivation and `specs/` for the required behavior.

Current state:
- `pyproject.toml` uses setuptools with `packages.find` under `src/`. It sets `requires-python = ">=3.9"` and declares unpinned `pandas`, `pyarrow` and `tqdm`. No package data is declared.
- `arcgis/` contains the toolbox (`ArcPy-Parquet-Tools.pyt`, the `.pyt.xml` files) alongside developer-only content (`arcpy-parquet.aprx`, `arcpy-parquet.tbx`, `styles/`, `layer_files/`, and the Pro run-history folder `GpMessages/`). The toolbox must remain in this source location.
- The toolbox registers three tools: `GeoparquetToFeatureClass`, `FeatureClassToParquet` and `CreateSchemaFile`. `ArcPy-Parquet-Tools.ParquetToFeatureClass.pyt.xml` has no matching tool.
- The toolbox starts with an `importlib`/`sys.path` bootstrap that falls back to `../src`. It also imports the private helpers `arcpy_parquet.utils._pyt` and `arcpy_parquet.utils._pyarrow`.
- `.github/workflows/package.yml` already builds the sdist and wheel on Ubuntu, installs the wheel into a venv and runs `testing/unit`. No publishing workflow or conda recipe exists.

Pro 3.5 platform facts, taken from Esri's "Available third-party Python libraries" page for 3.5:
- Python 3.11.11
- pandas 2.2.3
- pyarrow 16.1.0
- tqdm 4.67.1
- python-duckdb 1.2.1

The package does not use DuckDB today and this change SHALL NOT add it as a dependency. The Pro 3.5 floor provides a supported baseline for a separately planned evaluation of DuckDB-backed processing.

## Goals / Non-Goals

**Goals:**
- One artifact per channel that delivers both the Python API and the toolbox, plus its XML help, to Pro 3.5+.
- Packaging that is checked in CI, so a release cannot ship without the toolbox.
- Repeatable, tag-driven releases to PyPI and a conda channel.

**Non-Goals:**
- `esri/arcpy/` wrappers that expose the tools as `arcpy.arcpyParquetTools.*` without `ImportToolbox`.
- Localized `esri/help/gp/messages` resources.
- Packaging for ArcGIS Server/Enterprise or ArcGIS Notebooks.
- conda-forge submission (it can follow once the channel recipe is stable).
- Adding DuckDB as a dependency or using it in this packaging change; the DuckDB evaluation is tracked separately in `../evaluate-duckdb-migration/`.
- Moving or shipping `arcpy-parquet.aprx`, `.tbx`, `styles/` or `layer_files/`; they stay in `arcgis/` for development use.

## Decisions

### D1. Keep `arcgis/` as the canonical toolbox source
Keep `ArcPy-Parquet-Tools.pyt` and its XML files in `arcgis/`, where developers can continue to open the source toolbox directly in Pro. Copy the toolbox and only the three XML files for registered tools into `arcpy_parquet/esri/toolboxes/` in build artifacts. Do not copy the orphan `ArcPy-Parquet-Tools.ParquetToFeatureClass.pyt.xml`.
- *Alternative:* move the toolbox into `src/arcpy_parquet/esri/toolboxes/`. Rejected because it removes the existing source-checkout workflow and makes `arcgis/` no longer the canonical location.

### D2. Use Hatchling `force-include` for build-time copies
Switch the build backend to Hatchling. Configure `force-include` for the wheel to map each selected file from `arcgis/` to `arcpy_parquet/esri/toolboxes/`, and for the sdist to retain the selected files in `arcgis/`. The source files are explicit rather than a wildcard so the orphan XML is excluded. Build a wheel both from the checkout and from the sdist to verify the sdist remains buildable.
```toml
[tool.hatch.build.targets.wheel.force-include]
"arcgis/ArcPy-Parquet-Tools.pyt" = "arcpy_parquet/esri/toolboxes/ArcPy-Parquet-Tools.pyt"
"arcgis/ArcPy-Parquet-Tools.pyt.xml" = "arcpy_parquet/esri/toolboxes/ArcPy-Parquet-Tools.pyt.xml"
"arcgis/ArcPy-Parquet-Tools.CreateSchemaFile.pyt.xml" = "arcpy_parquet/esri/toolboxes/ArcPy-Parquet-Tools.CreateSchemaFile.pyt.xml"
"arcgis/ArcPy-Parquet-Tools.FeatureClassToParquet.pyt.xml" = "arcpy_parquet/esri/toolboxes/ArcPy-Parquet-Tools.FeatureClassToParquet.pyt.xml"
"arcgis/ArcPy-Parquet-Tools.GeoparquetToFeatureClass.pyt.xml" = "arcpy_parquet/esri/toolboxes/ArcPy-Parquet-Tools.GeoparquetToFeatureClass.pyt.xml"
```

The sdist target uses the corresponding force-include mapping with `arcgis/` as the destination, preserving the original files as build inputs. Configure sdist file selection to include the Python package sources and only these selected `arcgis/` files; verify that developer-only `.aprx`, `.tbx`, styles, layer files, and run-history files are excluded.
- *Alternative:* `include-package-data = true` with a broad manifest. Rejected because it can sweep up unrelated ArcGIS project files and creates more than one source of truth.

### D3. Keep the source-checkout bootstrap, but prefer the installed package
Keep the existing `importlib.util.find_spec("arcpy_parquet")` check and `sys.path` fallback so the canonical toolbox remains usable from a source checkout. When the package is installed, the `find_spec` check succeeds and the fallback does not modify `sys.path`. The packaged copy therefore imports the installed package in Pro; the source copy continues to work for development. Keep the `h3` feature flag and toolbox identity unchanged.
- *Alternative:* remove the fallback. Rejected because it breaks the direct source-checkout workflow without improving installed-package behavior.

### D4. Retain one source toolbox; do not create an `arcgis/` stub
The file in `arcgis/` remains the canonical toolbox source and is copied during builds. Do not create a second hand-maintained stub or remove the source `.pyt`. Update documentation only as needed to explain the installed System Toolbox and the source-to-package copy.

### D5. Version floors remain compatible with Pro 3.5
In `pyproject.toml`:
- `requires-python = ">=3.11"`
- `pandas>=2.0`
- `pyarrow>=16.1`
- `tqdm>=4.66`
- keep the optional `h3>=4,<5`

Add `Programming Language :: Python :: 3.11`/`3.12`/`3.13` and `Operating System :: Microsoft :: Windows` classifiers, plus `[project.urls]`. Retain the current pandas floor of `>=2.0`; Pro 3.5 ships 2.2.3, which satisfies it. Keep floors rather than upper bounds so future compatible Pro releases can resolve newer packages.
- *Alternative:* raise the pandas floor to `>=2.2` or pin exact Pro 3.5 versions. Rejected because the existing floor is already satisfied and there is no demonstrated need to exclude compatible package versions.

### D6. Route release candidates to TestPyPI and final releases to PyPI
Add `.github/workflows/release.yml`. For a version tag it:
1. reuses the build and verification steps;
2. checks that the tag matches `arcpy_parquet.__version__`;
3. publishes pre-release tags to TestPyPI with `pypa/gh-action-pypi-publish` using OIDC trusted publishing and the `testpypi` GitHub environment;
4. publishes final tags to PyPI using OIDC trusted publishing and the `pypi` GitHub environment.

A pending trusted publisher must be configured on each index with the exact repository and workflow values, and with its matching environment name. No PyPI API token is stored.
- *Alternative:* `twine upload` with an API token. Rejected because it stores a long-lived secret.

### D7. Conda: a `noarch: python` recipe built with rattler-build and published to the `knu2xs` anaconda.org channel
`recipe/recipe.yaml` builds from the sdist with `pip install . --no-deps --no-build-isolation`. Run dependencies are:
- `python >=3.11`
- `pandas >=2.0`
- `pyarrow >=16.1`
- `tqdm >=4.66`

`h3` stays optional and is documented. The `noarch: python` package installs into any Pro environment's `site-packages`, so Pro discovers `esri/toolboxes` exactly as with the pip install. The recipe's `tests` section checks that the toolbox files exist inside the installed package. Release candidates upload to the `dev` label; final releases upload to `main`. Both uploads use the existing GitHub `pypi` environment and its `ANACONDA_API_KEY` secret.

Alternatives considered:
- **conda-forge now.** Deferred because feedstock review adds lead time, and conda-forge's `pyarrow`/`pandas` builds may differ from Esri's. The personal channel lets us check compatibility first.
- **conda-build with `meta.yaml`.** Rejected because rattler-build is faster and its v1 recipe format is accepted by conda-forge, so the same recipe can be reused later.
- **DuckDB as a runtime dependency now.** Deferred; Pro's conda package is named `python-duckdb` while PyPI calls it `duckdb`. The packaging change does not use DuckDB. See the separate evaluation change for dependency-resolution and migration analysis.

### D8. Packaging checks are an ArcPy-free script shared by CI and release
Add `scripts/verify_distribution.py`. It:
- opens a wheel, sdist, or extracted conda package;
- asserts that the wheel and conda package contain the toolbox at `arcpy_parquet/esri/toolboxes/`, and that the sdist retains the source files in `arcgis/`;
- parses the `.pyt` with `ast` (without importing ArcPy) to read the `self.tools` list from `Toolbox.__init__`;
- asserts that exactly one `ArcPy-Parquet-Tools.<Tool>.pyt.xml` exists for each tool and that no orphan XML is present.

`package.yml` calls it on every push and PR, and `release.yml` calls it before publishing. A focused offline unit test covers the `ast` tool-list parser.

### D9. Pro discovery is verified manually in a licensed environment
CI cannot run Pro. The release checklist in `docsrc/mkdocs/toolbox.md` (contributor section) covers this check:
1. Clone `arcgispro-py3` on Pro 3.5.
2. Install the release candidate wheel.
3. Activate the clone and restart Pro.
4. Confirm System Toolboxes lists the three tools and that their help renders.
5. Run each tool once.
6. Run `testing/integration`.

This is repeated on the newest Pro release before each minor version. Release-candidate verification uses both TestPyPI and the conda `dev` label.

### D10. Keep future DuckDB migration possible without implementing it here
Keep the current Arrow and GeoParquet contracts independent from the packaging mechanism. Do not introduce DuckDB dependencies or backend-specific objects in public APIs as part of this distribution change. A future DuckDB migration may use DuckDB for dataset scanning or writing while retaining Arrow batches as the boundary with ArcPy conversion and keeping GeoParquet metadata under explicit package control. This change adds no engine abstraction; the separate `../evaluate-duckdb-migration/` draft evaluates candidate responsibilities, parity, performance, memory, and Pro dependency resolution.

## Risks / Trade-offs

- **[Build-time copies drift from their source]:** Mitigation: include explicit source-to-destination mappings and validate wheel, sdist, and conda contents in CI.
- **[pip in a conda clone upgrades an Esri package]:** Mitigation: dependency floors satisfied by Pro 3.5, plus the release checklist step that diffs `conda list` before and after install.
- **[Wheel silently missing the XML]:** Mitigation: the D8 check fails CI and blocks release.
- **[Esri changes the `esri/toolboxes` discovery convention]:** Mitigation: the D9 manual check on each new Pro release.
- **[Package name squatted on PyPI or anaconda.org]:** Mitigation: register both names before implementation starts.
- **[TestPyPI is mistaken for the final channel]:** Mitigation: publish only pre-release tags there and pin the release-candidate version in tester instructions.

## Migration Plan

1. Land this change after `complete-geoparquet-converter` is archived. If `package-distribution` exists by then, convert overlapping requirements into MODIFIED deltas against it.
2. Merge the build-time package inclusion and CI changes. CI proves the wheel and sdist contents.
3. Configure the PyPI and TestPyPI trusted publishers, create the `testpypi` environment, and verify the `pypi` environment has `ANACONDA_API_KEY`.
4. Tag a release candidate (for example `v1.1.0rc1`); publish it to TestPyPI and the conda `dev` label.
5. Run the D9 checklist on Pro 3.5 against the release candidate from both channels.
6. Tag the final release; publish it to PyPI and the conda `main` label.

**Rollback:** yank the PyPI release and remove the conda upload. Users can reinstall the previous version, or pin `arcpy-parquet==1.0.0`; the source toolbox remains in `arcgis/` in the `v1.0.0` tag.

## Open Questions

- Release version number for this change (`1.1.0` assumed because distribution support changes while the Python API remains compatible). Confirm at tagging time.
