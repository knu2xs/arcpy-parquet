# Tasks

## 1. Preserve the source toolbox and copy it into the package

- [x] 1.1 Keep `arcgis/ArcPy-Parquet-Tools.pyt` and its XML files as the canonical source; verify the source toolbox retains the label `ArcPy-Parquet-Tools`, alias `arcpyParquetTools`, and the three registered tool classes.
- [x] 1.2 Switch `pyproject.toml` to Hatchling and add explicit force-include mappings: wheel destinations under `arcpy_parquet/esri/toolboxes/`, sdist destinations under `arcgis/`. Verify the sdist retains the source files but excludes developer-only ArcGIS projects, styles, and history, and wheels built both from the checkout and from the unpacked sdist contain the packaged toolbox and its four required XML files.
- [x] 1.3 Keep the source-checkout `sys.path` fallback, but verify the packaged toolbox imports the installed package without changing `sys.path`; compile-check the `.pyt` via a temporary `.py` copy and verify the source checkout still locates `src/`.

## 2. Verify built artifacts

- [x] 2.1 Create `scripts/verify_distribution.py`. It checks wheel, sdist, and extracted conda artifacts for the expected source or package paths, reads `Toolbox.tools` from the `.pyt` with `ast`, and fails on a missing or orphan tool XML. Type hints and Google-style docstrings are required. Verify success on built artifacts and failure when a required XML is removed.
- [x] 2.2 Add a focused offline unit test in `testing/unit/` for the `ast` tool-list parser, covering a matching tool set and an orphan or missing XML. Verify with `python -m pytest testing/unit -q`.
- [ ] 2.3 Add a step to `.github/workflows/package.yml` that runs `scripts/verify_distribution.py` on the wheel and sdist and asserts the installed package's `esri/toolboxes/ArcPy-Parquet-Tools.pyt` exists. Verify that the workflow passes on the PR.

## 3. Align metadata with Pro 3.5

- [x] 3.1 Set `requires-python = ">=3.11"` and the dependency floors `pandas>=2.0`, `pyarrow>=16.1` and `tqdm>=4.66` (keep `h3>=4,<5` optional). Add the Python 3.11–3.13 and Windows classifiers and `[project.urls]`. Verify that `python -m build` succeeds and that `pip install` of the wheel into a Python 3.10 venv is refused.
- [x] 3.2 Update the CI Python matrix in `package.yml` to cover 3.11 and 3.13. Verify that both jobs pass.
- [x] 3.3 Confirm that wheel metadata (`Requires-Dist`) and conda dependencies contain no `arcpy`, `arcgispro`, `gdal` or `libgdal`, and add this as an assertion in `scripts/verify_distribution.py`. Verify the focused verifier tests still pass. Do not add DuckDB as a dependency in this change.

## 4. Conda recipe

- [x] 4.1 Add `recipe/recipe.yaml` (rattler-build, `noarch: python`). It builds with `pip install . --no-deps --no-build-isolation`, has the run dependencies `python >=3.11`, `pandas >=2.0`, `pyarrow >=16.1` and `tqdm >=4.66`, and a test that imports `arcpy_parquet` and asserts the toolbox and XML files exist. Verify that `rattler-build build --recipe recipe -c esri -c conda-forge` succeeds and that its tests pass.
- [x] 4.2 Run `scripts/verify_distribution.py` against the extracted `.conda` package and confirm its dependency list has no `arcpy`, `arcgispro`, `gdal` or `libgdal`. Verify that the script exits 0.
- [ ] 4.3 Add a conda build job to CI (Windows runner) that runs 4.1 and 4.2 without uploading. Verify that the job passes on the PR.

## 5. Release automation

- [x] 5.1 Create `.github/workflows/release.yml`. On version tags it builds the wheel, sdist, and conda package; runs `verify_distribution.py` and the offline tests; and checks that the tag equals `arcpy_parquet.__version__`. Route pre-release tags to TestPyPI (`testpypi` environment) and the conda `dev` label; route final tags to PyPI (`pypi` environment) and conda `main`. Use OIDC for both PyPI indexes and the `ANACONDA_API_KEY` secret from the `pypi` environment for Anaconda uploads. Verify mismatched tags and missing XML stop publication.
- [ ] 5.2 Verify the existing PyPI pending publisher uses the exact repository, `release.yml` workflow, and `pypi` environment; configure the corresponding TestPyPI publisher and `testpypi` environment; verify the GitHub `pypi` environment exposes `ANACONDA_API_KEY` to the conda upload job.
- [x] 5.3 Document maintainer release steps in the contributor section of `docsrc/mkdocs/toolbox.md`: both trusted publishers, both GitHub environments, the Anaconda secret, candidate/final tags and channel destinations, a pinned TestPyPI install command, and the D9 Pro 3.5 checklist including a `conda list` diff. Verify that the page builds with the docs workflow.

## 6. User documentation

- [x] 6.1 Update the installation section of `README.md` and `docsrc/mkdocs/index.md`:
  - Pro 3.5+ requirement;
  - why the default environment is read-only;
  - how to clone `arcgispro-py3`;
  - `pip install arcpy-parquet` or `conda install -c knu2xs -c esri -c conda-forge arcpy-parquet`;
  - activating the clone and restarting Pro;
  - where the tools appear under System Toolboxes.

  Verify that the docs build and that the commands match the published names.
- [x] 6.2 Update `docsrc/mkdocs/toolbox.md` to describe the installed system toolbox and its build-time copy from `arcgis/`, including calling tools by alias through `arcpy.ImportToolbox`. Verify that the page builds and accurately explains both the source and installed locations.
- [x] 6.3 Update `arcgis/README.md` if needed to identify the source toolbox as canonical and explain that builds copy it into the installed package. Verify that its description matches the actual build mappings.

## 7. Integration check in ArcGIS Pro 3.5

- [ ] 7.1 On ArcGIS Pro 3.5, install the published release candidate from TestPyPI into a fresh clone and run the D9 checklist:
  1. Clone `arcgispro-py3` and diff `conda list`.
  2. Install the exact release-candidate version from TestPyPI using TestPyPI for the package and PyPI for its dependencies.
  3. Activate the clone and restart Pro.
  4. Confirm System Toolboxes lists the three tools with XML help.
  5. Run each tool once.
  6. Run `python -m pytest testing/integration`.

  Verify that every step passes and that the `conda list` diff shows only `arcpy-parquet` added.
- [ ] 7.2 Repeat 7.1 with the release candidate from the conda `dev` label. Verify the same results and confirm the candidate has not replaced Esri-managed packages.

## Workflow follow-up

- `complete-geoparquet-converter` is archived. Review the existing `package-distribution` specification before implementation and add MODIFIED deltas only for requirements whose behavior this change supersedes.
- Register the `arcpy-parquet` project on TestPyPI if needed, configure its pending publisher and `testpypi` GitHub environment, and verify PyPI trusted publishing uses the existing `pypi` environment. The Anaconda upload token is stored there as `ANACONDA_API_KEY`.
- Confirm the release version (1.1.0 assumed), bump `pyproject.toml` and `__version__`, then tag a release candidate, rerun 7.1 and 7.2 against the published artifacts, and tag the final release.
- Use the separate `../evaluate-duckdb-migration/` change to evaluate future DuckDB adoption; do not add an engine abstraction or DuckDB dependency as part of this packaging change.
- Archive this change after release.
