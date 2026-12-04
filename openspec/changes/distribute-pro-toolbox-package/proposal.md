# Proposal

## Why

`arcpy-parquet` is a functional extension for ArcGIS Pro users. Today a user has to install the Python package and then separately find and add `arcgis/ArcPy-Parquet-Tools.pyt` and its XML documentation by hand. Keeping those files in `arcgis/` as the canonical source, while copying them into the installed package during builds, lets a single `pip install` or `conda install` into a Pro environment add both the API and the tools listed under System Toolboxes. Once the `1.0.0` conversion work (`complete-geoparquet-converter`) is finished, this is the remaining step to make the project easy to distribute.

## What Changes

- Keep the Python toolbox and its XML metadata in `arcgis/` as the canonical source. Copy `ArcPy-Parquet-Tools.pyt`, `ArcPy-Parquet-Tools.pyt.xml`, and one `ArcPy-Parquet-Tools.<Tool>.pyt.xml` per registered tool into `arcpy_parquet/esri/toolboxes/` in built artifacts. Pro will discover the installed copy automatically.
- Configure the build to include the source files in sdists and their packaged copies in wheels, so builds from source distributions work as well as builds from the checkout.
- Keep the toolbox's source-checkout `sys.path` fallback. When the package is installed, the toolbox imports `arcpy_parquet` from that environment without changing `sys.path`.
- Declare ArcGIS Pro **3.5 or later** as the supported platform and align Python and dependency floors with that environment. Pro 3.5 includes DuckDB, making it a suitable baseline for a future evaluation of DuckDB-backed processing.
- Publish release candidates to TestPyPI and final releases to PyPI as `arcpy-parquet`.
- Publish a `noarch: python` conda package to the personal `knu2xs` channel on anaconda.org. Its dependencies come from the `esri` and `conda-forge` channels, and it never pulls in `arcpy` or `gdal`. conda-forge submission is out of scope: arcpy is not on conda-forge, and its builds of pyarrow and pandas may conflict with Esri's.
- Add CI checks that the built wheel contains the toolbox and XML files, and release automation for PyPI and the conda channel.
- Document installation:
  - clone `arcgispro-py3`, because the default environment is read-only;
  - install with pip or conda;
  - activate the clone in Pro;
  - find the tools under System Toolboxes.

## Capabilities

### New Capabilities
- `pro-toolbox-distribution`: packaging and discovery of the geoprocessing toolbox and its documentation through the installed `arcpy_parquet` package. This covers:
  - the `esri/` layout;
  - build-time inclusion of the toolbox and XML files;
  - automatic System Toolbox registration in Pro;
  - installed toolbox imports that do not modify `sys.path`.
- `release-channels`: publishing to TestPyPI, PyPI and a conda channel. This covers:
  - the supported ArcGIS Pro version floor (3.5+);
  - dependency compatibility with `arcgispro-py3`;
  - release automation and documented cloned-environment installation.

### Modified Capabilities
- None. The existing `package-distribution` capability remains in force. Revisit it during implementation only if this change actually alters one of its existing requirements.

## Impact

- **Files:**
  - `arcgis/` remains the source location; the build backend copies the toolbox and XMLs into `arcpy_parquet/esri/toolboxes/`.
  - `pyproject.toml` switches to Hatchling, gains build-time file mappings, the Python floor, dependency floors and URLs.
  - A new conda recipe (for example `conda/meta.yaml` or `recipe/recipe.yaml`).
  - New CI and release workflows.
  - `README.md`, `arcgis/README.md` and the `docsrc/` toolbox and install pages are updated.
- **Users:** Pro 3.5+ users install once into a cloned environment and find the tools under System Toolboxes. Users on earlier Pro versions are unsupported. The original `.pyt` remains available in the repository.
- **Dependencies:** no new runtime dependencies. `arcpy`, `gdal` and Esri licensing remain prerequisites supplied by Pro. Dependency floors (`pyarrow`, `pandas`, `tqdm`, optional `h3`) must be satisfiable without changing packages managed by Pro.
- **Infrastructure:** PyPI and TestPyPI trusted publishers, GitHub environments named `pypi` and `testpypi`, plus the `knu2xs` anaconda.org channel and its GitHub environment secret.
- **Validation constraint:** toolbox discovery requires a licensed ArcGIS Pro 3.5 environment and is covered by the manual release-candidate checklist.
