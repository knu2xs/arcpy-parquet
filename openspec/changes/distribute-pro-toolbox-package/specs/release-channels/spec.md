# Spec Delta

## Purpose

Publishes `arcpy-parquet` to TestPyPI, PyPI, and a conda channel for ArcGIS Pro 3.5 and later, with metadata that installs cleanly into a cloned `arcgispro-py3` environment without disturbing Esri-managed packages.

## ADDED Requirements

### Requirement: Declare ArcGIS Pro 3.5 as the minimum supported platform
The project SHALL document ArcGIS Pro 3.5 or later as the only supported platform. Package metadata SHALL require Python 3.11 or later, matching the Python shipped with Pro 3.5.

#### Scenario: Supported platform stated
- **WHEN** a user reads the README or the installation page
- **THEN** it states that ArcGIS Pro 3.5 or later is required and that earlier releases are unsupported

#### Scenario: Older Python rejected
- **WHEN** a user tries to install the package into a Python 3.10 or earlier environment
- **THEN** the installer refuses because of the `requires-python` constraint

### Requirement: Keep dependency floors compatible with Pro 3.5
Each declared runtime dependency SHALL have a lower bound no higher than the version shipped in the Pro 3.5 `arcgispro-py3` environment, and SHALL have no upper bound unless a known incompatibility requires one.

#### Scenario: Install does not change Esri-managed packages
- **WHEN** the package is installed with pip or conda into a fresh clone of the Pro 3.5 `arcgispro-py3` environment
- **THEN** no package already present in the clone is upgraded, downgraded or removed

### Requirement: Never require ArcPy or GDAL as installable dependencies
Neither the PyPI nor the conda package SHALL declare `arcpy`, `arcgispro`, `gdal` or `libgdal` as dependencies. These come from the Pro installation.

#### Scenario: Metadata inspection
- **WHEN** the wheel metadata and the conda package's dependency list are inspected
- **THEN** none of `arcpy`, `arcgispro`, `gdal` or `libgdal` appears

### Requirement: Publish release candidates to TestPyPI
Each tagged pre-release SHALL publish an sdist and a wheel to TestPyPI under the name `arcpy-parquet`, using OIDC trusted publishing and a `testpypi` GitHub environment.

#### Scenario: Test a pinned release candidate
- **WHEN** a tester installs a specific release-candidate version from TestPyPI with PyPI as the dependency index
- **THEN** that exact pre-release and its toolbox files install without selecting a stable release from PyPI

### Requirement: Publish final releases to PyPI
Each tagged final release SHALL publish an sdist and a wheel to PyPI under the name `arcpy-parquet`. Both SHALL carry the same version as `arcpy_parquet.__version__` and SHALL use OIDC trusted publishing through the `pypi` GitHub environment.

#### Scenario: Install a final release from PyPI
- **WHEN** a user runs `pip install arcpy-parquet` in an activated cloned Pro environment
- **THEN** the released version installs along with the toolbox files

### Requirement: Publish to the personal conda channel
Each tagged release SHALL publish a `noarch: python` conda package named `arcpy-parquet`, at the same version, to the `knu2xs` channel on anaconda.org. Pre-releases SHALL use the `dev` label and final releases SHALL use `main`. Its dependencies SHALL be solvable from the `esri` and `conda-forge` channels.

#### Scenario: Install from conda
- **WHEN** a user runs `conda install -c knu2xs -c esri -c conda-forge arcpy-parquet` in an activated cloned Pro environment
- **THEN** the released version installs along with the toolbox files, without changing Esri-managed packages

### Requirement: Verify release contents before publishing
The release pipeline SHALL build the artifacts, verify that the wheel, sdist and conda package contain the toolbox and its XML, run the offline tests against the installed wheel, and publish nothing if any of these checks fails.

#### Scenario: Missing toolbox blocks release
- **WHEN** a built artifact lacks `esri/toolboxes/ArcPy-Parquet-Tools.pyt` or any required `*.pyt.xml`
- **THEN** the pipeline fails and nothing is uploaded to PyPI or the conda channel

#### Scenario: Pull request check
- **WHEN** a pull request changes packaging or toolbox files
- **THEN** CI builds the wheel and sdist and runs the same content checks without publishing

### Requirement: Document cloned-environment installation
Documentation SHALL explain how to clone `arcgispro-py3`, install with pip or conda into the clone, activate the clone in Pro, and find the tools under System Toolboxes. It SHALL explain that the default environment is read-only.

#### Scenario: New user installs
- **WHEN** a Pro 3.5 user follows the installation page from a fresh Pro install
- **THEN** they end with an active cloned environment in which `import arcpy_parquet` succeeds and the toolbox appears under System Toolboxes
