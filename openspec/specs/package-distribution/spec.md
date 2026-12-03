# package-distribution Specification

## Purpose

Makes `arcpy-parquet` buildable and installable from source control with its pip-installable runtime dependencies declared, while treating ArcPy and Esri licensing as separately supplied prerequisites.

## Requirements

### Requirement: Build from valid project metadata
The project SHALL provide valid `pyproject.toml` metadata that permits a standard build frontend to produce an sdist and wheel.

#### Scenario: Clean package build
- **WHEN** a clean environment runs the project's package build
- **THEN** the build produces both a source distribution and wheel without metadata errors

### Requirement: Release as a major version
The project SHALL release this change as version `1.0.0`. The version SHALL match in `pyproject.toml` and `arcpy_parquet.__version__`. The documentation SHALL include a migration section that maps each breaking change listed in the proposal to the calling code that replaces it.

#### Scenario: Version consistency
- **WHEN** the package is built and imported
- **THEN** the distribution version and `arcpy_parquet.__version__` are both `1.0.0`

#### Scenario: Migration guidance
- **WHEN** a `0.3.x` caller reads the migration section
- **THEN** it shows the replacement for every removed or renamed parameter, for the new overwrite defaults, and for the CRS assumption rules

### Requirement: Structure conversion logic as documented helpers
The public conversion functions SHALL be short orchestrators that call single-purpose internal helpers for validation, metadata, CRS, field planning, batch reading, batch conversion, part writing and output lifecycle. Every function and helper SHALL have type hints and a Google-style docstring (`Args`, plus `Returns`/`Raises` where applicable). Non-obvious logic SHALL carry explanatory comments. ArcPy-free helpers SHALL be unit-testable without ArcPy.

#### Scenario: Helper documentation
- **WHEN** a reviewer reads the conversion modules
- **THEN** each helper has a documented purpose, typed parameters, return value and raised errors, and the public functions read as a sequence of named steps

#### Scenario: Helper isolation
- **WHEN** offline unit tests import the metadata, CRS-decision, naming and compatibility helpers
- **THEN** the imports succeed without ArcPy

### Requirement: Make CRS assumptions observable
The package SHALL define a public `CrsAssumptionWarning` (a subclass of `UserWarning`). A single helper SHALL both emit it and log a WARNING-level message through the package logger, so that every WGS 84 assumption is reported the same way. Through the package's existing ArcPy logging handler, the logged message SHALL appear as an ArcGIS geoprocessing warning when ArcPy is active.

#### Scenario: Warning and log together
- **WHEN** any conversion assumes WGS 84
- **THEN** `CrsAssumptionWarning` is emitted, and a WARNING record naming the column and reason is logged

#### Scenario: Caller filters warnings
- **WHEN** a caller turns `CrsAssumptionWarning` into an error with Python's warning filters
- **THEN** the conversion fails before changing the output

### Requirement: Include package modules
The built wheel SHALL include the public package and all required subpackages.

#### Scenario: Installed utility subpackage
- **WHEN** the wheel is installed in a clean environment with its declared dependencies
- **THEN** `arcpy_parquet` and its required utility subpackage are importable

### Requirement: Declare pip-installable runtime dependencies
Project metadata SHALL declare the pip-installable runtime dependencies identified by auditing actual package imports. Optional-feature dependencies SHALL be represented as optional dependencies where appropriate.

#### Scenario: Dependency metadata
- **WHEN** the package is installed in a clean environment
- **THEN** its required runtime modules are available and package metadata does not omit dependencies used by supported default functionality

### Requirement: Treat ArcPy and Esri licensing as prerequisites
ArcPy and Esri licensing SHALL be documented as separately supplied prerequisites in a supported ArcGIS environment and SHALL NOT be presented as ordinary pip-installable dependencies.

#### Scenario: ArcPy setup documentation
- **WHEN** a user follows installation guidance for conversion APIs
- **THEN** the guide states that a supported ArcGIS environment and valid Esri licensing are required for ArcPy operations

### Requirement: Install from an immutable GitHub commit
Installation instructions and validation SHALL demonstrate installing the package from an immutable GitHub commit reference, with pip-installable runtime dependencies correctly declared.

#### Scenario: Commit-pinned installation
- **WHEN** a clean environment installs from a specific repository commit
- **THEN** installation succeeds and dependency checking reports no missing declared runtime dependencies

### Requirement: Separate offline tests from licensed integration tests
The project SHALL provide offline automated tests for metadata and other logic that does not require ArcPy, and integration tests that create and use real temporary feature classes in a supported licensed ArcPy environment. Mocks and skipped placeholders alone SHALL NOT satisfy integration coverage.

#### Scenario: Offline unit tests
- **WHEN** unit tests run in an environment without ArcPy
- **THEN** metadata and other ArcPy-independent behavior is exercised

#### Scenario: Licensed ArcPy integration tests
- **WHEN** integration tests run in a supported ArcGIS environment with a valid licence
- **THEN** real temporary point, line and polygon feature classes are created and conversion behavior is tested

### Requirement: Document supported installation and conversion workflows
Documentation SHALL describe package installation, ArcPy and licence prerequisites, public API defaults, overwrite and append semantics, CRS assignment and transformation behavior, and examples for both conversion directions and secondary geometry selection.

#### Scenario: User follows conversion documentation
- **WHEN** a user follows the documented examples in the supported ArcGIS environment
- **THEN** they can export a feature class, inspect geometry columns, import GeoParquet, and explicitly select a secondary geometry column
