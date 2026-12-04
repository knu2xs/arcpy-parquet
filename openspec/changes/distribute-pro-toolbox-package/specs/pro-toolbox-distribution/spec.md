# Spec Delta

## Purpose

Delivers the ArcPy-Parquet geoprocessing toolbox and its documentation inside the installed `arcpy_parquet` package, so ArcGIS Pro discovers the tools automatically after a pip or conda install.

## ADDED Requirements

### Requirement: Copy the source toolbox into the Esri extension layout
The repository SHALL keep the canonical Python toolbox in `arcgis/`, and built packages SHALL contain a copy at `arcpy_parquet/esri/toolboxes/ArcPy-Parquet-Tools.pyt`, following Esri's layout for extending geoprocessing through Python modules.

#### Scenario: Toolbox present after wheel install
- **WHEN** the wheel is installed into a Python environment
- **THEN** `ArcPy-Parquet-Tools.pyt` exists under the installed package's `esri/toolboxes/` directory

#### Scenario: Source toolbox retained in source distribution
- **WHEN** the sdist is unpacked
- **THEN** it contains the canonical `arcgis/ArcPy-Parquet-Tools.pyt` source and its required XML files

#### Scenario: Toolbox copied into wheel
- **WHEN** the wheel is built from either the checkout or an unpacked sdist
- **THEN** it contains `arcpy_parquet/esri/toolboxes/ArcPy-Parquet-Tools.pyt`

### Requirement: Ship toolbox and tool documentation
The package SHALL ship `ArcPy-Parquet-Tools.pyt.xml` and one `ArcPy-Parquet-Tools.<ToolName>.pyt.xml` for every tool the toolbox registers, next to the `.pyt`. It SHALL NOT ship tool XML for tools the toolbox does not register.

#### Scenario: Every registered tool is documented
- **WHEN** the toolbox's registered tool classes are compared with the shipped `*.pyt.xml` files
- **THEN** each registered tool has exactly one matching XML file and the toolbox-level XML is present

#### Scenario: Orphan documentation excluded
- **WHEN** a tool XML file has no matching registered tool (for example `ParquetToFeatureClass`)
- **THEN** that file is not included in the built wheel or sdist

### Requirement: Discover the toolbox as a system toolbox in Pro
When the package is installed in the active conda environment of ArcGIS Pro 3.5 or later, Pro SHALL list `ArcPy-Parquet-Tools` under System Toolboxes with its tools and help, without the user adding a toolbox manually.

#### Scenario: Tools appear after install
- **WHEN** a user installs the package into a cloned environment, activates it in Pro, and restarts Pro
- **THEN** the Geoprocessing pane lists `ArcPy-Parquet-Tools` with all registered tools under System Toolboxes

#### Scenario: Tool help available
- **WHEN** the user opens help for a listed tool or hovers over one of its parameters
- **THEN** Pro shows the description from the shipped tool XML

### Requirement: Prefer the installed package and retain source-checkout fallback
The toolbox SHALL import `arcpy_parquet` from the installed environment when available. It MAY modify `sys.path` to locate the repository's `src/` directory only when run from a source checkout where the package is not installed.

#### Scenario: Installed package takes precedence
- **WHEN** Pro loads the shipped toolbox
- **THEN** `arcpy_parquet` is imported from the installed package and `sys.path` is unchanged by the toolbox

#### Scenario: Source checkout fallback
- **WHEN** the canonical `.pyt` is opened from a source checkout where `arcpy_parquet` is not installed
- **THEN** the toolbox locates the repository's `src/` package, while the packaged copy continues to use the installed package

### Requirement: Preserve toolbox identity
The toolbox SHALL keep the label `ArcPy-Parquet-Tools`, the alias `arcpyParquetTools`, and its existing tool class names, so scripts and models that call the tools by alias continue to resolve.

#### Scenario: Alias call after migration
- **WHEN** a script imports the installed toolbox with `arcpy.ImportToolbox` and calls a tool as `arcpy.<ToolName>_arcpyParquetTools`
- **THEN** the tool resolves and runs as it did from the standalone `.pyt`
