# Test procedure

The test suite separates ArcPy-free unit tests from integration tests that
create real temporary geodatabases and feature classes.

## Requirements

- A supported ArcGIS Pro Python environment with an available ArcPy module and
  valid Esri licensing for integration tests.
- `pyarrow`, `pandas`, `tqdm`, and `pytest` installed in that environment.
- The optional `h3` dependency is needed only for H3 tests.

ArcPy and Esri licensing are provided by ArcGIS; do not install ArcPy from pip.
Run all commands from the repository root using the Python executable for the
licensed ArcGIS environment.

## Run offline tests

These tests do not require ArcPy or an Esri license:

```shell
python -m pytest testing/unit -v
```

## Run licensed integration tests

```shell
python -m pytest testing/integration -v
```

The integration fixtures create and remove temporary file geodatabases and
real point, polyline, and polygon feature classes. Tests generate their own
Parquet inputs and outputs; sample data in `data/sample/` is not required.
Coverage includes conversion in both directions, CRS projection/assumption,
field selection, SQL filters, nullable values, secondary geometry selection,
centroids, Hive partitions, batch boundaries, named parts, append/overwrite,
metadata errors, and schema-file imports.

Tests that specifically exercise the optional H3 dependency are skipped only
when `h3-py` is not installed. Install the project extra in the licensed
environment to run them:

```shell
python -m pip install ".[h3]"
```

## Build and validate an install

In a clean Python environment with the build frontend available:

```shell
python -m build
python -m pip install --no-deps dist/arcpy_parquet-1.0.2-py3-none-any.whl
python -m pip check
python -m pytest testing/unit -v
```

To validate installation from GitHub, replace the placeholder with a full,
immutable commit SHA:

```shell
python -m pip install "git+https://github.com/knu2xs/arcpy-parquet.git@<full-commit-sha>"
python -m pip check
```

The GitHub workflow builds the sdist and wheel, installs the wheel in a clean
environment, checks dependencies, and runs the offline tests. A release
candidate must additionally pass the full licensed integration command above.
