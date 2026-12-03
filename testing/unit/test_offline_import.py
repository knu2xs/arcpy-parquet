"""Verify that public package imports work without ArcPy or GDAL."""

import os
from pathlib import Path
import subprocess
import sys


def test_package_import_and_errors_without_gis_dependencies() -> None:
    """Import the lightweight API and raise a typed error for conversion use.

    The child process blocks GIS imports to verify that package initialization
    and its exception exports do not accidentally load ArcPy or GDAL.
    """
    source_root = Path(__file__).parents[1] / "src"
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(source_root)
    script = """
import importlib.abc
import sys

class BlockGisImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "arcpy" or fullname.startswith("arcpy.") or fullname == "osgeo" or fullname.startswith("osgeo."):
            raise ModuleNotFoundError(fullname)
        return None

sys.meta_path.insert(0, BlockGisImports())
import arcpy_parquet
from arcpy_parquet import ArcPyUnavailableError, CrsAssumptionWarning
import arcpy_parquet.utils
from arcpy_parquet.__main__ import h3_index_to_geometry
assert issubclass(CrsAssumptionWarning, UserWarning)
for operation in (
    lambda: arcpy_parquet.features_to_parquet("input", "output"),
    lambda: h3_index_to_geometry("invalid"),
):
    try:
        operation()
    except ArcPyUnavailableError:
        pass
    else:
        raise AssertionError("ArcPy-dependent API did not report unavailable ArcPy")
"""
    subprocess.run(
        [sys.executable, "-c", script],
        check=True,
        capture_output=True,
        env=environment,
        text=True,
    )
