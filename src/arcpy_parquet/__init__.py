"""Public package interface for arcpy-parquet.

The package can be imported in environments without ArcPy or GDAL. Conversion
functions are loaded only when called, while metadata-only utilities remain
usable in ordinary Python environments.
"""

from __future__ import annotations

from importlib import import_module, util
from typing import Any

from ._errors import (
    ArcPyUnavailableError,
    CrsAssumptionWarning,
    GeoParquetMetadataError,
    GeometryColumnError,
    IncompatibleDatasetError,
    OutputExistsError,
)

__title__ = "arcpy-parquet"
__version__ = "1.0.1"
__author__ = "Joel McCune (https://github.com/knu2xs)"
__license__ = "Apache 2.0"
__copyright__ = "Copyright 2023 by Joel McCune (https://github.com/knu2xs)"

_CONVERSION_EXPORTS = {
    "create_schema_file",
    "features_to_parquet",
    "parquet_to_features",
}

__all__ = [
    "ArcPyUnavailableError",
    "CrsAssumptionWarning",
    "GeoParquetMetadataError",
    "GeometryColumnError",
    "IncompatibleDatasetError",
    "OutputExistsError",
    "create_schema_file",
    "features_to_parquet",
    "get_geometry_columns",
    "parquet_to_features",
    "utils",
]


def _require_arcpy() -> None:
    """Raise a clear error when an ArcPy-backed API is used without ArcPy.

    Raises:
        ArcPyUnavailableError: If ArcPy is not importable in this environment.
    """
    try:
        arcpy_available = util.find_spec("arcpy") is not None
    except ModuleNotFoundError:
        arcpy_available = False

    if not arcpy_available:
        raise ArcPyUnavailableError(
            "This operation requires ArcPy from a supported, licensed ArcGIS "
            "environment. ArcPy is not installable as a regular pip "
            "dependency."
        )


def __getattr__(name: str) -> Any:
    """Load public APIs on first access to avoid eager GIS dependencies.

    Args:
        name: Public attribute requested from the package.

    Returns:
        The requested public function or utility module.

    Raises:
        AttributeError: If the requested name is not part of the public API.
        ArcPyUnavailableError: If an ArcPy-backed API is requested without
            ArcPy.
    """
    if name in _CONVERSION_EXPORTS:
        _require_arcpy()
        return getattr(import_module(".__main__", __name__), name)

    if name == "get_geometry_columns":
        return getattr(import_module("._metadata", __name__), name)

    if name == "utils":
        return import_module(".utils", __name__)

    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
