"""Public exceptions and warnings raised by arcpy-parquet."""


class GeoParquetMetadataError(ValueError):
    """Raised for missing, malformed, or inconsistent GeoParquet metadata."""


class GeometryColumnError(ValueError):
    """Raised when a requested GeoParquet geometry column is invalid."""


class IncompatibleDatasetError(ValueError):
    """Raised when appending to an incompatible Parquet dataset."""


class OutputExistsError(FileExistsError):
    """Raised when an output exists and replacement was not enabled."""


class ArcPyUnavailableError(ImportError):
    """Raised when an ArcPy-dependent operation runs without ArcPy."""


class CrsAssumptionWarning(UserWarning):
    """Warns when an operation assumes WGS 84 instead of resolving a CRS."""
