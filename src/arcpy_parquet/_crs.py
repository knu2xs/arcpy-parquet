"""CRS resolution, transformation planning, and visible WGS 84 assumptions."""

from __future__ import annotations

import json
import logging
import re
import warnings
from dataclasses import dataclass
from importlib import import_module
from typing import Any, Callable, Mapping

from ._errors import ArcPyUnavailableError, CrsAssumptionWarning

_LOGGER: logging.Logger | None = None
_EPSG_PATTERN = re.compile(r"^(?:EPSG:)?(\d+)$", re.IGNORECASE)


@dataclass(frozen=True)
class CrsResolution:
    """Resolved source CRS and whether WGS 84 was assumed.

    Attributes:
        spatial_reference: Spatial reference represented by an EPSG identifier,
            WKT string, or ArcPy SpatialReference object.
        assumed: Whether the value is the package's WGS 84 fallback.
        reason: Why WGS 84 was assumed, or ``None`` for an explicit CRS.
    """

    spatial_reference: Any
    assumed: bool = False
    reason: str | None = None


@dataclass(frozen=True)
class CrsPlan:
    """Source/output CRS pair and whether coordinates require projection.

    Attributes:
        source_spatial_reference: CRS assigned to the source coordinates.
        output_spatial_reference: CRS assigned to the output coordinates.
        project_coordinates: Whether source and output CRS differ.
        transformation: Optional named ArcGIS geographic transformation.
    """

    source_spatial_reference: Any
    output_spatial_reference: Any
    project_coordinates: bool
    transformation: str | None


def _fallback_wgs84(reason: str) -> CrsResolution:
    """Return the common CRS84 fallback with its assumption reason.

    Args:
        reason: Explanation suitable for warning and log messages.

    Returns:
        A CRS resolution representing OGC:CRS84 / EPSG:4326.
    """
    return CrsResolution(spatial_reference=4326, assumed=True, reason=reason)


def _crs_from_identifier(identifier: Any) -> int | None:
    """Resolve common EPSG and OGC CRS identifiers without GIS imports.

    Args:
        identifier: PROJJSON ``id`` object.

    Returns:
        EPSG factory code when the identifier is supported, otherwise ``None``.
    """
    if not isinstance(identifier, Mapping):
        return None

    authority = identifier.get("authority")
    code = identifier.get("code")
    if not isinstance(authority, str) or code is None:
        return None
    if authority.upper() == "OGC" and str(code).upper() == "CRS84":
        return 4326
    if authority.upper() == "EPSG":
        try:
            epsg_code = int(code)
        except (TypeError, ValueError):
            return None
        return epsg_code if epsg_code > 0 else None
    return None


def _resolve_projjson(
    crs_definition: Mapping[str, Any],
    resolver: Callable[[Mapping[str, Any]], Any] | None = None,
) -> Any | None:
    """Resolve an id-less CRS definition to WKT through GDAL/OSR.

    Args:
        crs_definition: PROJJSON CRS definition.
        resolver: Optional resolver used by offline tests and embedding code.

    Returns:
        WKT definition usable by ArcPy, or ``None`` when it cannot be resolved.
    """
    if resolver is not None:
        try:
            return resolver(crs_definition)
        except (ValueError, RuntimeError, TypeError):
            return None

    try:
        osr = import_module("osgeo.osr")
    except ModuleNotFoundError:
        return None

    try:
        osr.UseExceptions()
        spatial_reference = osr.SpatialReference()
        if spatial_reference.SetFromUserInput(json.dumps(crs_definition)) != 0:
            return None
        return spatial_reference.ExportToWkt()
    except (RuntimeError, TypeError, ValueError):
        return None


def _validate_spatial_reference(value: Any, argument_name: str) -> None:
    """Check that an explicit CRS argument has a supported representation.

    Args:
        value: CRS argument supplied by a caller.
        argument_name: Parameter name used in validation errors.

    Raises:
        ValueError: If the value is empty or cannot represent a CRS.
    """
    if isinstance(value, bool) or value is None:
        raise ValueError(f"{argument_name} must be a valid spatial reference.")
    if isinstance(value, int):
        if value <= 0:
            raise ValueError(f"{argument_name} must use a positive WKID.")
        return
    if isinstance(value, str):
        if not value.strip():
            raise ValueError(f"{argument_name} cannot be an empty string.")
        if (
            _EPSG_PATTERN.fullmatch(value.strip())
            or value.strip().upper() == "OGC:CRS84"
        ):
            return
        if any(
            token in value.upper()
            for token in ("GEOGCS[", "PROJCS[", "GEODCRS[", "PROJCRS[")
        ):
            return
        raise ValueError(
            f"{argument_name} must be a WKID, EPSG identifier, OGC:CRS84, "
            "WKT string, or ArcPy SpatialReference."
        )
    if isinstance(value, Mapping) and (
        isinstance(value.get("wkid"), int)
        or isinstance(value.get("latestWkid"), int)
    ):
        return
    if hasattr(value, "exportToString"):
        return
    raise ValueError(f"{argument_name} must be a valid spatial reference.")


def resolve_source_crs(
    column_metadata: Mapping[str, Any],
    source_override: Any = None,
    *,
    column_name: str = "geometry",
    projjson_resolver: Callable[[Mapping[str, Any]], Any] | None = None,
) -> CrsResolution:
    """Resolve source CRS, preserving the reason for any WGS 84 assumption.

    Args:
        column_metadata: Metadata object for the selected geometry column.
        source_override: Explicit source CRS. It assigns meaning to the stored
            coordinates and does not transform them.
        column_name: Column name used in assumption messages.
        projjson_resolver: Optional id-less PROJJSON resolver, primarily for
            deterministic offline tests.

    Returns:
        CRS value and assumption details.

    Raises:
        ValueError: If an explicit source override is invalid.
    """
    if source_override is not None:
        _validate_spatial_reference(
            source_override, "source_spatial_reference"
        )
        return CrsResolution(spatial_reference=source_override)

    if "crs" not in column_metadata:
        return _fallback_wgs84(
            f"the GeoParquet CRS metadata for column {column_name!r} is absent"
        )

    crs_definition = column_metadata["crs"]
    if crs_definition is None:
        return _fallback_wgs84(
            f"the GeoParquet CRS for column {column_name!r} is null"
        )

    if isinstance(crs_definition, Mapping):
        identifier = _crs_from_identifier(crs_definition.get("id"))
        if identifier is not None:
            return CrsResolution(spatial_reference=identifier)

        resolved = _resolve_projjson(crs_definition, projjson_resolver)
        if resolved is not None:
            return CrsResolution(spatial_reference=resolved)

    return _fallback_wgs84(
        f"the GeoParquet CRS definition for column {column_name!r} could not "
        "be resolved"
    )


def _spatial_reference_key(value: Any) -> tuple[str, Any]:
    """Return a comparable key for CRS representations.

    Args:
        value: Integer WKID, CRS name/WKT, spatial-reference mapping, or
            ArcPy spatial-reference object.

    Returns:
        A type tag and normalized CRS value for equality comparisons.
    """
    if isinstance(value, int):
        return "wkid", value
    if isinstance(value, str):
        stripped = value.strip()
        match = _EPSG_PATTERN.fullmatch(stripped)
        if match:
            return "wkid", int(match.group(1))
        if stripped.upper() == "OGC:CRS84":
            return "wkid", 4326
        return "wkt", stripped
    if isinstance(value, Mapping):
        wkid = value.get("wkid", value.get("latestWkid"))
        if isinstance(wkid, int):
            return "wkid", wkid
    factory_code = getattr(value, "factoryCode", None)
    if isinstance(factory_code, int) and factory_code > 0:
        return "wkid", factory_code
    if hasattr(value, "exportToString"):
        return "wkt", value.exportToString()
    return "object", value


def plan_crs(
    resolution: CrsResolution,
    output_override: Any = None,
    transformation: str | None = None,
) -> CrsPlan:
    """Plan CRS assignment and coordinate projection for a conversion.

    Args:
        resolution: Resolved input CRS and assumption state.
        output_override: Optional destination CRS; when supplied, coordinates
            are projected if it differs from the source.
        transformation: Optional named ArcGIS datum transformation.

    Returns:
        Source/output CRS values and whether coordinates should be projected.

    Raises:
        ValueError: If an explicit output CRS or transformation is invalid.
    """
    source = resolution.spatial_reference
    if output_override is None:
        if transformation is not None:
            raise ValueError(
                "transformation requires output_spatial_reference to be "
                "supplied."
            )
        return CrsPlan(source, source, False, None)

    _validate_spatial_reference(output_override, "output_spatial_reference")
    if transformation is not None and (
        not isinstance(transformation, str) or not transformation.strip()
    ):
        raise ValueError(
            "transformation must be a non-empty string when supplied."
        )

    project_coordinates = _spatial_reference_key(
        source
    ) != _spatial_reference_key(output_override)
    return CrsPlan(
        source,
        output_override,
        project_coordinates,
        transformation if project_coordinates else None,
    )


def warn_assumed_wgs84(
    column_name: str, reason: str, *, stacklevel: int = 2
) -> None:
    """Emit and log one warning for an assumed WGS 84 CRS.

    Args:
        column_name: Geometry column or coordinate source associated with the
            assumption.
        reason: Explanation of why WGS 84 was selected.
        stacklevel: Python warning stack level for the user-facing call site.
    """
    global _LOGGER
    message = (
        f"Assuming WGS 84 (OGC:CRS84) for geometry column {column_name!r}: "
        f"{reason}."
    )

    if _LOGGER is None:
        from .utils._logging import get_logger

        _LOGGER = get_logger(level="WARNING", logger_name="arcpy_parquet")
    _LOGGER.warning(message)
    warnings.warn(message, CrsAssumptionWarning, stacklevel=stacklevel)


def to_arcpy_spatial_reference(value: Any) -> Any:
    """Convert a supported CRS representation to an ArcPy SpatialReference.

    Args:
        value: EPSG/WKID, WKT, PROJJSON mapping, or ArcPy spatial reference.

    Returns:
        An ArcPy ``SpatialReference`` object.

    Raises:
        ArcPyUnavailableError: If ArcPy is not importable.
        ValueError: If the CRS cannot be loaded by ArcPy.
    """
    try:
        arcpy = import_module("arcpy")
    except ModuleNotFoundError as error:
        raise ArcPyUnavailableError(
            "CRS conversion requires ArcPy from a supported, licensed ArcGIS "
            "environment."
        ) from error

    if isinstance(value, arcpy.SpatialReference):
        return value

    if isinstance(value, Mapping):
        wkid = value.get("wkid", value.get("latestWkid"))
        if isinstance(wkid, int) and wkid > 0:
            return arcpy.SpatialReference(wkid)
        try:
            osr = import_module("osgeo.osr")
            osr.UseExceptions()
            osr_reference = osr.SpatialReference()
            status = osr_reference.SetFromUserInput(json.dumps(value))
            if status != 0:
                raise ValueError(
                    "GDAL could not parse the supplied PROJJSON CRS."
                )
            value = osr_reference.ExportToWkt()
        except ModuleNotFoundError as error:
            raise ValueError(
                "Resolving a PROJJSON CRS without a WKID requires "
                "GDAL's osgeo "
                "package in the ArcGIS environment."
            ) from error

    if isinstance(value, str):
        stripped = value.strip()
        if stripped.upper() == "OGC:CRS84":
            return arcpy.SpatialReference(4326)
        match = _EPSG_PATTERN.fullmatch(stripped)
        if match:
            return arcpy.SpatialReference(int(match.group(1)))
        spatial_reference = arcpy.SpatialReference()
        try:
            spatial_reference.loadFromString(stripped)
        except (RuntimeError, ValueError) as error:
            raise ValueError(
                f"ArcPy could not load the CRS: {error}"
            ) from error
        if (
            getattr(spatial_reference, "factoryCode", 0) == 0
            and not spatial_reference.name
        ):
            raise ValueError(
                "ArcPy could not load a valid spatial reference from WKT."
            )
        return spatial_reference

    if isinstance(value, Mapping):
        raise ValueError("The supplied PROJJSON CRS could not be resolved.")
    if isinstance(value, int) and value > 0:
        return arcpy.SpatialReference(value)
    raise ValueError(
        "The supplied spatial reference cannot be loaded by ArcPy."
    )


def spatial_reference_to_projjson(value: Any) -> dict[str, Any] | None:
    """Export an ArcPy spatial reference as GeoParquet-compatible PROJJSON.

    Args:
        value: ArcPy spatial reference, WKID, WKT, or ``None`` for unknown CRS.

    Returns:
        PROJJSON mapping, or ``None`` when the spatial reference is unknown.

    Raises:
        ArcPyUnavailableError: If ArcPy is unavailable.
        ImportError: If GDAL's OSR module is unavailable.
        ValueError: If the spatial reference cannot be converted.
    """
    if value is None or value == 0:
        return None
    spatial_reference = to_arcpy_spatial_reference(value)
    try:
        osr = import_module("osgeo.osr")
    except ModuleNotFoundError as error:
        raise ImportError(
            "Writing GeoParquet CRS metadata requires GDAL's osgeo package in "
            "the supported ArcGIS environment."
        ) from error

    try:
        osr.UseExceptions()
        gdal_reference = osr.SpatialReference()
        gdal_reference.ImportFromWkt(spatial_reference.exportToString("WKT2"))
        return json.loads(gdal_reference.ExportToPROJJSON())
    except (
        RuntimeError,
        TypeError,
        ValueError,
        json.JSONDecodeError,
    ) as error:
        raise ValueError(
            f"Could not export spatial reference as PROJJSON: {error}"
        ) from error
