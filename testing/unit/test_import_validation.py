"""Offline tests for import option validation."""

from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arcpy_parquet._import import (
    ImportValidation,
    open_parquet_dataset,
    open_scanner,
    validate_import_options,
)


def _validate(
    parquet_path: Path,
    output_path: Path,
    **overrides: Any,
) -> ImportValidation:
    """Run validation with valid default import options.

    Args:
        parquet_path: Existing Parquet test input.
        output_path: Destination path that must remain untouched.
        **overrides: Options that replace valid defaults.

    Returns:
        Normalized import options.
    """
    options: dict[str, Any] = {
        "parquet_partitions": None,
        "schema_file": None,
        "sample_count": None,
        "geometry_format": "GEOPARQUET",
        "geometry_column": None,
        "coordinate_columns": None,
        "h3_column": None,
        "source_spatial_reference": None,
        "output_spatial_reference": None,
        "transformation": None,
        "batch_size": 100,
        "overwrite": False,
        "build_spatial_index": True,
        "compact": True,
    }
    options.update(overrides)
    return validate_import_options(parquet_path, output_path, **options)


@pytest.fixture
def parquet_file(tmp_path: Path) -> Path:
    """Create one small non-GeoParquet file for option validation."""
    path = tmp_path / "input.parquet"
    pq.write_table(pa.table({"x": [1], "y": [2]}), path)
    return path


@pytest.mark.parametrize(
    ("overrides", "error", "message"),
    [
        (
            {"geometry_format": "GEOPARQUET", "coordinate_columns": ("x", "y")},
            ValueError,
            "coordinate_columns",
        ),
        (
            {"geometry_format": "COORDINATES", "geometry_column": "geometry"},
            ValueError,
            "geometry_column",
        ),
        (
            {"geometry_format": "COORDINATES", "coordinate_columns": ["x", "y"]},
            ValueError,
            "two-item",
        ),
        (
            {"geometry_format": "H3", "h3_column": "index", "source_spatial_reference": 4326},
            ValueError,
            "H3 mode",
        ),
        ({"batch_size": 0}, ValueError, "batch_size"),
        ({"batch_size": True}, ValueError, "batch_size"),
        ({"source_spatial_reference": "not a CRS"}, ValueError, "source_spatial_reference"),
        ({"output_spatial_reference": "not a CRS"}, ValueError, "output_spatial_reference"),
        ({"transformation": "datum"}, ValueError, "requires output_spatial_reference"),
    ],
)
def test_invalid_options_fail_before_creating_target(
    parquet_file: Path,
    tmp_path: Path,
    overrides: dict[str, object],
    error: type[Exception],
    message: str,
) -> None:
    """Reject invalid mode combinations, batch size, and CRS values."""
    target = tmp_path / "not-created.gdb" / "output"
    with pytest.raises(error, match=message):
        _validate(parquet_file, target, **overrides)
    assert not target.exists()


def test_coordinate_mode_accepts_explicit_source_and_output_crs(
    parquet_file: Path, tmp_path: Path
) -> None:
    """Accept separate source assignment and output projection options."""
    result = _validate(
        parquet_file,
        tmp_path / "output",
        geometry_format="COORDINATES",
        coordinate_columns=("x", "y"),
        source_spatial_reference=4326,
        output_spatial_reference=3857,
        transformation="WGS_1984_(ITRF00)_To_NAD_1983",
    )

    assert result.geometry_format == "COORDINATES"
    assert result.source_spatial_reference == 4326
    assert result.output_spatial_reference == 3857


def test_missing_input_is_rejected_before_target_creation(tmp_path: Path) -> None:
    """Report a missing Parquet input without creating the output path."""
    target = tmp_path / "not-created"
    with pytest.raises(FileNotFoundError, match="does not exist"):
        _validate(tmp_path / "missing.parquet", target)
    assert not target.exists()


def test_scanner_batches_do_not_exceed_requested_size(tmp_path: Path) -> None:
    """Yield the final partial scanner batch without reading the full dataset."""
    parquet_path = tmp_path / "batches.parquet"
    pq.write_table(pa.table({"id": list(range(7))}), parquet_path)
    dataset, partition_expression = open_parquet_dataset(parquet_path)
    scanner = open_scanner(
        dataset,
        ["id"],
        batch_size=3,
        partition_expression=partition_expression,
    )

    batches = list(scanner.to_batches())

    assert [batch.num_rows for batch in batches] == [3, 3, 1]
