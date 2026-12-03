"""Offline tests for safe Parquet output inspection and append checks."""

from pathlib import Path

import pyarrow as pa
import pytest

from arcpy_parquet._errors import IncompatibleDatasetError
from arcpy_parquet._output import (
    DatasetContract,
    check_append_compatibility,
    inspect_existing_dataset,
)
from arcpy_parquet._export import write_part
from arcpy_parquet._naming import new_run_token


def _write_partitioned_dataset(path: Path) -> None:
    """Create one package-written Hive part with a full schema manifest."""
    write_part(
        pa.table({"region": ["west"], "count": pa.array([4], type=pa.int64())}),
        path,
        partition_columns=["region"],
        part_name="test",
        run_token=new_run_token(),
        sequence=0,
        geometry_format="NONE",
    )


def _contract(
    *,
    schema: tuple[tuple[str, str], ...] = (("region", "string"), ("count", "int64")),
    partition_columns: tuple[str, ...] = ("region",),
    geometry_format: str = "NONE",
    geo_columns: dict[str, object] | None = None,
) -> DatasetContract:
    """Create a small dataset contract for compatibility checks."""
    return DatasetContract(
        schema=schema,
        partition_columns=partition_columns,
        geometry_format=geometry_format,
        geo_columns=geo_columns,
        allowed_geometry_types={},
    )


def test_inspect_dataset_uses_footers_and_checks_compatible_contract(
    tmp_path: Path,
) -> None:
    """Recover full schema and Hive layout without reading data rows."""
    dataset_path = tmp_path / "dataset"
    _write_partitioned_dataset(dataset_path)

    existing = inspect_existing_dataset(dataset_path)

    assert existing is not None
    assert existing.schema == (("region", "string"), ("count", "int64"))
    assert existing.partition_columns == ("region",)
    assert existing.geometry_format == "NONE"
    check_append_compatibility(existing, _contract())


@pytest.mark.parametrize(
    ("contract", "message"),
    [
        (
            _contract(schema=(("region", "string"), ("count", "int32"))),
            "field names or types",
        ),
        (_contract(partition_columns=()), "partition fields"),
        (_contract(geometry_format="XY"), "geometry format"),
    ],
)
def test_incompatible_contract_is_rejected(
    tmp_path: Path, contract: DatasetContract, message: str
) -> None:
    """Reject field, partition, and format mismatches before an append."""
    dataset_path = tmp_path / "dataset"
    _write_partitioned_dataset(dataset_path)
    existing = inspect_existing_dataset(dataset_path)
    assert existing is not None

    with pytest.raises(IncompatibleDatasetError, match=message):
        check_append_compatibility(existing, contract)


def test_unrecognized_dataset_content_is_rejected(tmp_path: Path) -> None:
    """Do not treat arbitrary files as safe appendable Parquet data."""
    dataset_path = tmp_path / "dataset"
    dataset_path.mkdir()
    extra_file = dataset_path / "notes.txt"
    extra_file.write_text("external content", encoding="utf-8")

    with pytest.raises(IncompatibleDatasetError, match="Unrecognized file"):
        inspect_existing_dataset(dataset_path)

    assert extra_file.read_text(encoding="utf-8") == "external content"
