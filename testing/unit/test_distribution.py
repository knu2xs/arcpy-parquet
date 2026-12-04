"""Offline tests for package distribution contents."""

import json
from pathlib import Path
import zipfile

import pytest

from scripts.verify_distribution import (
    parse_tool_names,
    validate_toolbox_files,
    verify_artifact,
)

TOOLBOX_PATH = (
    Path(__file__).parents[2] / "arcgis" / "ArcPy-Parquet-Tools.pyt"
)


def _toolbox_source() -> str:
    """Read the canonical toolbox source without importing ArcPy.

    Returns:
        The Python toolbox source text.
    """
    return TOOLBOX_PATH.read_text(encoding="utf-8")


def _matching_xml_names(source: str) -> set[str]:
    """Build the expected XML basenames for the registered toolbox tools.

    Args:
        source: Source text for the ArcPy Python toolbox.

    Returns:
        The toolbox XML basename and one basename per registered tool.
    """
    return {
        "ArcPy-Parquet-Tools.pyt.xml",
        *(
            f"ArcPy-Parquet-Tools.{name}.pyt.xml"
            for name in parse_tool_names(source)
        ),
    }


def test_tool_list_matches_toolbox_and_registered_xml() -> None:
    """Match registered tool names to their toolbox and tool documentation."""
    source = _toolbox_source()

    assert parse_tool_names(source) == (
        "GeoparquetToFeatureClass",
        "FeatureClassToParquet",
        "CreateSchemaFile",
    )
    validate_toolbox_files(source, _matching_xml_names(source))


@pytest.mark.parametrize(
    ("xml_change", "message"),
    [
        ("missing", "missing XML"),
        ("orphan", "unexpected XML"),
    ],
)
def test_tool_documentation_must_match_registered_tools(
    xml_change: str, message: str
) -> None:
    """Reject missing tool XML and XML for unregistered tools."""
    source = _toolbox_source()
    xml_names = _matching_xml_names(source)

    if xml_change == "missing":
        xml_names.remove("ArcPy-Parquet-Tools.CreateSchemaFile.pyt.xml")
    else:
        xml_names.add("ArcPy-Parquet-Tools.ParquetToFeatureClass.pyt.xml")

    with pytest.raises(ValueError, match=message):
        validate_toolbox_files(source, xml_names)


@pytest.mark.parametrize(
    "dependency",
    ["arcpy >=3", "arcgispro >=3", "gdal >=3", "libgdal >=3"],
)
def test_wheel_rejects_forbidden_dependencies(
    tmp_path: Path, dependency: str
) -> None:
    """Reject ArcPy and GDAL dependencies declared in wheel metadata."""
    wheel_path = tmp_path / "arcpy_parquet-1.0.0-py3-none-any.whl"
    toolbox_dir = "/".join(("arcpy_parquet", "esri", "toolboxes"))

    with zipfile.ZipFile(wheel_path, "w") as archive:
        source = _toolbox_source()
        archive.writestr(f"{toolbox_dir}/ArcPy-Parquet-Tools.pyt", source)
        for filename in _matching_xml_names(source):
            archive.writestr(f"{toolbox_dir}/{filename}", "<metadata />")
        archive.writestr(
            "arcpy_parquet-1.0.0.dist-info/METADATA",
            "Metadata-Version: 2.1\n"
            "Name: arcpy-parquet\n"
            "Version: 1.0.0\n"
            f"Requires-Dist: {dependency}\n\n",
        )

    with pytest.raises(ValueError, match="Forbidden dependencies"):
        verify_artifact(wheel_path)


def test_extracted_conda_package_rejects_forbidden_dependencies(
    tmp_path: Path,
) -> None:
    """Reject GDAL dependencies in extracted conda package metadata."""
    package_dir = tmp_path / "package"
    toolbox_dir = (
        package_dir
        / "site-packages"
        / "arcpy_parquet"
        / "esri"
        / "toolboxes"
    )
    toolbox_dir.mkdir(parents=True)
    source = _toolbox_source()
    (toolbox_dir / "ArcPy-Parquet-Tools.pyt").write_text(source, encoding="utf-8")
    for filename in _matching_xml_names(source):
        (toolbox_dir / filename).write_text("<metadata />", encoding="utf-8")

    conda_info = package_dir / "info"
    conda_info.mkdir()
    (conda_info / "index.json").write_text(
        json.dumps({"depends": ["python >=3.11", "libgdal >=3"]}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Forbidden dependencies"):
        verify_artifact(package_dir)
