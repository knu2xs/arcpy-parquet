"""Verify that distribution artifacts include the ArcPy toolbox and help XML."""

from __future__ import annotations

import argparse
import ast
import json
import re
import tarfile
import zipfile
from email.parser import BytesParser
from pathlib import Path, PurePosixPath
from typing import Iterable

TOOLBOX_FILENAME = "ArcPy-Parquet-Tools.pyt"
TOOLBOX_XML = "ArcPy-Parquet-Tools.pyt.xml"
TOOL_XML_PREFIX = "ArcPy-Parquet-Tools."
TOOL_XML_SUFFIX = ".pyt.xml"
PACKAGE_TOOLBOX_PARTS = ("arcpy_parquet", "esri", "toolboxes")
DEVELOPER_ONLY_ARCGIS_PATHS = {
    "GpMessages",
    "layer_files",
    "styles",
}
DEVELOPER_ONLY_ARCGIS_FILES = {
    "arcpy-parquet.aprx",
    "arcpy-parquet.tbx",
}
FORBIDDEN_DEPENDENCIES = {"arcpy", "arcgispro", "gdal", "libgdal"}
DEPENDENCY_NAME_PATTERN = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)")


def parse_tool_names(source: str) -> tuple[str, ...]:
    """Parse registered tool class names from a Python toolbox source.

    Args:
        source: Source text for the ArcPy Python toolbox.

    Returns:
        Tool class names in the order registered by ``Toolbox.tools``.

    Raises:
        ValueError: If the toolbox class or its literal tool list is missing
            or malformed.
    """
    module = ast.parse(source)
    toolbox_class = next(
        (
            node
            for node in module.body
            if isinstance(node, ast.ClassDef) and node.name == "Toolbox"
        ),
        None,
    )
    if toolbox_class is None:
        raise ValueError("Toolbox source does not define a Toolbox class")

    initializer = next(
        (
            node
            for node in toolbox_class.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == "__init__"
        ),
        None,
    )
    if initializer is None:
        raise ValueError("Toolbox class does not define __init__")

    assignments = [
        node
        for node in ast.walk(initializer)
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Attribute)
            and isinstance(target.value, ast.Name)
            and target.value.id == "self"
            and target.attr == "tools"
            for target in node.targets
        )
    ]
    if len(assignments) != 1 or not isinstance(assignments[0].value, ast.List):
        raise ValueError("Toolbox.__init__ must assign a literal list to self.tools")

    elements = assignments[0].value.elts
    if not all(isinstance(element, ast.Name) for element in elements):
        raise ValueError("Toolbox.tools must contain only tool class names")

    tool_names = tuple(element.id for element in elements if isinstance(element, ast.Name))
    if not tool_names or len(tool_names) != len(set(tool_names)):
        raise ValueError("Toolbox.tools must contain unique tool class names")
    return tool_names


def validate_toolbox_files(source: str, filenames: Iterable[str]) -> None:
    """Validate toolbox documentation filenames against registered tools.

    Args:
        source: Source text for the ArcPy Python toolbox.
        filenames: Basenames of documentation files adjacent to the toolbox.

    Raises:
        ValueError: If the toolbox XML or any matching tool XML is missing,
            or if an unregistered tool XML is present.
    """
    tool_names = parse_tool_names(source)
    expected = {
        TOOLBOX_XML,
        *(f"{TOOL_XML_PREFIX}{name}{TOOL_XML_SUFFIX}" for name in tool_names),
    }
    actual = {
        filename
        for filename in filenames
        if filename.startswith(TOOL_XML_PREFIX) and filename.endswith(TOOL_XML_SUFFIX)
    }
    if actual != expected:
        missing = sorted(expected - actual)
        unexpected = sorted(actual - expected)
        details = []
        if missing:
            details.append(f"missing XML: {', '.join(missing)}")
        if unexpected:
            details.append(f"unexpected XML: {', '.join(unexpected)}")
        raise ValueError("; ".join(details))


def _verify_dependency_names(dependencies: Iterable[str], source: str) -> None:
    """Reject ArcPy and GDAL packages from distribution dependencies.

    Args:
        dependencies: Dependency requirement strings from package metadata.
        source: Description of the metadata source for error reporting.

    Raises:
        ValueError: If a dependency is malformed or names a forbidden package.
    """
    dependency_names = set()
    for dependency in dependencies:
        match = DEPENDENCY_NAME_PATTERN.match(dependency)
        if match is None:
            raise ValueError(f"Invalid dependency in {source}: {dependency}")
        normalized_name = re.sub(r"[-_.]+", "-", match.group(1)).lower()
        dependency_names.add(normalized_name)

    forbidden = sorted(dependency_names & FORBIDDEN_DEPENDENCIES)
    if forbidden:
        raise ValueError(
            f"Forbidden dependencies in {source}: {', '.join(forbidden)}"
        )


def _find_member(
    members: Iterable[PurePosixPath],
    filename: str,
    parent_suffix: tuple[str, ...],
) -> PurePosixPath:
    """Find one archive member whose parent ends with a required path suffix.

    Args:
        members: Relative paths contained in an artifact.
        filename: Required filename.
        parent_suffix: Required trailing components of the member's parent.

    Returns:
        The unique matching archive path.

    Raises:
        ValueError: If the member is missing or ambiguous.
    """
    matches = [
        member
        for member in members
        if member.name == filename
        and member.parent.parts[-len(parent_suffix) :] == parent_suffix
    ]
    if len(matches) != 1:
        raise ValueError(
            f"Expected exactly one {filename} under {'/'.join(parent_suffix)}; "
            f"found {len(matches)}"
        )
    return matches[0]


def _verify_wheel(path: Path) -> None:
    """Verify the toolbox and XML files inside a wheel.

    Args:
        path: Path to a wheel archive.

    Raises:
        ValueError: If the package path or required XML files are invalid.
    """
    with zipfile.ZipFile(path) as archive:
        members = {PurePosixPath(name) for name in archive.namelist()}
        metadata_paths = [
            member
            for member in members
            if member.name == "METADATA"
            and len(member.parts) >= 2
            and member.parent.name.endswith(".dist-info")
        ]
        if len(metadata_paths) != 1:
            raise ValueError(
                f"Expected exactly one wheel METADATA file; found {len(metadata_paths)}"
            )
        metadata = BytesParser().parsebytes(archive.read(str(metadata_paths[0])))
        _verify_dependency_names(
            metadata.get_all("Requires-Dist", []),
            f"wheel metadata {metadata_paths[0]}",
        )

        toolbox_path = _find_member(
            members, TOOLBOX_FILENAME, PACKAGE_TOOLBOX_PARTS
        )
        xml_names = [
            member.name
            for member in members
            if member.parent == toolbox_path.parent
        ]
        source = archive.read(str(toolbox_path)).decode("utf-8")
        validate_toolbox_files(source, xml_names)


def _verify_sdist(path: Path) -> None:
    """Verify the canonical source toolbox and XML files inside an sdist.

    Args:
        path: Path to a gzipped source distribution.

    Raises:
        ValueError: If source files are invalid or developer-only ArcGIS files
            are included.
    """
    with tarfile.open(path, "r:gz") as archive:
        members = {
            PurePosixPath(member.name): member
            for member in archive.getmembers()
            if member.isfile()
        }
        toolbox_path = _find_member(
            members, TOOLBOX_FILENAME, ("arcgis",)
        )
        xml_names = [
            member.name
            for member in members
            if member.parent == toolbox_path.parent
        ]
        toolbox_file = archive.extractfile(str(toolbox_path))
        if toolbox_file is None:
            raise ValueError(f"Unable to read toolbox source: {toolbox_path}")
        source = toolbox_file.read().decode("utf-8")
        validate_toolbox_files(source, xml_names)
        _verify_no_developer_files(members)


def _verify_no_developer_files(members: Iterable[PurePosixPath]) -> None:
    """Reject developer-only ArcGIS project files in an sdist.

    Args:
        members: Relative paths contained in the source distribution.

    Raises:
        ValueError: If a developer-only ArcGIS project, style, or history file
            is present.
    """
    forbidden = [
        member
        for member in members
        if "arcgis" in member.parts
        and (
            any(part in DEVELOPER_ONLY_ARCGIS_PATHS for part in member.parts)
            or member.name in DEVELOPER_ONLY_ARCGIS_FILES
        )
    ]
    if forbidden:
        raise ValueError(
            "Source distribution includes developer-only ArcGIS files: "
            + ", ".join(sorted(str(path) for path in forbidden))
        )


def _verify_directory(path: Path) -> None:
    """Verify a wheel-like package tree or an extracted conda package.

    Args:
        path: Root directory of an extracted package.

    Raises:
        ValueError: If exactly one packaged toolbox cannot be found or its
            documentation files are invalid.
    """
    conda_index_path = path / "info" / "index.json"
    if conda_index_path.is_file():
        conda_index = json.loads(conda_index_path.read_text(encoding="utf-8"))
        dependencies = conda_index.get("depends")
        if not isinstance(dependencies, list) or not all(
            isinstance(dependency, str) for dependency in dependencies
        ):
            raise ValueError(
                f"Conda metadata must contain a string list at "
                f"{conda_index_path}: depends"
            )
        _verify_dependency_names(dependencies, f"conda metadata {conda_index_path}")

    toolbox_paths = list(path.rglob(TOOLBOX_FILENAME))
    matches = [
        toolbox_path
        for toolbox_path in toolbox_paths
        if toolbox_path.parent.parts[-len(PACKAGE_TOOLBOX_PARTS) :]
        == PACKAGE_TOOLBOX_PARTS
    ]
    if len(matches) != 1:
        raise ValueError(
            f"Expected exactly one packaged {TOOLBOX_FILENAME} under "
            f"{path}; found {len(matches)}"
        )

    toolbox_path = matches[0]
    xml_names = [
        member.name
        for member in toolbox_path.parent.iterdir()
        if member.is_file()
    ]
    validate_toolbox_files(
        toolbox_path.read_text(encoding="utf-8"),
        xml_names,
    )


def verify_artifact(path: Path) -> None:
    """Verify one wheel, sdist, or extracted conda package.

    Args:
        path: Artifact path supplied by the command-line caller.

    Raises:
        FileNotFoundError: If the artifact does not exist.
        ValueError: If its type is unsupported or required files are invalid.
    """
    if not path.exists():
        raise FileNotFoundError(f"Artifact does not exist: {path}")
    if path.is_dir():
        _verify_directory(path)
    elif path.suffix == ".whl":
        _verify_wheel(path)
    elif path.name.endswith(".tar.gz"):
        _verify_sdist(path)
    else:
        raise ValueError(
            f"Unsupported artifact {path}; expected a .whl, .tar.gz, "
            "or extracted package directory"
        )


def main() -> int:
    """Run artifact verification for the paths supplied on the command line.

    Returns:
        Zero when all supplied artifacts pass verification.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "artifacts",
        nargs="+",
        type=Path,
        help="wheel, sdist, or extracted conda package to verify",
    )
    args = parser.parse_args()

    for artifact in args.artifacts:
        verify_artifact(artifact)
        print(f"Verified distribution contents: {artifact}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
