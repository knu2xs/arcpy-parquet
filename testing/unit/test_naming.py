"""Offline tests for generated Parquet part names."""

from pathlib import Path

import pytest

from arcpy_parquet._naming import new_run_token, part_filename, sanitize_part_name


def test_part_name_is_safe_and_defaults_when_empty() -> None:
    """Remove path and punctuation characters from user-provided names."""
    assert sanitize_part_name("../../Fire & Water") == "fire-water"
    assert sanitize_part_name("") == "data"
    assert sanitize_part_name(None) == "data"

    filename = part_filename("../../Fire & Water", "a1b2", 0)
    assert Path(filename).name == filename
    assert "/" not in filename
    assert "\\" not in filename


def test_run_tokens_make_repeated_part_names_unique() -> None:
    """Keep the same human-readable name while separating different runs."""
    first_token = new_run_token()
    second_token = new_run_token()
    first = part_filename("roads", first_token, 0)
    second = part_filename("roads", second_token, 0)

    assert first_token != second_token
    assert first != second
    assert first.startswith("part-roads-")
    assert first.endswith("-00000.parquet")


@pytest.mark.parametrize(
    ("run_token", "sequence"),
    [
        ("bad/token", 0),
        ("token", -1),
        ("token", True),
    ],
)
def test_invalid_run_token_or_sequence_is_rejected(
    run_token: str, sequence: int
) -> None:
    """Reject filename components that could escape or corrupt the naming scheme."""
    with pytest.raises(ValueError):
        part_filename("data", run_token, sequence)
