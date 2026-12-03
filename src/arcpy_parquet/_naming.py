"""Safe and unique filenames for Parquet dataset parts."""

from __future__ import annotations

import re
import uuid

from .utils.__main__ import slugify

_TOKEN_PATTERN = re.compile(r"^[A-Za-z0-9-]+$")


def sanitize_part_name(part_name: str | None) -> str:
    """Convert a user-provided part name to a filesystem-safe slug.

    Args:
        part_name: Optional name to include in output part filenames.

    Returns:
        Lowercase ASCII slug, or ``"data"`` if no usable characters remain.

    Raises:
        TypeError: If a provided name is not a string.
    """
    if part_name is None:
        return "data"
    if not isinstance(part_name, str):
        raise TypeError("part_name must be a string or None.")
    return slugify(part_name, separator="-") or "data"


def new_run_token() -> str:
    """Create a compact token that distinguishes output parts across runs.

    Returns:
        A 32-character lowercase hexadecimal token.
    """
    return uuid.uuid4().hex


def part_filename(
    part_name: str | None,
    run_token: str,
    sequence: int,
) -> str:
    """Build a unique, filesystem-safe Parquet part filename.

    Args:
        part_name: Optional human-readable name to include in the filename.
        run_token: Unique token generated once for an export run.
        sequence: Zero-based sequence number within the run.

    Returns:
        A filename following ``part-<name>-<run-token>-<sequence>.parquet``.

    Raises:
        ValueError: If the run token is unsafe or the sequence is invalid.
    """
    if not isinstance(run_token, str) or not _TOKEN_PATTERN.fullmatch(
        run_token
    ):
        raise ValueError(
            "run_token must contain only ASCII letters, digits, or hyphens."
        )
    if (
        isinstance(sequence, bool)
        or not isinstance(sequence, int)
        or sequence < 0
    ):
        raise ValueError("sequence must be a non-negative integer.")

    return (
        f"part-{sanitize_part_name(part_name)}-{run_token}-"
        f"{sequence:05d}.parquet"
    )
