from importlib.util import find_spec
import re
import unicodedata

__all__ = ["has_arcpy", "has_pandas", "has_pyspark", "slugify"]


# provide variable indicating if arcpy is available
def _has_module(module_name: str) -> bool:
    """Return whether a module can be discovered by the active import system.

    Args:
        module_name: Fully qualified import name to inspect.

    Returns:
        True when a module specification is available.
    """
    try:
        return find_spec(module_name) is not None
    except ModuleNotFoundError:
        return False


has_arcpy: bool = _has_module("arcpy")

# provide variable indicating if pandas is available
has_pandas: bool = _has_module("pandas")

# provide variable indicating if PySpark is available
has_pyspark: bool = _has_module("pyspark")


def slugify(value: str, separator: str = "_") -> str:
    """Convert input text to a filesystem-safe identifier.

    Args:
        value: Input text.
        separator: Separator for word boundaries.

    Returns:
        Normalized, lowercase slug using ASCII-safe characters.
    """
    normalized = unicodedata.normalize("NFKD", value)
    ascii_text = normalized.encode("ascii", "ignore").decode("ascii")
    cleaned = re.sub(r"[^A-Za-z0-9]+", separator, ascii_text.strip().lower())
    collapsed = re.sub(rf"{re.escape(separator)}+", separator, cleaned)
    return collapsed.strip(separator)
