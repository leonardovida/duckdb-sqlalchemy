import duckdb

from .capabilities import get_capabilities

_capabilities = get_capabilities(duckdb.__version__)
duckdb_version = _capabilities.version
has_uhugeint_support = _capabilities.supports_uhugeint


def has_comment_support() -> bool:
    """All supported DuckDB versions implement COMMENT ON."""
    return True
