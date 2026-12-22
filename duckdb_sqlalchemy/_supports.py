from typing import TYPE_CHECKING

import duckdb
import sqlalchemy
from packaging.version import Version

from .capabilities import get_capabilities

SQLALCHEMY_VERSION = Version(sqlalchemy.__version__)
SQLALCHEMY_2 = SQLALCHEMY_VERSION.major >= 2
if TYPE_CHECKING or SQLALCHEMY_2:
    from sqlalchemy.engine import processors as processors
else:
    from sqlalchemy import processors as processors

_capabilities = get_capabilities(duckdb.__version__)
duckdb_version = _capabilities.version
has_uhugeint_support = _capabilities.supports_uhugeint
supports_attach: bool = _capabilities.supports_attach
supports_user_agent: bool = _capabilities.supports_user_agent


class DuckDBEngineWarning(Warning):
    """Warning about a setting or integration the dialect could not apply."""


def has_comment_support() -> bool:
    """All supported DuckDB versions implement COMMENT ON."""
    return True
