"""SQLAlchemy dialect for DuckDB and MotherDuck.

Installing the package registers ``duckdb://`` with SQLAlchemy, so most code
needs no import from here::

    from sqlalchemy import create_engine, text

    engine = create_engine("duckdb:///:memory:")  # or duckdb:///shop.duckdb
    with engine.begin() as conn:  # commits on success, rolls back on error
        conn.execute(text("SELECT 42")).scalar_one()

This module exports what SQLAlchemy does not provide:

* URLs and engines: ``URL``, ``MotherDuckURL``, ``create_motherduck_engine``
  and ``create_engine_from_paths``
* files as tables: ``read_parquet``, ``read_csv`` and ``table_function``
* bulk loads and exports: ``copy_from_rows``, ``copy_from_csv``,
  ``copy_from_parquet``, ``insert_from_arrow`` and ``copy_to_parquet``
* maintenance: ``checkpoint``
* MotherDuck SQL functions: ``md_*`` and ``prompt_jev``

DuckDB column types (``Struct``, ``Map``, ``Union``, ``FixedArray``, ...) are in
``duckdb_sqlalchemy.datatypes``.

Guides: https://leonardovida.github.io/duckdb-sqlalchemy/
"""

# Names outside ``__all__`` stay importable for code written against releases
# that defined them in this module.
# ruff: noqa: F401

import duckdb
import sqlalchemy
from sqlalchemy.dialects.postgresql import insert

from ._arrow import DuckDBArrowResult
from ._checkpoint import checkpoint
from ._compiler import (
    DuckDBCompiler,
    DuckDBFloat,
    DuckDBJSONIndex,
    DuckDBJSONPath,
    DuckDBNullType,
    DuckDBNumeric,
)
from ._dbapi import DBAPI, ConnectionWrapper, CursorWrapper
from ._ddl import (
    DuckDBDDLCompiler,
    DuckDBENUM,
    DuckDBIdentifierPreparer,
    DuckDBTypeCompiler,
)
from ._dialect import Dialect, QuackDialect, _register_alembic_support
from ._execution import DuckDBExecutionContext
from ._reflection import DuckDBInspector
from ._supports import DuckDBEngineWarning, supports_attach, supports_user_agent
from ._version import __version__
from .bulk import (
    copy_from_csv,
    copy_from_parquet,
    copy_from_rows,
    copy_to_parquet,
    insert_from_arrow,
)
from .capabilities import get_capabilities
from .config import apply_config, get_core_config, get_native_config
from .datatypes import (
    ISCHEMA_NAMES,
    DuckDBArray,
    DuckDBInteger,
    FixedArray,
    Map,
    Struct,
    TimestampTzNs,
    register_extension_types,
)
from .datatypes import Union as UnionType
from .motherduck import (
    DIALECT_QUERY_KEYS,
    MotherDuckURL,
    append_query_to_database,
    create_engine_from_paths,
    create_motherduck_engine,
    has_explicit_motherduck_credential,
    move_path_query_to_database,
    split_database_and_url_config,
    stable_session_hint,
    stable_session_name,
    validate_motherduck_database_name,
)
from .olap import (
    md_access_tokens,
    md_cancel_flight_run,
    md_cancel_job_run,
    md_create_dive,
    md_create_flight,
    md_create_flight_from_github,
    md_create_guide,
    md_create_job,
    md_delete_dive,
    md_delete_flight,
    md_delete_guide,
    md_delete_job,
    md_flight_logs,
    md_flight_runs,
    md_flight_usage,
    md_flight_versions,
    md_flights,
    md_get_dive,
    md_get_dive_version,
    md_get_flight,
    md_get_flight_logs,
    md_get_flight_run,
    md_get_flight_version,
    md_get_guide,
    md_get_job,
    md_get_job_version,
    md_job_run_logs,
    md_job_runs,
    md_job_versions,
    md_jobs,
    md_link_flight_to_github,
    md_list_dive_grantees,
    md_list_dive_versions,
    md_list_dives,
    md_list_flight_grantees,
    md_list_flight_runs,
    md_list_flight_versions,
    md_list_flights,
    md_list_github_installations,
    md_list_guide_grantees,
    md_list_guide_versions,
    md_list_guides,
    md_pause_flight_github_link,
    md_resume_flight_github_link,
    md_run_flight,
    md_run_job,
    md_set_guide_access,
    md_unlink_flight_from_github,
    md_update_dive_content,
    md_update_dive_metadata,
    md_update_dive_status,
    md_update_flight,
    md_update_flight_from_github,
    md_update_guide,
    md_update_guide_metadata,
    md_update_job,
    md_user_info,
    pragma_storage_info,
    prompt_jev,
    quack_query,
    read_csv,
    read_csv_auto,
    read_parquet,
    table_function,
)
from .url import URL, make_url

duckdb_version: str = duckdb.__version__
sqlalchemy_version = sqlalchemy.__version__

register_extension_types()
_register_alembic_support()


__all__ = [
    "Dialect",
    "QuackDialect",
    "ConnectionWrapper",
    "CursorWrapper",
    "DBAPI",
    "DuckDBEngineWarning",
    "insert",  # reexport of sqlalchemy.dialects.postgresql.insert
    "MotherDuckURL",
    "URL",
    "append_query_to_database",
    "create_engine_from_paths",
    "create_motherduck_engine",
    "make_url",
    "stable_session_hint",
    "stable_session_name",
    "table_function",
    "validate_motherduck_database_name",
    "read_parquet",
    "read_csv",
    "read_csv_auto",
    "pragma_storage_info",
    "quack_query",
    "md_user_info",
    "md_list_dives",
    "md_access_tokens",
    "md_list_guides",
    "md_get_guide",
    "md_create_guide",
    "md_update_guide",
    "md_update_guide_metadata",
    "md_set_guide_access",
    "md_list_guide_versions",
    "md_delete_guide",
    "prompt_jev",
    "md_create_flight",
    "md_create_flight_from_github",
    "md_list_flights",
    "md_list_github_installations",
    "md_link_flight_to_github",
    "md_list_dive_grantees",
    "md_list_flight_grantees",
    "md_list_guide_grantees",
    "md_pause_flight_github_link",
    "md_resume_flight_github_link",
    "md_unlink_flight_from_github",
    "md_flights",
    "md_get_flight",
    "md_update_flight",
    "md_update_flight_from_github",
    "md_delete_flight",
    "md_run_flight",
    "md_cancel_flight_run",
    "md_get_flight_run",
    "md_list_flight_runs",
    "md_flight_runs",
    "md_flight_usage",
    "md_get_flight_logs",
    "md_flight_logs",
    "md_list_flight_versions",
    "md_flight_versions",
    "md_get_flight_version",
    "md_create_job",
    "md_jobs",
    "md_get_job",
    "md_update_job",
    "md_delete_job",
    "md_run_job",
    "md_cancel_job_run",
    "md_job_runs",
    "md_job_run_logs",
    "md_job_versions",
    "md_get_job_version",
    "md_create_dive",
    "md_update_dive_metadata",
    "md_update_dive_status",
    "md_update_dive_content",
    "md_get_dive",
    "md_list_dive_versions",
    "md_get_dive_version",
    "md_delete_dive",
    "copy_from_parquet",
    "copy_from_csv",
    "copy_from_rows",
    "insert_from_arrow",
    "copy_to_parquet",
    "checkpoint",
]
