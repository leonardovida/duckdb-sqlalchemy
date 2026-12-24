"""Table functions: DuckDB file readers, Quack queries and MotherDuck helpers.

Every helper returns a SQLAlchemy expression and runs nothing by itself. The
``md_*`` helpers take SQL parameters as keywords. ``columns=`` replaces the
default result columns, which follow the installed DuckDB version.
"""

import os
import warnings
from functools import lru_cache
from typing import Any, Dict, Iterable, Mapping, Optional, Tuple, Union
from uuid import UUID

from duckdb import __version__ as duckdb_version
from packaging.version import Version
from sqlalchemy import bindparam, cast, func, select, text
from sqlalchemy.dialects.postgresql import UUID as SQLUUID

from ._validation import validate_identifier

MOTHERDUCK_USER_INFO_COLUMNS = (
    "user_id",
    "username",
    "org_id",
    "org_name",
    "org_type",
)
MOTHERDUCK_USER_INFO_REGION_COLUMNS = (*MOTHERDUCK_USER_INFO_COLUMNS, "region")
_DIVE_SUMMARY_BASE_COLUMNS = (
    "id",
    "title",
    "description",
    "owner_id",
    "current_version",
    "created_at",
    "updated_at",
    "owner_name",
)
_DIVE_STATUS_COLUMNS = (  # DuckDB 1.5.4+
    "status",
    "status_changed_at",
    "status_set_by",
    "status_applies_to_version",
)
_DIVE_VERSION_DETAIL_COLUMNS = (
    "version_id",
    "version_storage_url",
    "version_description",
    "version_created_at",
    "version_api_version",
    "version_required_resources",
)
_FLIGHT_VERSION_BASE_COLUMNS = (
    "version_id",
    "flight_id",
    "flight_version",
    "created_at",
    "access_token_name",
    "flight_secret_names",
    "config",
)
_JOB_VERSION_BASE_COLUMNS = (
    "version_id",
    "job_id",
    "version",
    "created_at",
    "md_token_name",
    "md_secret_names",
    "config",
)
# md_list_flight_versions stops returning these in DuckDB 1.5.5;
# md_get_flight_version keeps them.
_FLIGHT_SOURCE_COLUMNS = ("source_code", "requirements_txt")
MOTHERDUCK_LIST_DIVES_COLUMNS = (
    *_DIVE_SUMMARY_BASE_COLUMNS,
    *_DIVE_STATUS_COLUMNS,
    "required_resources",
)
MOTHERDUCK_ACCESS_TOKENS_COLUMNS = (
    "token_name",
    "token_type",
    "created_ts",
    "expire_at",
)
MOTHERDUCK_GUIDE_COLUMNS = (
    "id",
    "topic",
    "title",
    "description",
    "owner_id",
    "owner_name",
    "access",
    "current_version",
    "created_at",
    "updated_at",
)
MOTHERDUCK_GUIDE_WRITE_COLUMNS = (
    *MOTHERDUCK_GUIDE_COLUMNS,
    "version_change_comment",
    "version_external_id",
    "version_created_at",
    "references",
)
MOTHERDUCK_GUIDE_DETAIL_COLUMNS = (
    *MOTHERDUCK_GUIDE_COLUMNS,
    "version",
    "version_change_comment",
    "version_external_id",
    "version_created_at",
    "references",
    "content",
)
MOTHERDUCK_GUIDE_VERSION_COLUMNS = (
    "version",
    "change_comment",
    "external_id",
    "created_at",
)
MOTHERDUCK_JOB_SUMMARY_COLUMNS = (
    "job_id",
    "job_name",
    "schedule_cron",
    "schedule_status",
    "status",
    "current_version",
    "created_at",
    "updated_at",
)
MOTHERDUCK_JOB_VERSION_COLUMNS = (*_JOB_VERSION_BASE_COLUMNS, *_FLIGHT_SOURCE_COLUMNS)
MOTHERDUCK_JOB_RUN_COLUMNS = (
    "run_id",
    "job_id",
    "job_name",
    "job_version",
    "config",
    "run_number",
    "is_scheduled",
    "status",
    "created_at",
    "started_at",
    "ended_at",
    "scheduled_at",
    "cancelled_at",
    "exit_code",
)
MOTHERDUCK_JOB_RUN_LOG_COLUMNS = ("logs",)
MOTHERDUCK_DELETE_JOB_COLUMNS = ("deleted_count",)
MOTHERDUCK_CANCEL_JOB_RUN_COLUMNS = ("canceled_count",)
MOTHERDUCK_FLIGHT_SUMMARY_COLUMNS = (
    "flight_id",
    "flight_name",
    "schedule_cron",
    "schedule_status",
    "status",
    "current_version",
    "created_at",
    "updated_at",
)
_FLIGHT_SUMMARY_WITH_OWNER = (*MOTHERDUCK_FLIGHT_SUMMARY_COLUMNS, "owner_name")
_FLIGHT_GITHUB_COLUMNS = (*_FLIGHT_SUMMARY_WITH_OWNER, "github", "check_run_url")
_FLIGHT_GITHUB_LINK_COLUMNS = (*_FLIGHT_SUMMARY_WITH_OWNER, "github_link")
_FLIGHT_GITHUB_LINK_SYNC_COLUMNS = (
    *_FLIGHT_GITHUB_LINK_COLUMNS,
    "github",
    "check_run_url",
)
_GRANTEE_COLUMNS = ("grantee_name", "grantee_type", "privilege")
_GITHUB_INSTALLATION_COLUMNS = (
    "installation_id",
    "account_login",
    "status",
    "repository_selection",
    "repositories",
)
_FLIGHT_USAGE_COLUMNS = (
    "run_id",
    "start_time",
    "end_time",
    "user_id",
    "user_name",
    "flight_id",
    "flight_name",
    "flight_size",
    "trigger_type",
    "flight_hours",
)
MOTHERDUCK_FLIGHT_VERSION_COLUMNS = (
    *_FLIGHT_VERSION_BASE_COLUMNS,
    *_FLIGHT_SOURCE_COLUMNS,
    "max_runtime_sec",
)
MOTHERDUCK_FLIGHT_RUN_COLUMNS = (
    "run_id",
    "flight_id",
    "flight_name",
    "flight_version",
    "config",
    "run_number",
    "is_scheduled",
    "status",
    "created_at",
    "started_at",
    "ended_at",
    "scheduled_at",
    "cancelled_at",
    "exit_code",
)
MOTHERDUCK_FLIGHT_LOG_COLUMNS = ("line_number", "reported_at", "line")
MOTHERDUCK_DELETE_FLIGHT_COLUMNS = ("deleted_count",)
MOTHERDUCK_CANCEL_FLIGHT_RUN_COLUMNS = ("canceled_count",)
MOTHERDUCK_DIVE_VERSION_COLUMNS = (
    "id",
    "version",
    "storage_url",
    "description",
    "created_at",
    "api_version",
    "required_resources",
)
MOTHERDUCK_CREATE_DIVE_COLUMNS = (
    *_DIVE_SUMMARY_BASE_COLUMNS,
    *_DIVE_STATUS_COLUMNS,
    *_DIVE_VERSION_DETAIL_COLUMNS,
)
MOTHERDUCK_GET_DIVE_COLUMNS = (*MOTHERDUCK_CREATE_DIVE_COLUMNS, "content")
MOTHERDUCK_GET_DIVE_VERSION_COLUMNS = (*MOTHERDUCK_DIVE_VERSION_COLUMNS, "content")
MOTHERDUCK_DELETE_DIVE_COLUMNS = ("success",)
PRAGMA_STORAGE_INFO_COLUMNS = (
    "row_group_id",
    "column_name",
    "column_id",
    "column_path",
    "segment_id",
    "segment_type",
    "start",
    "count",
    "compression",
    "stats",
    "has_updates",
    "persistent",
    "block_id",
    "block_offset",
    "segment_info",
    "additional_block_ids",
)


# The MotherDuck extension shipped with each DuckDB release returns a different
# set of columns from these table functions, and naming a column the installed
# extension does not return fails to bind. The default columns therefore follow
# the shape each DuckDB release binds to. Pass ``columns=`` to override them.
@lru_cache(maxsize=None)
def _release(version: str) -> Tuple[int, ...]:
    return Version(version).release


def _client_at_least(version: str) -> bool:
    # Compare release numbers only: a 1.5.5 prerelease or nightly ships the
    # 1.5.5 extension shape, but sorts before 1.5.5 as a PEP 440 version.
    return _release(duckdb_version) >= _release(version)


def _dive_summary_columns(*, include_required_resources: bool) -> Tuple[str, ...]:
    # Only md_list_dives returns required_resources (DuckDB 1.5.2+); the dive
    # update functions return the summary without it.
    columns = _DIVE_SUMMARY_BASE_COLUMNS
    if _client_at_least("1.5.4"):
        columns += _DIVE_STATUS_COLUMNS
    if include_required_resources and _client_at_least("1.5.2"):
        columns += ("required_resources",)
    return columns


def _dive_detail_columns() -> Tuple[str, ...]:
    return (
        _dive_summary_columns(include_required_resources=False)
        + _DIVE_VERSION_DETAIL_COLUMNS
    )


def _flight_summary_columns(*, include_github_link: bool = False) -> Tuple[str, ...]:
    columns = MOTHERDUCK_FLIGHT_SUMMARY_COLUMNS
    if _client_at_least("1.5.5"):
        columns = _FLIGHT_SUMMARY_WITH_OWNER
    # Older MotherDuck extensions for the same DuckDB 2.0.1 lack this column.
    if include_github_link:
        columns += ("github_link",)
    return columns


def _flight_version_columns(
    *, include_source: bool, include_origin: bool
) -> Tuple[str, ...]:
    columns = _FLIGHT_VERSION_BASE_COLUMNS
    if include_source or not _client_at_least("1.5.5"):
        columns += _FLIGHT_SOURCE_COLUMNS
    # Only md_get_flight_version returns the Flight's metadata map.
    if include_source and _client_at_least("2.0.1"):
        columns += ("metadata",)
    if _client_at_least("1.5.4"):
        columns += ("max_runtime_sec",)
    if _client_at_least("1.5.6"):
        columns += ("instance_type",)
    # Older MotherDuck extensions for the same DuckDB 2.0.1 lack this column.
    if include_origin:
        columns += ("origin",)
    return columns


def _flight_run_columns() -> Tuple[str, ...]:
    if _client_at_least("2.0.1"):
        return (*MOTHERDUCK_FLIGHT_RUN_COLUMNS, "started_by_id", "started_by_name")
    return MOTHERDUCK_FLIGHT_RUN_COLUMNS


def _job_version_columns(*, include_source: bool) -> Tuple[str, ...]:
    if include_source or not _client_at_least("1.5.5"):
        return _JOB_VERSION_BASE_COLUMNS + _FLIGHT_SOURCE_COLUMNS
    return _JOB_VERSION_BASE_COLUMNS


def _flight_log_columns() -> Tuple[str, ...]:
    # Before DuckDB 1.5.5 the logs are a single text column named ``logs``.
    if _client_at_least("1.5.5"):
        return MOTHERDUCK_FLIGHT_LOG_COLUMNS
    return MOTHERDUCK_JOB_RUN_LOG_COLUMNS


def _legacy_log_column_replacements() -> Mapping[str, str]:
    if _client_at_least("1.5.5"):
        return _LEGACY_LOG_COLUMN_REPLACEMENTS
    return _UNCHANGED_JOB_COLUMNS


__all__ = [
    "table_function",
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
    "md_pause_flight_github_link",
    "md_resume_flight_github_link",
    "md_unlink_flight_from_github",
    "md_list_flight_grantees",
    "md_list_dive_grantees",
    "md_list_guide_grantees",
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
]


def _quote_identifier(name: str) -> str:
    return f'"{name}"'


def _named_parameter(name: str, value: Any) -> Any:
    parameter_name = validate_identifier(name, kind="table function parameter")
    return text(f"{_quote_identifier(parameter_name)} := :{parameter_name}").bindparams(
        bindparam(parameter_name, value, unique=True)
    )


class _MissingFunctionName:
    """Distinguish a legacy keyword call from an invalid positional None."""


def table_function(
    function_name: Union[str, _MissingFunctionName] = _MissingFunctionName(),
    /,
    *args: Any,
    columns: Optional[Union[Iterable[str], Mapping[str, str]]] = None,
    **kwargs: Any,
) -> Any:
    """Call any DuckDB table function and name its result columns.

    Positional arguments and extra keywords become the function's arguments.
    ``columns`` names the result columns, so ``result.c.<name>`` works. Pass a
    ``{name: type}`` mapping to also send DuckDB's ``columns`` parameter::

        series = table_function("range", 3, columns=["range"])
        select(series.c.range)

    Without ``columns`` the result has no ``.c``. Use it as
    ``select(text("*")).select_from(...)``.
    """
    # Keep table_function(name="...") working. With a positional function
    # name, name= is a DuckDB argument (required by md_create_flight).
    if isinstance(function_name, _MissingFunctionName):
        function_name = kwargs.pop("name", None)
    if not isinstance(function_name, str):
        raise TypeError("table_function() requires a string function name")
    if isinstance(columns, str):
        raise TypeError(f"columns must be a list of names, for example [{columns!r}]")
    if isinstance(columns, Mapping):
        # A mapping is DuckDB's own ``columns`` name -> type parameter (read_csv,
        # read_json, ...); its keys also name the SQLAlchemy output columns.
        args = (*args, _named_parameter("columns", dict(columns)))
        columns = tuple(columns)
    named_args = tuple(
        _named_parameter(key, _path_to_str(value)) for key, value in kwargs.items()
    )
    function: Any = func
    for part in function_name.split("."):
        function = getattr(function, part)
    fn = function(*map(_path_to_str, args), *named_args)
    if columns:
        if hasattr(fn, "table_valued"):
            return fn.table_valued(*columns)
        raise NotImplementedError(
            "table_valued requires SQLAlchemy >= 1.4 to name columns"
        )
    return fn


_PathArg = Union[str, os.PathLike[str], Iterable[Union[str, os.PathLike[str]]]]


def _path_to_str(value: Any) -> Any:
    # DuckDB cannot bind os.PathLike values, so pass them as plain strings.
    return os.fspath(value) if isinstance(value, os.PathLike) else value


def _coerce_path(path: Any) -> Any:
    if isinstance(path, os.PathLike):
        return os.fspath(path)
    if isinstance(path, Iterable) and not isinstance(path, (str, bytes)):
        return [_coerce_path(item) for item in path]
    return path


def _read_csv_function(
    name: str,
    path: _PathArg,
    columns: Optional[Union[Iterable[str], Mapping[str, str]]],
    kwargs: Dict[str, Any],
) -> Any:
    return table_function(name, _coerce_path(path), columns=columns, **kwargs)


def read_parquet(
    path: _PathArg, *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Read Parquet files as a table inside a ``select()``.

    ``path`` is a path, a glob, a URL or a list of them. ``columns`` names the
    columns to use as ``result.c.<name>``. Other keywords are DuckDB
    ``read_parquet`` options such as ``hive_partitioning=True``::

        orders = read_parquet("orders/*.parquet", columns=["id", "amount"])
        select(func.sum(orders.c.amount))

    Without ``columns``, select everything with
    ``select(text("*")).select_from(read_parquet(path))``.
    """
    return table_function("read_parquet", _coerce_path(path), columns=columns, **kwargs)


def read_csv(
    path: _PathArg,
    *,
    columns: Optional[Union[Iterable[str], Mapping[str, str]]] = None,
    **kwargs: Any,
) -> Any:
    """Read CSV files as a table inside a ``select()``.

    ``columns`` names the columns to use as ``result.c.<name>``. Pass a mapping
    of names to DuckDB types to set the types instead of detecting them. Other
    keywords are DuckDB ``read_csv`` options such as ``delim`` or ``header``::

        events = read_csv("events.csv", columns={"id": "BIGINT", "ts": "TIMESTAMP"})
        select(events.c.id, events.c.ts)
    """
    return _read_csv_function("read_csv", path, columns, kwargs)


def read_csv_auto(
    path: _PathArg,
    *,
    columns: Optional[Union[Iterable[str], Mapping[str, str]]] = None,
    **kwargs: Any,
) -> Any:
    """Call DuckDB's ``read_csv_auto``, an alias of :func:`read_csv`."""
    return _read_csv_function("read_csv_auto", path, columns, kwargs)


def pragma_storage_info(
    table_name: str,
    *,
    include_segment_info: Optional[bool] = None,
    columns: Optional[Iterable[str]] = None,
    **kwargs: Any,
) -> Any:
    """Show how DuckDB stores a table: segments, compression and row groups.

    ``include_segment_info=True`` adds ``segment_info`` on DuckDB 2.0 and newer.
    """
    if include_segment_info is not None:
        kwargs["include_segment_info"] = include_segment_info
    return table_function(
        "pragma_storage_info",
        table_name,
        columns=_storage_info_columns(include_segment_info)
        if columns is None
        else columns,
        **kwargs,
    )


def _storage_info_columns(include_segment_info: Optional[bool]) -> Tuple[str, ...]:
    # DuckDB 2.0 returns segment_info only when include_segment_info is set.
    if include_segment_info or Version(duckdb_version) < Version("2.0.0.dev0"):
        return PRAGMA_STORAGE_INFO_COLUMNS
    return tuple(name for name in PRAGMA_STORAGE_INFO_COLUMNS if name != "segment_info")


def quack_query(
    uri: str,
    query: str,
    *,
    columns: Optional[Iterable[str]] = None,
    **kwargs: Any,
) -> Any:
    """Run one stateless query on a remote DuckDB server over Quack.

    ``columns`` names the result columns. For transactions or reflection on the
    server, connect with a ``duckdb+quack://`` URL instead.
    """
    return table_function("quack_query", uri, query, columns=columns, **kwargs)


def prompt_jev(value: Any, instructions: Optional[Any] = None, **kwargs: Any) -> Any:
    """Classify or score text and images with MotherDuck's ``prompt_jev``.

    Name one question type: ``noul`` (yes or no, the default), ``choice``,
    ``multiple_choice``, ``score`` or ``box``, or pass ``questions``::

        prompt_jev(
            tickets.c.body, "Which team?", choice=["billing", "technical"]
        )

    Calls consume MotherDuck AI Units.
    """
    args = (value,) if instructions is None else (value, instructions)
    return table_function("prompt_jev", *args, **kwargs)


def _motherduck_metadata_function(
    name: str,
    default_columns: Iterable[str],
    /,
    *,
    columns: Optional[Iterable[str]] = None,
    **kwargs: Any,
) -> Any:
    return table_function(
        name,
        columns=default_columns if columns is None else columns,
        **kwargs,
    )


def _validate_flight_config(kwargs: Mapping[str, Any]) -> None:
    _validate_flight_string_map(kwargs.get("config"), "config")


def _validate_flight_metadata(kwargs: Mapping[str, Any]) -> None:
    _validate_flight_string_map(kwargs.get("metadata"), "metadata")


def _validate_flight_string_map(value_map: Any, label: str) -> None:
    if not isinstance(value_map, Mapping):
        return
    for key, value in value_map.items():
        if not isinstance(key, str):
            raise ValueError(f"MotherDuck Flight {label} keys must be strings")
        if key == "":
            raise ValueError(f"MotherDuck Flight {label} keys must not be empty")
        if "=" in key:
            raise ValueError(f'MotherDuck Flight {label} keys must not contain "="')
        if "\0" in key:
            raise ValueError(
                f"MotherDuck Flight {label} keys must not contain NUL bytes"
            )
        if value is not None and not isinstance(value, str):
            raise ValueError(
                f"MotherDuck Flight {label} values must be strings or None"
            )
        if isinstance(value, str) and "\0" in value:
            raise ValueError(
                f"MotherDuck Flight {label} values must not contain NUL bytes"
            )


_JOB_HELPER_REPLACEMENTS = {
    "md_create_job": "md_create_flight",
    "md_jobs": "md_list_flights",
    "md_get_job": "md_get_flight",
    "md_update_job": "md_update_flight",
    "md_delete_job": "md_delete_flight",
    "md_run_job": "md_run_flight",
    "md_cancel_job_run": "md_cancel_flight_run",
    "md_job_runs": "md_list_flight_runs",
    "md_job_run_logs": "md_get_flight_logs",
    "md_job_versions": "md_list_flight_versions",
    "md_get_job_version": "md_get_flight_version",
}
_JOB_PARAMETER_REPLACEMENTS = {
    "job_id": "flight_id",
    "job_name": "name",
    "job_version": "flight_version",
    "md_token_name": "access_token_name",
    "md_secret_names": "flight_secret_names",
    "version": "version_number",
}
_JOB_SUMMARY_COLUMN_REPLACEMENTS = {
    "job_id": "flight_id",
    "job_name": "flight_name",
}
_JOB_RUN_COLUMN_REPLACEMENTS = {
    **_JOB_SUMMARY_COLUMN_REPLACEMENTS,
    "job_version": "flight_version",
}
_JOB_VERSION_COLUMN_REPLACEMENTS = {
    "job_id": "flight_id",
    "version": "flight_version",
    "md_token_name": "access_token_name",
    "md_secret_names": "flight_secret_names",
}
_LEGACY_LOG_COLUMN_REPLACEMENTS = {"logs": "line"}
_UNCHANGED_JOB_COLUMNS: Mapping[str, str] = {}


def _warn_deprecated_job_helper(helper_name: str) -> None:
    flight_name = _JOB_HELPER_REPLACEMENTS[helper_name]
    warnings.warn(
        f"`{helper_name}` is deprecated; use `{flight_name}` instead.",
        DeprecationWarning,
        stacklevel=3,
    )


def _warn_deprecated_flight_helper(helper_name: str, replacement: str) -> None:
    warnings.warn(
        f"`{helper_name}` is deprecated; use `{replacement}` instead.",
        DeprecationWarning,
        stacklevel=3,
    )


def _translate_job_parameters(kwargs: Mapping[str, Any]) -> Dict[str, Any]:
    return {
        _JOB_PARAMETER_REPLACEMENTS.get(key, key): value
        for key, value in kwargs.items()
    }


def _legacy_job_columns(
    columns: Optional[Iterable[str]],
    legacy_to_flight: Mapping[str, str],
    default_columns: Iterable[str],
) -> Tuple[Tuple[str, ...], Tuple[str, ...]]:
    legacy_columns = tuple(default_columns if columns is None else columns)
    flight_columns = tuple(
        legacy_to_flight.get(column, column) for column in legacy_columns
    )
    return legacy_columns, flight_columns


def _legacy_job_subquery(
    helper_name: str,
    flight_helper: Any,
    *,
    columns: Optional[Iterable[str]],
    legacy_to_flight: Mapping[str, str],
    default_columns: Iterable[str],
    **kwargs: Any,
) -> Any:
    _warn_deprecated_job_helper(helper_name)
    return _compatibility_subquery(
        flight_helper,
        columns=columns,
        legacy_to_flight=legacy_to_flight,
        default_columns=default_columns,
        kwargs=_translate_job_parameters(kwargs),
    )


def _compatibility_subquery(
    flight_helper: Any,
    *,
    columns: Optional[Iterable[str]],
    legacy_to_flight: Mapping[str, str],
    default_columns: Iterable[str],
    kwargs: Mapping[str, Any],
) -> Any:
    legacy_columns, flight_columns = _legacy_job_columns(
        columns,
        legacy_to_flight,
        default_columns,
    )
    flight_table = flight_helper(
        columns=flight_columns,
        **kwargs,
    )
    projections = []
    for legacy_column, flight_column in zip(legacy_columns, flight_columns):
        column = getattr(flight_table.c, flight_column)
        projections.append(
            column.label(legacy_column) if legacy_column != flight_column else column
        )
    return select(*projections).select_from(flight_table).subquery()


def md_user_info(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Describe the signed-in MotherDuck user and organization."""
    default_columns = (
        MOTHERDUCK_USER_INFO_REGION_COLUMNS
        if _client_at_least("1.5.3")
        else MOTHERDUCK_USER_INFO_COLUMNS
    )
    return _motherduck_metadata_function(
        "md_user_info",
        default_columns,
        columns=columns,
        **kwargs,
    )


def md_list_dives(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """List Dives.

    SQL parameters: limit, offset, include_org_shares.
    """
    return _motherduck_metadata_function(
        "md_list_dives",
        _dive_summary_columns(include_required_resources=True),
        columns=columns,
        **kwargs,
    )


def md_access_tokens(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """List the signed-in user's access tokens, without their values."""
    return _motherduck_metadata_function(
        "md_access_tokens",
        MOTHERDUCK_ACCESS_TOKENS_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_list_guides(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """List Guides.

    SQL parameters: topic, reference, limit, offset.
    """
    return _motherduck_metadata_function(
        "md_list_guides", MOTHERDUCK_GUIDE_COLUMNS, columns=columns, **kwargs
    )


def md_get_guide(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Read one Guide with its content.

    SQL parameters: id (required), version.
    """
    return _motherduck_metadata_function(
        "md_get_guide", MOTHERDUCK_GUIDE_DETAIL_COLUMNS, columns=columns, **kwargs
    )


def md_create_guide(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Create a Guide. Runs when the statement executes.

    SQL parameters: title and content (required), topic, description, access,
    change_comment, external_id, references.
    """
    return _motherduck_metadata_function(
        "md_create_guide", MOTHERDUCK_GUIDE_WRITE_COLUMNS, columns=columns, **kwargs
    )


def md_update_guide(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Publish a new version of a Guide. Runs when the statement executes.

    SQL parameters: id and content (required), change_comment, external_id,
    references.
    """
    return _motherduck_metadata_function(
        "md_update_guide", MOTHERDUCK_GUIDE_WRITE_COLUMNS, columns=columns, **kwargs
    )


def md_update_guide_metadata(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Change the title, topic or description of a Guide. Runs when the statement executes.

    SQL parameters: id (required), title, topic, description.
    """
    return _motherduck_metadata_function(
        "md_update_guide_metadata",
        MOTHERDUCK_GUIDE_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_set_guide_access(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Change who can read a Guide. Runs when the statement executes.

    SQL parameters: id and access (required).
    """
    return _motherduck_metadata_function(
        "md_set_guide_access", MOTHERDUCK_GUIDE_COLUMNS, columns=columns, **kwargs
    )


def md_list_guide_versions(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """List the versions of a Guide.

    SQL parameters: id (required), limit, offset.
    """
    return _motherduck_metadata_function(
        "md_list_guide_versions",
        MOTHERDUCK_GUIDE_VERSION_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_delete_guide(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Delete a Guide. Runs when the statement executes.

    SQL parameters: id (required).
    """
    return _motherduck_metadata_function(
        "md_delete_guide", ("success",), columns=columns, **kwargs
    )


def md_create_flight(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Create a Flight, a Python program MotherDuck runs. Runs when the statement executes.

    SQL parameters: name and source_code (required), schedule_cron,
    requirements_txt, config, access_token_name, flight_secret_names,
    max_runtime_sec, instance_type, metadata.
    """
    _validate_flight_config(kwargs)
    _validate_flight_metadata(kwargs)
    return _motherduck_metadata_function(
        "md_create_flight",
        _flight_summary_columns(),
        columns=columns,
        **kwargs,
    )


def md_create_flight_from_github(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Create a Flight from github='owner/repo[@ref][:path]' on execution."""
    return _motherduck_metadata_function(
        "md_create_flight_from_github",
        _FLIGHT_GITHUB_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_link_flight_to_github(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Sync a Flight from a GitHub folder now and after every push.

    Runs when the statement executes.

    SQL parameters: flight_id and github='owner/repo[@ref][:path]' (required),
    include_config, include_schedule. The ref is a branch or a tag.
    """
    return _motherduck_metadata_function(
        "md_link_flight_to_github",
        _FLIGHT_GITHUB_LINK_SYNC_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_pause_flight_github_link(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Stop syncing a linked Flight. Runs when the statement executes.

    SQL parameters: flight_id (required).
    """
    return _motherduck_metadata_function(
        "md_pause_flight_github_link",
        _FLIGHT_GITHUB_LINK_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_resume_flight_github_link(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Resume a paused GitHub link. Runs when the statement executes.

    The next sync replaces edits made to synced fields during the pause.

    SQL parameters: flight_id (required).
    """
    return _motherduck_metadata_function(
        "md_resume_flight_github_link",
        _FLIGHT_GITHUB_LINK_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_unlink_flight_from_github(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Remove a Flight's GitHub link. Runs when the statement executes.

    The Flight keeps its current version.

    SQL parameters: flight_id (required).
    """
    return _motherduck_metadata_function(
        "md_unlink_flight_from_github",
        _FLIGHT_GITHUB_LINK_COLUMNS,
        columns=columns,
        **kwargs,
    )


def _grantees(
    name: str, object_id: Union[str, UUID], columns: Optional[Iterable[str]]
) -> Any:
    # These functions take one positional UUID and reject an untyped string.
    return table_function(
        name,
        cast(str(object_id), SQLUUID(as_uuid=False)),
        columns=_GRANTEE_COLUMNS if columns is None else columns,
    )


def md_list_flight_grantees(
    flight_id: Union[str, UUID], *, columns: Optional[Iterable[str]] = None
) -> Any:
    """List the users, roles and organization that can run a Flight."""
    return _grantees("md_list_flight_grantees", flight_id, columns)


def md_list_dive_grantees(
    dive_id: Union[str, UUID], *, columns: Optional[Iterable[str]] = None
) -> Any:
    """List the users, roles and organization that can open a Dive."""
    return _grantees("md_list_dive_grantees", dive_id, columns)


def md_list_guide_grantees(
    guide_id: Union[str, UUID], *, columns: Optional[Iterable[str]] = None
) -> Any:
    """List the users, roles and organization that can open a Guide."""
    return _grantees("md_list_guide_grantees", guide_id, columns)


def md_list_github_installations(*, columns: Optional[Iterable[str]] = None) -> Any:
    """List the organization's GitHub App installations and repositories."""
    return _motherduck_metadata_function(
        "md_list_github_installations", _GITHUB_INSTALLATION_COLUMNS, columns=columns
    )


def md_list_flights(
    *,
    columns: Optional[Iterable[str]] = None,
    include_github_link: bool = False,
    **kwargs: Any,
) -> Any:
    """List Flights.

    SQL parameters: owner_only, limit, offset.
    ``include_github_link=True`` adds the Flight's GitHub link on updated
    extensions.
    """
    return _motherduck_metadata_function(
        "md_list_flights",
        _flight_summary_columns(include_github_link=include_github_link),
        columns=columns,
        **kwargs,
    )


def md_flights(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    _warn_deprecated_flight_helper("md_flights", "md_list_flights")
    return md_list_flights(columns=columns, **kwargs)


def md_get_flight(
    *,
    columns: Optional[Iterable[str]] = None,
    include_github_link: bool = False,
    **kwargs: Any,
) -> Any:
    """Read one Flight.

    SQL parameters: flight_id (required).
    ``include_github_link=True`` adds the Flight's GitHub link on updated
    extensions.
    """
    return _motherduck_metadata_function(
        "md_get_flight",
        _flight_summary_columns(include_github_link=include_github_link),
        columns=columns,
        **kwargs,
    )


def md_update_flight(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Change a Flight. Runs when the statement executes.

    SQL parameters: flight_id (required), name, schedule_cron, source_code,
    requirements_txt, config, access_token_name, flight_secret_names,
    max_runtime_sec, instance_type, metadata.
    """
    _validate_flight_config(kwargs)
    _validate_flight_metadata(kwargs)
    return _motherduck_metadata_function(
        "md_update_flight",
        _flight_summary_columns(),
        columns=columns,
        **kwargs,
    )


def md_update_flight_from_github(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Update flight_id from github or its last GitHub source on execution."""
    return _motherduck_metadata_function(
        "md_update_flight_from_github",
        _FLIGHT_GITHUB_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_delete_flight(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Delete a Flight. Runs when the statement executes.

    SQL parameters: flight_id (required).
    """
    return _motherduck_metadata_function(
        "md_delete_flight",
        MOTHERDUCK_DELETE_FLIGHT_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_run_flight(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Start a run of a Flight. Runs when the statement executes.

    SQL parameters: flight_id (required), config.
    """
    _validate_flight_config(kwargs)
    return _motherduck_metadata_function(
        "md_run_flight",
        _flight_run_columns(),
        columns=columns,
        **kwargs,
    )


def md_cancel_flight_run(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Cancel a Flight run. Runs when the statement executes.

    SQL parameters: flight_id and run_number (required).
    """
    return _motherduck_metadata_function(
        "md_cancel_flight_run",
        MOTHERDUCK_CANCEL_FLIGHT_RUN_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_get_flight_run(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Read one Flight run.

    SQL parameters: flight_id and run_number (required).
    """
    return _motherduck_metadata_function(
        "md_get_flight_run",
        _flight_run_columns(),
        columns=columns,
        **kwargs,
    )


def md_list_flight_runs(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """List the runs of a Flight.

    SQL parameters: flight_id (required), limit, offset.
    """
    return _motherduck_metadata_function(
        "md_list_flight_runs",
        _flight_run_columns(),
        columns=columns,
        **kwargs,
    )


def md_flight_runs(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    _warn_deprecated_flight_helper("md_flight_runs", "md_list_flight_runs")
    return md_list_flight_runs(columns=columns, **kwargs)


def md_flight_usage(*, columns: Optional[Iterable[str]] = None) -> Any:
    """Return one usage row per Flight run. Apply filters with select().where()."""
    return _motherduck_metadata_function(
        "md_flight_usage", _FLIGHT_USAGE_COLUMNS, columns=columns
    )


def md_get_flight_logs(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Read the logs of a Flight run.

    SQL parameters: flight_id and run_number (required), limit, offset.
    """
    return _motherduck_metadata_function(
        "md_get_flight_logs",
        _flight_log_columns(),
        columns=columns,
        **kwargs,
    )


def md_flight_logs(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    _warn_deprecated_flight_helper("md_flight_logs", "md_get_flight_logs")
    return _compatibility_subquery(
        md_get_flight_logs,
        columns=columns,
        legacy_to_flight=_legacy_log_column_replacements(),
        default_columns=MOTHERDUCK_JOB_RUN_LOG_COLUMNS,
        kwargs=kwargs,
    )


def md_list_flight_versions(
    *,
    columns: Optional[Iterable[str]] = None,
    include_origin: bool = False,
    **kwargs: Any,
) -> Any:
    """List the versions of a Flight.

    SQL parameters: flight_id (required), limit, offset.
    ``include_origin=True`` adds GitHub provenance on updated extensions.
    """
    return _motherduck_metadata_function(
        "md_list_flight_versions",
        _flight_version_columns(include_source=False, include_origin=include_origin),
        columns=columns,
        **kwargs,
    )


def md_flight_versions(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    _warn_deprecated_flight_helper("md_flight_versions", "md_list_flight_versions")
    return md_list_flight_versions(columns=columns, **kwargs)


def md_get_flight_version(
    *,
    columns: Optional[Iterable[str]] = None,
    include_origin: bool = False,
    **kwargs: Any,
) -> Any:
    """Read one version of a Flight.

    SQL parameters: flight_id and version_number (required).
    ``include_origin=True`` adds GitHub provenance on updated extensions.
    """
    return _motherduck_metadata_function(
        "md_get_flight_version",
        _flight_version_columns(include_source=True, include_origin=include_origin),
        columns=columns,
        **kwargs,
    )


def md_create_job(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_create_job",
        md_create_flight,
        columns=columns,
        legacy_to_flight=_JOB_SUMMARY_COLUMN_REPLACEMENTS,
        default_columns=MOTHERDUCK_JOB_SUMMARY_COLUMNS,
        **kwargs,
    )


def md_jobs(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_jobs",
        md_list_flights,
        columns=columns,
        legacy_to_flight=_JOB_SUMMARY_COLUMN_REPLACEMENTS,
        default_columns=MOTHERDUCK_JOB_SUMMARY_COLUMNS,
        **kwargs,
    )


def md_get_job(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_get_job",
        md_get_flight,
        columns=columns,
        legacy_to_flight=_JOB_SUMMARY_COLUMN_REPLACEMENTS,
        default_columns=MOTHERDUCK_JOB_SUMMARY_COLUMNS,
        **kwargs,
    )


def md_update_job(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_update_job",
        md_update_flight,
        columns=columns,
        legacy_to_flight=_JOB_SUMMARY_COLUMN_REPLACEMENTS,
        default_columns=MOTHERDUCK_JOB_SUMMARY_COLUMNS,
        **kwargs,
    )


def md_delete_job(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_delete_job",
        md_delete_flight,
        columns=columns,
        legacy_to_flight=_UNCHANGED_JOB_COLUMNS,
        default_columns=MOTHERDUCK_DELETE_JOB_COLUMNS,
        **kwargs,
    )


def md_run_job(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_run_job",
        md_run_flight,
        columns=columns,
        legacy_to_flight=_JOB_RUN_COLUMN_REPLACEMENTS,
        default_columns=MOTHERDUCK_JOB_RUN_COLUMNS,
        **kwargs,
    )


def md_cancel_job_run(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_cancel_job_run",
        md_cancel_flight_run,
        columns=columns,
        legacy_to_flight=_UNCHANGED_JOB_COLUMNS,
        default_columns=MOTHERDUCK_CANCEL_JOB_RUN_COLUMNS,
        **kwargs,
    )


def md_job_runs(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_job_runs",
        md_list_flight_runs,
        columns=columns,
        legacy_to_flight=_JOB_RUN_COLUMN_REPLACEMENTS,
        default_columns=MOTHERDUCK_JOB_RUN_COLUMNS,
        **kwargs,
    )


def md_job_run_logs(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_job_run_logs",
        md_get_flight_logs,
        columns=columns,
        legacy_to_flight=_legacy_log_column_replacements(),
        default_columns=MOTHERDUCK_JOB_RUN_LOG_COLUMNS,
        **kwargs,
    )


def md_job_versions(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    return _legacy_job_subquery(
        "md_job_versions",
        md_list_flight_versions,
        columns=columns,
        legacy_to_flight=_JOB_VERSION_COLUMN_REPLACEMENTS,
        default_columns=_job_version_columns(include_source=False),
        **kwargs,
    )


def md_get_job_version(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    return _legacy_job_subquery(
        "md_get_job_version",
        md_get_flight_version,
        columns=columns,
        legacy_to_flight=_JOB_VERSION_COLUMN_REPLACEMENTS,
        default_columns=_job_version_columns(include_source=True),
        **kwargs,
    )


def md_create_dive(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Create a Dive. Runs when the statement executes.

    SQL parameters: title and content (required), description, required_resources,
    api_version.
    """
    return _motherduck_metadata_function(
        "md_create_dive",
        _dive_detail_columns(),
        columns=columns,
        **kwargs,
    )


def md_update_dive_metadata(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Rename or describe a Dive. Runs when the statement executes.

    SQL parameters: id (required), title, description.
    """
    return _motherduck_metadata_function(
        "md_update_dive_metadata",
        _dive_summary_columns(include_required_resources=False),
        columns=columns,
        **kwargs,
    )


def md_update_dive_status(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Set the status of a Dive. Runs when the statement executes.

    SQL parameters: id and status (required), version.
    """
    return _motherduck_metadata_function(
        "md_update_dive_status",
        _dive_summary_columns(include_required_resources=False),
        columns=columns,
        **kwargs,
    )


def md_update_dive_content(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Publish a new version of a Dive. Runs when the statement executes.

    SQL parameters: id and content (required), description, required_resources,
    api_version.
    """
    return _motherduck_metadata_function(
        "md_update_dive_content",
        MOTHERDUCK_DIVE_VERSION_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_get_dive(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Read one Dive with its content.

    SQL parameters: id (required).
    """
    return _motherduck_metadata_function(
        "md_get_dive",
        (*_dive_detail_columns(), "content"),
        columns=columns,
        **kwargs,
    )


def md_list_dive_versions(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """List the versions of a Dive.

    SQL parameters: id (required), limit, offset.
    """
    return _motherduck_metadata_function(
        "md_list_dive_versions",
        MOTHERDUCK_DIVE_VERSION_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_get_dive_version(
    *, columns: Optional[Iterable[str]] = None, **kwargs: Any
) -> Any:
    """Read one version of a Dive.

    SQL parameters: id and version (required).
    """
    return _motherduck_metadata_function(
        "md_get_dive_version",
        MOTHERDUCK_GET_DIVE_VERSION_COLUMNS,
        columns=columns,
        **kwargs,
    )


def md_delete_dive(*, columns: Optional[Iterable[str]] = None, **kwargs: Any) -> Any:
    """Delete a Dive. Runs when the statement executes.

    SQL parameters: id (required).
    """
    return _motherduck_metadata_function(
        "md_delete_dive",
        MOTHERDUCK_DELETE_DIVE_COLUMNS,
        columns=columns,
        **kwargs,
    )
