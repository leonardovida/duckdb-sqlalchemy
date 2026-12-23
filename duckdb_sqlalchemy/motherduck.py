from __future__ import annotations

import hashlib
import json
import os
import re
import warnings
from itertools import cycle
from typing import (
    Any,
    Collection,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
)
from urllib.parse import parse_qs

import sqlalchemy
from sqlalchemy import create_engine
from sqlalchemy.engine import URL as SAURL
from sqlalchemy.engine.url import make_url as sa_make_url
from sqlalchemy.pool import Pool, QueuePool

from ._query import merge_query_mappings, stringify_query_value
from ._supports import duckdb_version
from .url import database_from_path

DBINSTANCE_INACTIVITY_TTL_KEY = "dbinstance_inactivity_ttl"
MOTHERDUCK_DBINSTANCE_INACTIVITY_TTL_KEY = "motherduck_dbinstance_inactivity_ttl"
MOTHERDUCK_ATTACH_MODE_KEY = "motherduck_attach_mode"
MOTHERDUCK_HOST_KEY = "motherduck_host"
MOTHERDUCK_REGION_HOST_KEY = "motherduck_region_host"
MOTHERDUCK_PORT_KEY = "motherduck_port"
MOTHERDUCK_USE_TLS_KEY = "motherduck_use_tls"
MOTHERDUCK_GRPC_LOCAL_SUBCHANNEL_POOL_KEY = "motherduck_grpc_local_subchannel_pool"
CONNECTION_TIMEOUT_KEY = "connection_timeout"
MOTHERDUCK_CONNECTION_TIMEOUT_KEY = "motherduck_connection_timeout"
HOST_KEY = "host"
REGION_HOST_KEY = "region_host"
PORT_KEY = "port"
TLS_KEY = "tls"
GRPC_LOCAL_SUBCHANNEL_POOL_KEY = "grpc_local_subchannel_pool"
SHORT_LIVED_TOKEN_KEY = "slt"
SESSION_HINT_KEY = "session_hint"
SESSION_NAME_KEY = "session_name"
SESSION_CONTEXT_KEY = "session_context"
MOTHERDUCK_SESSION_CONTEXT_KEY = "motherduck_session_context"
MOTHERDUCK_SESSION_HINT_KEY = "motherduck_session_hint"
MOTHERDUCK_SESSION_NAME_KEY = "motherduck_session_name"
MOTHERDUCK_SAAS_MODE_KEY = "motherduck_saas_mode"
# A connection-level MotherDuck setting, not a startup parameter: the extension
# ignores it in the ``md:`` string and rejects it as global DuckDB config, so it
# stays config and the dialect applies it with ``SET`` on each new connection.
MOTHERDUCK_ENABLE_SERVER_SIDE_TEMP_TABLES_KEY = (
    "motherduck_enable_server_side_temp_tables"
)
TOKEN_ALIAS_KEY = "token"
MOTHERDUCK_OAUTH_TOKEN_KEY = "motherduck_oauth_token"
OAUTH_TOKEN_ALIAS_KEY = "oauth_token"
CACHE_BUST_ALIAS_KEY = "cachebust"
MOTHERDUCK_DATABASE_PREFIXES = ("md:", "motherduck:")

MOTHERDUCK_PATH_QUERY_KEYS = {
    "user",
    MOTHERDUCK_HOST_KEY,
    HOST_KEY,
    MOTHERDUCK_REGION_HOST_KEY,
    REGION_HOST_KEY,
    MOTHERDUCK_PORT_KEY,
    PORT_KEY,
    MOTHERDUCK_USE_TLS_KEY,
    TLS_KEY,
    MOTHERDUCK_GRPC_LOCAL_SUBCHANNEL_POOL_KEY,
    GRPC_LOCAL_SUBCHANNEL_POOL_KEY,
    CONNECTION_TIMEOUT_KEY,
    MOTHERDUCK_CONNECTION_TIMEOUT_KEY,
    SHORT_LIVED_TOKEN_KEY,
    SESSION_NAME_KEY,
    SESSION_CONTEXT_KEY,
    MOTHERDUCK_SESSION_CONTEXT_KEY,
    MOTHERDUCK_SESSION_NAME_KEY,
    SESSION_HINT_KEY,
    MOTHERDUCK_SESSION_HINT_KEY,
    "attach_mode",
    MOTHERDUCK_ATTACH_MODE_KEY,
    "access_mode",
    DBINSTANCE_INACTIVITY_TTL_KEY,
    MOTHERDUCK_DBINSTANCE_INACTIVITY_TTL_KEY,
    "saas_mode",
    MOTHERDUCK_SAAS_MODE_KEY,
    "cache_buster",
    CACHE_BUST_ALIAS_KEY,
}

MOTHERDUCK_CONFIG_KEYS = MOTHERDUCK_PATH_QUERY_KEYS | {
    TOKEN_ALIAS_KEY,
    "motherduck_token",
    MOTHERDUCK_OAUTH_TOKEN_KEY,
    OAUTH_TOKEN_ALIAS_KEY,
}

MOTHERDUCK_CREDENTIAL_KEYS = frozenset(
    {
        TOKEN_ALIAS_KEY,
        "motherduck_token",
        MOTHERDUCK_OAUTH_TOKEN_KEY,
        OAUTH_TOKEN_ALIAS_KEY,
        SHORT_LIVED_TOKEN_KEY,
    }
)

DIALECT_QUERY_KEYS = {"duckdb_sqlalchemy_pool", "pool"}
CONNECT_ARG_MAPPING_KEYS = ("config", "url_config")

# ``sqlalchemy.create_engine`` keyword arguments that ``create_motherduck_engine``
# forwards to the engine instead of treating them as DuckDB/MotherDuck config.
CREATE_ENGINE_KWARGS = frozenset(
    {
        "creator",
        "echo",
        "echo_pool",
        "enable_from_linting",
        "execution_options",
        "future",
        "hide_parameters",
        "insertmanyvalues_page_size",
        "isolation_level",
        "json_deserializer",
        "json_serializer",
        "label_length",
        "logging_name",
        "max_identifier_length",
        "max_overflow",
        "module",
        "paramstyle",
        "plugins",
        "pool_logging_name",
        "pool_reset_on_return",
        "pool_size",
        "pool_timeout",
        "pool_use_lifo",
        "query_cache_size",
        "skip_autocommit_rollback",
        "use_insertmanyvalues",
    }
)
# Arguments only ``QueuePool`` accepts; passing them implies pooling.
QUEUE_POOL_KWARGS = frozenset(
    {"pool_size", "max_overflow", "pool_timeout", "pool_use_lifo"}
)


def _warn_deprecated_ttl_alias() -> None:
    warnings.warn(
        "`motherduck_dbinstance_inactivity_ttl` is deprecated; use "
        "`dbinstance_inactivity_ttl` instead.",
        DeprecationWarning,
        stacklevel=3,
    )


def _warn_deprecated_path_query_alias(alias_key: str, canonical_key: str) -> None:
    warnings.warn(
        f"`{alias_key}` is deprecated; use `{canonical_key}` instead.",
        DeprecationWarning,
        stacklevel=3,
    )


def _normalize_alias(
    values: Dict[str, Any],
    *,
    canonical_key: str,
    alias_key: str,
    warn_on_alias: bool = True,
    drop_alias: bool = False,
) -> Dict[str, Any]:
    if warn_on_alias and alias_key in values:
        _warn_deprecated_path_query_alias(alias_key, canonical_key)

    alias_value = values.pop(alias_key, None) if drop_alias else values.get(alias_key)
    if canonical_key not in values and alias_value is not None:
        values[canonical_key] = alias_value
    return values


PATH_QUERY_ALIASES = (
    (MOTHERDUCK_HOST_KEY, HOST_KEY),
    (MOTHERDUCK_REGION_HOST_KEY, REGION_HOST_KEY),
    (MOTHERDUCK_PORT_KEY, PORT_KEY),
    (MOTHERDUCK_USE_TLS_KEY, TLS_KEY),
    (MOTHERDUCK_GRPC_LOCAL_SUBCHANNEL_POOL_KEY, GRPC_LOCAL_SUBCHANNEL_POOL_KEY),
    (MOTHERDUCK_CONNECTION_TIMEOUT_KEY, CONNECTION_TIMEOUT_KEY),
    (SESSION_HINT_KEY, SESSION_NAME_KEY),
    (MOTHERDUCK_SESSION_HINT_KEY, SESSION_NAME_KEY),
    (MOTHERDUCK_SESSION_NAME_KEY, SESSION_NAME_KEY),
    (MOTHERDUCK_SESSION_CONTEXT_KEY, SESSION_CONTEXT_KEY),
    (MOTHERDUCK_ATTACH_MODE_KEY, "attach_mode"),
    (MOTHERDUCK_SAAS_MODE_KEY, "saas_mode"),
    (CACHE_BUST_ALIAS_KEY, "cache_buster"),
    (MOTHERDUCK_DBINSTANCE_INACTIVITY_TTL_KEY, DBINSTANCE_INACTIVITY_TTL_KEY),
)
# Prefixed spellings that MotherDuck documents as config names in their own
# right; they are normalized to the URL spelling without a deprecation warning.
UNDEPRECATED_PATH_QUERY_ALIASES = frozenset(
    {MOTHERDUCK_CONNECTION_TIMEOUT_KEY, MOTHERDUCK_SESSION_CONTEXT_KEY}
)


def _normalize_path_query_aliases(path_query: Dict[str, Any]) -> Dict[str, Any]:
    normalized = path_query
    for alias_key, canonical_key in PATH_QUERY_ALIASES:
        warn_on_alias = (
            alias_key != MOTHERDUCK_DBINSTANCE_INACTIVITY_TTL_KEY
            and alias_key not in UNDEPRECATED_PATH_QUERY_ALIASES
        )
        if (
            alias_key == MOTHERDUCK_DBINSTANCE_INACTIVITY_TTL_KEY
            and alias_key in normalized
        ):
            _warn_deprecated_ttl_alias()
            warn_on_alias = False
        normalized = _normalize_alias(
            normalized,
            canonical_key=canonical_key,
            alias_key=alias_key,
            warn_on_alias=warn_on_alias,
            drop_alias=True,
        )
    context = normalized.get(SESSION_CONTEXT_KEY)
    if isinstance(context, Mapping):
        if not all(
            isinstance(k, str) and isinstance(v, str) for k, v in context.items()
        ):
            raise ValueError(
                "MotherDuck session_context keys and values must be strings"
            )
        if len({key.lower() for key in context}) != len(context):
            raise ValueError(
                "MotherDuck session_context keys must be unique ignoring case"
            )
        # A stable database string lets equivalent contexts share a DuckDB
        # instance regardless of the order of the input mapping.
        normalized[SESSION_CONTEXT_KEY] = json.dumps(
            dict(context), sort_keys=True, separators=(",", ":")
        )
    elif context is not None and not isinstance(context, str):
        raise ValueError(
            "MotherDuck session_context requires one JSON object or mapping"
        )
    return normalized


def _is_session_context(key: str) -> bool:
    return key in {
        SESSION_CONTEXT_KEY,
        MOTHERDUCK_SESSION_CONTEXT_KEY,
    } or key.startswith("session_context.")


def _validate_context_parameters(pairs: Sequence[Tuple[str, str]]) -> None:
    keys = [key.lower() for key, _ in pairs if _is_session_context(key)]
    if not keys:
        return
    if len(set(keys)) != len(keys):
        raise ValueError("MotherDuck session_context keys must be unique ignoring case")
    if SESSION_CONTEXT_KEY in keys and len(keys) > 1:
        raise ValueError(
            "Use either session_context or session_context.<key>, not both"
        )


def _normalize_path_query_mapping(
    *mappings: Optional[Mapping[str, Any]],
) -> Dict[str, Any]:
    # Resolve aliases per source so a later source wins even when it uses a
    # deprecated spelling of a key an earlier source set canonically.
    return merge_query_mappings(
        *(_normalize_path_query_aliases(dict(mapping or {})) for mapping in mappings)
    )


def _normalize_config_aliases(config: Dict[str, Any]) -> Dict[str, Any]:
    if MOTHERDUCK_DBINSTANCE_INACTIVITY_TTL_KEY in config:
        _warn_deprecated_ttl_alias()
    normalized = _normalize_alias(
        config,
        canonical_key=MOTHERDUCK_DBINSTANCE_INACTIVITY_TTL_KEY,
        alias_key=DBINSTANCE_INACTIVITY_TTL_KEY,
        warn_on_alias=False,
    )
    return _normalize_alias(
        normalized,
        canonical_key=MOTHERDUCK_OAUTH_TOKEN_KEY,
        alias_key=OAUTH_TOKEN_ALIAS_KEY,
        warn_on_alias=False,
        drop_alias=True,
    )


def _partition_query(
    query: Mapping[str, Any], *, ignored_keys: Collection[str] = ()
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    path_query: Dict[str, Any] = {}
    remaining: Dict[str, Any] = {}
    ignored = set(ignored_keys)
    for key, value in query.items():
        if key in ignored:
            continue
        if key in MOTHERDUCK_PATH_QUERY_KEYS or key.startswith("session_context."):
            path_query[key] = value
        else:
            remaining[key] = value
    return path_query, remaining


def _split_path_query(
    query: Mapping[str, Any], *, ignored_keys: Collection[str] = ()
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    path_query, remaining = _partition_query(query, ignored_keys=ignored_keys)
    return _normalize_path_query_mapping(path_query), remaining


def split_url_query(query: Dict[str, Any]) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    return _split_path_query(query, ignored_keys=DIALECT_QUERY_KEYS)


def extract_path_query_from_config(config: Dict[str, Any]) -> Dict[str, Any]:
    path_query, remaining = _split_path_query(config)
    config.clear()
    config.update(remaining)
    return path_query


def is_motherduck_database(database: Optional[str]) -> bool:
    """Return True when ``database`` targets MotherDuck (``md:``/``motherduck:``)."""
    if not database:
        return False
    return database.lower().startswith(MOTHERDUCK_DATABASE_PREFIXES)


def _parse_database_query(query_string: str) -> List[Tuple[str, str]]:
    # The MotherDuck extension splits its query string on "&" and the first
    # "=" and does not percent-decode, so neither does the dialect.
    pairs = []
    for segment in query_string.split("&"):
        if segment:
            key, _, value = segment.partition("=")
            pairs.append((key, value))
    return pairs


def _query_pairs(query: Mapping[str, Any]) -> List[Tuple[str, str]]:
    pairs = []
    for key, value in query.items():
        values = value if isinstance(value, (list, tuple)) else (value,)
        for item in values:
            text = stringify_query_value(item)
            if any(char in part for part in (key, text) for char in "&#") or (
                "=" in key
            ):
                # The value is left out of the message because path
                # parameters include short-lived tokens.
                raise ValueError(
                    f"The MotherDuck parameter {key!r} cannot be written to the "
                    "database string: MotherDuck reads parameter values "
                    "literally up to the next '&' or '#', so keys and values "
                    "must not contain '&' or '#', and keys must not contain '='."
                )
            pairs.append((key, text))
    return pairs


def _format_database_query(pairs: Sequence[Tuple[str, str]]) -> str:
    return "&".join(f"{key}={value}" for key, value in pairs)


def _database_query_keys(database: Optional[str]) -> Collection[str]:
    if not database or "?" not in database:
        return ()
    _, _, query_string = database.partition("?")
    return {key for key, _ in _parse_database_query(query_string)}


def has_explicit_motherduck_credential(
    database: Optional[str], config: Mapping[str, Any]
) -> bool:
    """Return True when a token/credential is set in ``config`` or ``database``."""
    if any(key in config for key in MOTHERDUCK_CREDENTIAL_KEYS):
        return True
    return any(
        key in MOTHERDUCK_CREDENTIAL_KEYS for key in _database_query_keys(database)
    )


def append_query_to_database(
    database: Optional[str], query: Dict[str, Any]
) -> Optional[str]:
    """Add ``query`` to the query string of an ``md:`` database string.

    Keys in ``query`` replace the same keys already in ``database``. Values
    are written as they are, without percent-encoding, because MotherDuck
    reads them literally. A value that contains ``&`` or ``#`` raises
    ``ValueError``.
    """
    if not query:
        return database
    added = _query_pairs(query)
    if database is None:
        return f"?{_format_database_query(added)}"
    base, separator, existing = database.partition("?")
    if not separator:
        return f"{database}?{_format_database_query(added)}"
    # Group repeated keys at their first position, as parse_qs does.
    grouped: Dict[str, List[str]] = {}
    for key, value in _parse_database_query(existing):
        if key not in query:
            grouped.setdefault(key, []).append(value)
    pairs = [(key, value) for key, values in grouped.items() for value in values]
    return f"{base}?{_format_database_query(pairs + added)}"


def _database_with_path_query(
    database: Optional[str],
    *mappings: Optional[Mapping[str, Any]],
    keep_existing: bool = False,
) -> Optional[str]:
    validate_motherduck_database_name(database)
    path_query = _normalize_path_query_mapping(*mappings)
    if keep_existing:
        existing = _database_query_keys(database)
        path_query = {
            key: value for key, value in path_query.items() if key not in existing
        }
    database = append_query_to_database(database, path_query)
    if database is None or "?" not in database:
        return database
    # The database string is DuckDB's instance cache key, so equal parameters
    # must give an equal string whatever order they were passed in.
    base, _, query_string = database.partition("?")
    pairs = sorted(_parse_database_query(query_string), key=lambda pair: pair[0])
    _validate_context_parameters(pairs)
    return f"{base}?{_format_database_query(pairs)}"


def split_database_and_url_config(
    database: Optional[str], query: Mapping[str, Any]
) -> Tuple[Optional[str], Dict[str, Any]]:
    """
    Split URL query params into the database string and DuckDB config.

    MotherDuck path params (``attach_mode``, ``session_name``, ...) are only
    moved into the database string for ``md:``/``motherduck:`` databases. For
    local files and ``:memory:`` every param stays DuckDB config, so
    ``access_mode=read_only`` opens the file read-only instead of becoming part
    of the file name.
    """

    if not is_motherduck_database(database):
        config = {k: v for k, v in query.items() if k not in DIALECT_QUERY_KEYS}
        return database, config
    path_query, config = split_url_query(dict(query))
    return _database_with_path_query(database, path_query), config


def move_path_query_to_database(
    database: Optional[str], config: Dict[str, Any]
) -> Optional[str]:
    """Move MotherDuck path params from ``config`` into an ``md:`` database.

    Params already in the database string came from the URL, which wins
    over ``connect_args["config"]`` as it does for other settings.
    """
    if not is_motherduck_database(database):
        return database
    path_query = extract_path_query_from_config(config)
    database = _database_with_path_query(database, path_query, keep_existing=True)
    # Older clients silently ignore the context. Refuse to open an instance
    # without the tenant information the caller requested.
    if duckdb_version.release < (1, 5, 6) and any(
        _is_session_context(key) for key in _database_query_keys(database)
    ):
        raise ValueError("MotherDuck session_context requires DuckDB 1.5.6 or newer")
    return database


def validate_motherduck_database_name(database: Optional[str]) -> None:
    if database is None or not is_motherduck_database(database):
        return
    database_name = database.split("?", 1)[0].split(":", 1)[1]
    if "," in database_name:
        raise ValueError("MotherDuck database names cannot contain commas")


def MotherDuckURL(
    *,
    database: str,
    query: Optional[Mapping[str, Any]] = None,
    path_query: Optional[Mapping[str, Any]] = None,
    **kwargs: Any,
) -> SAURL:
    """
    Build a SQLAlchemy URL for MotherDuck.

    Routing/cache parameters (``attach_mode``, ``session_name``, ...) are kept
    in ``URL.query`` so ``str(url)`` round-trips through ``make_url``; the
    dialect moves them into the MotherDuck database string when connecting.
    A query string embedded in ``database`` is treated the same way, with
    explicit ``query``/``path_query``/keyword params taking precedence.
    """

    database_name, separator, embedded = database.partition("?")
    if not is_motherduck_database(database_name):
        raise ValueError(
            f"MotherDuck databases start with 'md:' or 'motherduck:', got "
            f"{database_name!r}. Use 'md:{database_name}' for a MotherDuck "
            "database, or sqlalchemy.create_engine for a local one."
        )
    validate_motherduck_database_name(database_name)
    embedded_query: Dict[str, Any] = {}
    if separator:
        embedded_query = {
            key: values[0] if len(values) == 1 else tuple(values)
            for key, values in parse_qs(embedded, keep_blank_values=True).items()
        }
    embedded_path, embedded_config = _partition_query(embedded_query)
    query_path, query_config = _partition_query(query or {})
    path_kwargs, config_kwargs = _partition_query(kwargs)
    config_params = merge_query_mappings(embedded_config, query_config, config_kwargs)
    path_params = _normalize_path_query_mapping(
        embedded_path, query_path, path_query, path_kwargs
    )
    return SAURL.create(
        "duckdb", database=database_name, query={**config_params, **path_params}
    )


def stable_session_name(
    value: Union[str, int],
    *,
    salt: Optional[str] = None,
    length: int = 16,
) -> str:
    """Hash a user or tenant ID into a ``session_name`` that stays the same.

    MotherDuck routes connections with the same ``session_name`` to the same
    read-scaling duckling, so a user keeps a warm cache. The hash keeps the ID
    itself out of URLs. ``salt`` separates applications that share IDs::

        create_motherduck_engine(
            database="md:my_db", session_name=stable_session_name(user_id)
        )
    """
    if length <= 0:
        raise ValueError("length must be positive")
    payload = str(value)
    if salt:
        payload = f"{salt}:{payload}"
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return digest[:length]


def stable_session_hint(
    value: Union[str, int],
    *,
    salt: Optional[str] = None,
    length: int = 16,
) -> str:
    warnings.warn(
        "`stable_session_hint` is deprecated; use `stable_session_name` instead.",
        DeprecationWarning,
        stacklevel=2,
    )
    return stable_session_name(value, salt=salt, length=length)


def _default_to_queue_pool(engine_kwargs: Dict[str, Any]) -> None:
    if "poolclass" in engine_kwargs or "pool" in engine_kwargs:
        return
    if any(key in engine_kwargs for key in QUEUE_POOL_KWARGS):
        engine_kwargs["poolclass"] = QueuePool


def create_motherduck_engine(
    *,
    database: str,
    query: Optional[Mapping[str, Any]] = None,
    connect_args: Optional[Mapping[str, Any]] = None,
    performance: bool = False,
    poolclass: Optional[Type[Pool]] = None,
    pool_pre_ping: Optional[bool] = None,
    pool_recycle: Optional[int] = None,
    **path_params: Any,
) -> sqlalchemy.engine.Engine:
    """
    Create an engine for a MotherDuck database.

    Extra keyword arguments are MotherDuck path params or DuckDB config, except
    for known ``sqlalchemy.create_engine`` arguments (``pool_size``,
    ``max_overflow``, ``echo``, ``execution_options``, ...), which are passed
    to ``create_engine``. Pool sizing arguments without an explicit
    ``poolclass`` select ``QueuePool``.
    """

    engine_kwargs: Dict[str, Any] = {
        key: path_params.pop(key)
        for key in list(path_params)
        if key in CREATE_ENGINE_KWARGS
    }
    # A Pool instance goes to create_engine. A string such as pool="queue"
    # stays in the URL as the dialect's pool override.
    if isinstance(path_params.get("pool"), Pool):
        engine_kwargs["pool"] = path_params.pop("pool")
    url = MotherDuckURL(database=database, query=query, **path_params)
    # Keep credentials and tenant identifiers out of the engine label.
    private = _private_query(url)
    params = _copy_connect_params(connect_args or {})
    if private:
        params["config"] = {**params.get("config", {}), **private}
        url = url.difference_update_query(private)

    if poolclass is not None:
        engine_kwargs["poolclass"] = poolclass
    if pool_pre_ping is not None:
        engine_kwargs["pool_pre_ping"] = pool_pre_ping
    if pool_recycle is not None:
        engine_kwargs["pool_recycle"] = pool_recycle

    # A Pool instance brings its own settings, and create_engine rejects others.
    if performance and "pool" not in engine_kwargs:
        # pool="null" in the URL chooses the class.
        if "pool" not in path_params:
            engine_kwargs.setdefault("poolclass", QueuePool)
        engine_kwargs.setdefault("pool_pre_ping", True)
        engine_kwargs.setdefault("pool_recycle", 23 * 3600)
    _default_to_queue_pool(engine_kwargs)

    return create_engine(url, connect_args=params, **engine_kwargs)


def _private_query(url: SAURL) -> Dict[str, Any]:
    return {
        key: value
        for key, value in url.query.items()
        if key in MOTHERDUCK_CREDENTIAL_KEYS or _is_session_context(key)
    }


def _normalize_path_item(path: Union[str, "os.PathLike[str]", SAURL]) -> SAURL:
    if isinstance(path, os.PathLike):
        # A path has no query string, so "?" belongs to the file name.
        return SAURL.create("duckdb", database=database_from_path(path))
    if isinstance(path, str) and re.match(r"duckdb(?:\+\w+)?://", path):
        path = sa_make_url(path)
    if isinstance(path, SAURL):
        # Move a query string embedded in the database into the URL query,
        # so the engine label can drop credentials from it. Keys already in
        # the URL query win.
        database, separator, query_string = (path.database or "").partition("?")
        if not separator:
            return path
        return path.set(
            database=database,
            query={**_parse_path_query(database, query_string), **dict(path.query)},
        )
    database, separator, query_string = path.partition("?")
    if not separator:
        return SAURL.create("duckdb", database=path)
    return SAURL.create(
        "duckdb", database=database, query=_parse_path_query(database, query_string)
    )


def _parse_path_query(database: str, query_string: str) -> Dict[str, Any]:
    if database.startswith(MOTHERDUCK_DATABASE_PREFIXES):
        # MotherDuck reads its database string literally, "%" and "+" included.
        grouped: Dict[str, List[str]] = {}
        for key, value in _parse_database_query(query_string):
            grouped.setdefault(key, []).append(value)
    else:
        grouped = parse_qs(query_string, keep_blank_values=True)
    return {
        key: values[0] if len(values) == 1 else tuple(values)
        for key, values in grouped.items()
    }


def _merge_connect_args(
    base: Mapping[str, Any], extra: Mapping[str, Any]
) -> Dict[str, Any]:
    merged = _copy_connect_params(base)
    if not extra:
        return merged
    remaining = _copy_connect_params(extra)
    for key in CONNECT_ARG_MAPPING_KEYS:
        extra_mapping = remaining.pop(key, None)
        if extra_mapping is None:
            continue
        merged[key] = {**merged.get(key, {}), **extra_mapping}
    merged.update(remaining)
    return merged


def _copy_connect_params(params: Mapping[str, Any]) -> Dict[str, Any]:
    copied = dict(params)
    for key in CONNECT_ARG_MAPPING_KEYS:
        value = copied.get(key)
        if value is not None:
            copied[key] = dict(value)
    return copied


def create_engine_from_paths(
    paths: Sequence[Union[str, "os.PathLike[str]", SAURL]],
    *,
    connect_args: Optional[Mapping[str, Any]] = None,
    **engine_kwargs: Any,
) -> sqlalchemy.engine.Engine:
    """Create one engine whose pool spreads connections over several databases.

    Each new connection opens the next path in turn. ``paths`` holds file
    names, :class:`pathlib.Path` objects, MotherDuck names or URLs of databases
    with the same tables, such as copies used for reading. Remaining keyword
    arguments go to ``sqlalchemy.create_engine``. Pool sizing arguments select
    ``QueuePool``::

        engine = create_engine_from_paths(["md:db_a", "md:db_b"], pool_size=4)
    """
    if isinstance(paths, (str, os.PathLike)):
        raise TypeError("paths must be a list of databases, not a single path")
    if not paths:
        raise ValueError("paths must not be empty")

    urls = [_normalize_path_item(path) for path in paths]
    if len({url.drivername for url in urls}) != 1:
        raise ValueError("all paths must use the same drivername")

    from ._dialect import Dialect  # avoid import cycle

    connect_params = []
    contexts = set()
    for url in urls:
        _, params = Dialect().create_connect_args(url)
        merged = _merge_connect_args(params, connect_args or {})
        connect_params.append(merged)
        # A pool can hand out any of its connections to the next caller.
        # Compare the effective context after merging URL and config settings.
        database = move_path_query_to_database(
            merged.get("database"), dict(merged.get("config") or {})
        )
        pairs = _parse_database_query((database or "").partition("?")[2])
        contexts.add(tuple((k, v) for k, v in pairs if _is_session_context(k)))
    if len(contexts) > 1:
        raise ValueError("Use a separate engine for each MotherDuck session_context")

    params_cycle = cycle(connect_params)

    def creator() -> Any:
        params = _copy_connect_params(next(params_cycle))
        # The engine's dialect has the DBAPI's numeric_dollar paramstyle. A
        # bare Dialect() renders SET values for pyformat and doubles '%'.
        return engine.dialect.connect(**params)

    _default_to_queue_pool(engine_kwargs)
    # The creator connects, so the engine URL only labels the engine. Keep
    # credentials out of it.
    label = urls[0].difference_update_query(_private_query(urls[0]))
    engine = create_engine(label, creator=creator, **engine_kwargs)
    return engine
