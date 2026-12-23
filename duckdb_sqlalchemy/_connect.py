"""Turn engine URL and connect_args settings into duckdb.connect() arguments."""

import os
from typing import Any, Dict, Optional, Tuple

from sqlalchemy import util
from sqlalchemy.exc import ArgumentError

from ._pool import _looks_like_motherduck
from .config import get_core_config, get_native_config, needs_set
from .motherduck import (
    DIALECT_QUERY_KEYS,
    _normalize_config_aliases,
    has_explicit_motherduck_credential,
    move_path_query_to_database,
)


def _apply_motherduck_defaults(config: Dict[str, Any], database: Optional[str]) -> None:
    if _looks_like_motherduck(database) and not has_explicit_motherduck_credential(
        database, config
    ):
        token = os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")
        if token:
            config["motherduck_token"] = token

    if "motherduck_token" in config and not isinstance(config["motherduck_token"], str):
        raise TypeError("motherduck_token must be a string")


def _normalize_motherduck_config(config: Dict[str, Any]) -> None:
    _normalize_config_aliases(config)


def _pop_application_name(config: Dict[str, Any]) -> Optional[str]:
    application_name = config.pop("application_name", None)
    if application_name is None:
        return None
    return str(application_name)


def _move_read_only(cparams: Dict[str, Any], config: Dict[str, Any]) -> None:
    """Pass ``?read_only=true`` as the duckdb.connect() argument it is.

    DuckDB has no setting of that name, so leaving it in the config would open
    (and create) the file for writing and then fail to apply the setting.
    """
    if "read_only" not in config:
        return
    value = config.pop("read_only")
    try:
        read_only = util.asbool(value)
    except (AttributeError, ValueError):
        raise ArgumentError(f"read_only must be true or false, got {value!r}") from None
    cparams.setdefault("read_only", read_only)


def _prepare_connection_params(
    cparams: Dict[str, Any],
) -> Tuple[Dict[str, Any], Optional[str]]:
    config = dict(cparams.get("config", {}))
    cparams["config"] = config
    config.update(cparams.pop("url_config", {}))
    for key, value in config.items():
        # Repeated URL query keys arrive as tuples. DuckDB takes lists.
        if isinstance(value, tuple):
            config[key] = list(value)
    for key in DIALECT_QUERY_KEYS:
        config.pop(key, None)
    _move_read_only(cparams, config)
    if cparams.get("database") in {None, ""}:
        cparams["database"] = ":memory:"
    _apply_motherduck_defaults(config, cparams.get("database"))
    cparams["database"] = move_path_query_to_database(cparams.get("database"), config)
    _normalize_motherduck_config(config)
    application_name = _pop_application_name(config)
    # With no settings to partition, avoid opening a throwaway database to
    # enumerate duckdb_settings() on the first connection.
    if not config:
        return {}, application_name
    if _looks_like_motherduck(cparams["database"]):
        core_keys = get_core_config()
    else:
        # Without the motherduck extension loaded, connect() rejects its
        # settings. SET them after preload_extensions instead, under the
        # setting names the extension registers.
        if "token" in config:
            config.setdefault("motherduck_token", config.pop("token"))
        config.pop("dbinstance_inactivity_ttl", None)
        core_keys = get_native_config()
    ext = {k: config.pop(k) for k in list(config) if needs_set(k, core_keys)}
    if ext:
        # connect() would lock the configuration before these are applied.
        for key in [k for k in config if k.lower() == "lock_configuration"]:
            ext[key] = config.pop(key)
    return ext, application_name


def _redacted_connect_error(exc: TypeError, cparams: Dict[str, Any]) -> TypeError:
    # pybind11 appends "Invoked with: kwargs: ..." to the message, which
    # echoes config values such as motherduck_token. Keep only the signature.
    message = str(exc).split("Invoked with", 1)[0].rstrip()
    return TypeError(
        f"{message}\nduckdb.connect() received the arguments "
        f"{sorted(cparams)} (values hidden). Pass DuckDB settings through "
        'connect_args={"config": {...}} or the URL query.'
    )
