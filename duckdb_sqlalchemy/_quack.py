"""Check a ``duckdb+quack://`` URL and split it into the parts the dialect needs.

``QuackDialect.create_connect_args`` (in ``__init__.py``) calls
``validate_quack_url`` and then ``get_quack_url_parts``, and ``QuackDialect.connect`` builds the ``ATTACH`` and
``CONNECT`` statements from the result.
"""

import re
from typing import Dict, NamedTuple

from sqlalchemy.engine.url import URL as SAURL
from sqlalchemy.exc import ArgumentError

from .motherduck import DIALECT_QUERY_KEYS

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class QuackUrlParts(NamedTuple):
    """Pieces of a ``duckdb+quack://`` URL."""

    host: str
    port: int
    attach_options: Dict[str, str]


def _attach_query(url: SAURL) -> Dict[str, object]:
    """URL query parameters, minus the dialect's own (``pool``, ...)."""
    return {k: v for k, v in url.query.items() if k not in DIALECT_QUERY_KEYS}


def validate_quack_url(url: SAURL) -> None:
    """
    Check a ``duckdb+quack://:token@host:port`` URL.

    Host, port and the token (in the password slot) are required. The token
    may not also be given as a query parameter. Every other query parameter
    must be a plain identifier given once, since it becomes an ATTACH option.
    """
    if url.username:
        raise ArgumentError(
            "Quack URLs do not take a username; put the token after the colon, "
            "for example duckdb+quack://:token@host:port"
        )
    missing = [
        name
        for name, value in (
            ("host", url.host),
            ("port", url.port),
            ("token", url.password),
        )
        if not value
    ]
    if missing:
        raise ArgumentError(
            f"Quack URLs require a {', '.join(missing)}, for example "
            "duckdb+quack://:token@host:port"
        )

    for name, value in _attach_query(url).items():
        if name.lower() == "token":
            raise ArgumentError(
                "Give the Quack token as the URL password "
                "(duckdb+quack://:token@host:port), not as a query parameter"
            )
        if not _IDENTIFIER_RE.match(name):
            raise ArgumentError(f"Invalid Quack ATTACH option name: {name!r}")
        if not isinstance(value, str):
            raise ArgumentError(f"Quack ATTACH option {name!r} is given more than once")


def get_quack_url_parts(url: SAURL) -> QuackUrlParts:
    """
    Split a URL that passed ``validate_quack_url`` into host, port and ATTACH
    options. The token becomes the ``TOKEN`` option.
    """
    attach_options = {name: str(value) for name, value in _attach_query(url).items()}
    attach_options["token"] = str(url.password)
    return QuackUrlParts(
        host=str(url.host),
        port=int(url.port),  # type: ignore[arg-type]
        attach_options=attach_options,
    )
