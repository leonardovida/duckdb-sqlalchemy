import warnings
from os import PathLike, fspath
from pathlib import PurePath
from typing import Any, Mapping, Optional, Union

from sqlalchemy.engine import URL as SAURL

from ._query import merge_query_mappings

__all__ = ["URL", "make_url"]


def database_from_path(path: Union[str, "PathLike[str]"]) -> str:
    """Return the database part of a URL, with forward slashes on Windows."""
    return path.as_posix() if isinstance(path, PurePath) else fspath(path)


def URL(
    *,
    database: Union[str, "PathLike[str]"] = ":memory:",
    query: Optional[Mapping[str, Any]] = None,
    **kwargs: Any,
) -> SAURL:
    """Build a ``duckdb://`` URL without quoting it by hand.

    ``database`` is ``":memory:"``, a file name or :class:`pathlib.Path`, or a
    MotherDuck name such as ``"md:my_db"``. Other keyword arguments become URL
    query parameters, which hold DuckDB settings::

        create_engine(URL(database=Path("data") / "shop.duckdb", threads=4))
        create_engine(URL(database="shop.duckdb", read_only=True))

    For MotherDuck options, :func:`~duckdb_sqlalchemy.MotherDuckURL` also
    validates the database name.
    """

    query_dict = merge_query_mappings(query, kwargs)

    return SAURL.create(
        "duckdb", database=database_from_path(database), query=query_dict
    )


def make_url(
    *,
    database: Union[str, "PathLike[str]"] = ":memory:",
    query: Optional[Mapping[str, Any]] = None,
    **kwargs: Any,
) -> SAURL:
    """
    Deprecated alias of :func:`URL`.

    It shadows ``sqlalchemy.engine.make_url`` with an incompatible signature.
    Use ``duckdb_sqlalchemy.URL`` to build URLs, or ``sqlalchemy.engine.make_url``
    to parse URL strings.
    """

    warnings.warn(
        "`duckdb_sqlalchemy.make_url` is deprecated; use `duckdb_sqlalchemy.URL` "
        "to build URLs, or `sqlalchemy.engine.make_url` to parse URL strings.",
        DeprecationWarning,
        stacklevel=2,
    )
    return URL(database=database, query=query, **kwargs)
