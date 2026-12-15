"""SQLAlchemy 1.4 compatibility for Superset 6. Never imported on 2.x."""

from enum import Flag, auto
from functools import wraps
from inspect import unwrap
from typing import Any, Callable

from sqlalchemy.engine import reflection

# The 1.4 decorator generates Python source from the signature, including
# annotations it cannot render. Keep SQLAlchemy's cache keys and behavior
# but call its implementation without regenerating the method signature.
_reflection_cache = unwrap(reflection.cache)


def cache(method: Callable[..., Any]) -> Callable[..., Any]:
    @wraps(method)
    def cached(self: Any, connection: Any, *args: Any, **kw: Any) -> Any:
        return _reflection_cache(method, self, connection, *args, **kw)

    return cached


# Our single-object lookups share the multi-reflection implementation on
# both versions. SQLAlchemy 1.4 has no multi-reflection enums or defaults.
class ObjectKind(Flag):
    TABLE = auto()
    VIEW = auto()
    ANY = TABLE | VIEW


class ObjectScope(Flag):
    DEFAULT = auto()
    TEMPORARY = auto()
    ANY = DEFAULT | TEMPORARY


class ReflectionDefaults:
    foreign_keys = indexes = unique_constraints = check_constraints = list

    @staticmethod
    def pk_constraint() -> dict[str, Any]:
        return {"name": None, "constrained_columns": []}
