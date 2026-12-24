"""
See https://duckdb.org/docs/sql/data_types/numeric for more information

Also
```sql
select * from duckdb_types where type_category = 'NUMERIC';
```
"""

import decimal
import typing
from typing import Any, Dict, Optional, Tuple, Type

import duckdb
from packaging.version import Version
from sqlalchemy import exc, literal, util
from sqlalchemy.dialects.postgresql import ARRAY as PGARRAY
from sqlalchemy.dialects.postgresql.base import PGTypeCompiler
from sqlalchemy.engine import Dialect
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import operators, sqltypes, type_api
from sqlalchemy.sql.base import SchemaEventTarget
from sqlalchemy.sql.compiler import IdentifierPreparer
from sqlalchemy.sql.elements import BindParameter, ColumnElement
from sqlalchemy.sql.type_api import TypeEngine
from sqlalchemy.types import BigInteger, Integer, SmallInteger, String

from ._supports import SQLALCHEMY_2
from ._supports import processors as sa_processors

# INTEGER	INT4, INT, SIGNED	-2147483648	2147483647
# SMALLINT	INT2, SHORT	-32768	32767
# BIGINT	INT8, LONG	-9223372036854775808	9223372036854775807
(BigInteger, SmallInteger)  # pure reexport

duckdb_version = duckdb.__version__
SQLA_DOUBLE = getattr(sqltypes, "DOUBLE", None)

IS_GT_1 = Version(duckdb_version) > Version("1.0.0")


_Decimal = decimal.Decimal


def _process_decimal_bind(value: Any, _decimal: type = _Decimal) -> Any:
    # DuckDB's binder drops a positive exponent (``Decimal("1E+5")`` binds as
    # ``1.00000``), so rewrite such values without an exponent first.
    if type(value) is int:
        return value
    # str() writes exactly these values with "E+" and is faster than as_tuple().
    if isinstance(value, _decimal) and "E+" in str(value):
        return _decimal(format(value, "f"))
    return value


def _ndarray_to_list(value: Any) -> Any:
    # Iterating an ndarray yields NumPy scalars the native binder rejects.
    to_list = getattr(value, "tolist", None)
    if getattr(value, "ndim", 0) > 0 and callable(to_list):
        return to_list()
    return value


class DuckDBInteger(Integer):
    cache_ok = True

    def bind_processor(self, dialect: Dialect) -> Any:
        # Decimal("1E+2") (what Decimal("100.00").normalize() returns) would
        # otherwise bind as 1.
        return _process_decimal_bind


class UInt64(DuckDBInteger):
    pass


class UInt32(DuckDBInteger):
    pass


class UInt16(DuckDBInteger):
    "AKA USMALLINT"


class UInt8(DuckDBInteger):
    pass


class UTinyInteger(DuckDBInteger):
    "AKA UInt1"

    name = "UTinyInt"
    # UTINYINT	-	0	255


class TinyInteger(DuckDBInteger):
    "AKA Int1"

    name = "TinyInt"
    # TINYINT	INT1	-128	127


class USmallInteger(DuckDBInteger):
    name = "usmallint"
    "AKA UInt2"
    # USMALLINT	-	0	65535
    min = 0
    max = 2**16 - 1


class UBigInteger(DuckDBInteger):
    name = "UBigInt"
    min = 0
    max = 18446744073709551615


class HugeInteger(DuckDBInteger):
    name = "HugeInt"
    # HUGEINT	 	-170141183460469231731687303715884105727*	170141183460469231731687303715884105727


class UHugeInteger(DuckDBInteger):
    name = "UHugeInt"


class UInteger(DuckDBInteger):
    # UINTEGER	-	0	4294967295
    pass


if IS_GT_1:

    class VarInt(DuckDBInteger):
        """Integer of any size, stored as BIGNUM (VARINT before DuckDB 1.4)."""

        def bind_processor(self, dialect: Dialect) -> Any:
            def process(value: Any) -> Any:
                # DuckDB binds integers of up to 128 bits.
                if type(value) is int and not -(2**127) <= value < 2**127:
                    return str(value)
                return _process_decimal_bind(value)

            return process

        def result_processor(self, dialect: Dialect, coltype: object) -> Any:
            # DuckDB returns BIGNUM values as strings.
            return lambda value: None if value is None else int(value)

        def literal_processor(self, dialect: Dialect) -> Any:
            def process(value: Any) -> str:
                number = int(value)
                if -(2**127) <= number < 2**127:
                    return str(number)
                # DuckDB reads longer numbers as DOUBLE.
                return f"CAST('{number}' AS VARINT)"

            return process


def compile_uint(element: Integer, compiler: PGTypeCompiler, **kw: Any) -> str:
    return getattr(element, "name", type(element).__name__)


types = [
    subclass
    for subclass in DuckDBInteger.__subclasses__()
    if subclass.__module__ == UInt64.__module__
]
assert types


TV = typing.Union[Type[TypeEngine], TypeEngine]
FieldCollection = typing.Union[
    typing.Mapping[str, TV],
    typing.Iterable[Tuple[str, TV]],
]
NormalizedFields = Optional[Tuple[Tuple[str, TypeEngine], ...]]
# SQLAlchemy 2.1 warns about indexable types that declare no operator classes.
_OperatorClass: Any = getattr(operators, "OperatorClass", None)
_KEYED_OPERATORS: Any = (
    None
    if _OperatorClass is None
    else _OperatorClass.BASE | _OperatorClass.COMPARISON | _OperatorClass.INDEXABLE
)
_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


def _normalize_fields(
    fields: Optional[FieldCollection],
) -> NormalizedFields:
    if fields is None:
        return None
    if isinstance(fields, dict):
        items = typing.cast(typing.Iterable[Tuple[str, TV]], fields.items())
    else:
        items = fields
    normalized: list[Tuple[str, TypeEngine]] = []
    for key, value in items:
        normalized.append(
            (str(key), typing.cast(TypeEngine, type_api.to_instance(value)))
        )
    return tuple(normalized)


def _normalize_fields_cache_key(
    fields: NormalizedFields,
) -> Optional[Tuple[Tuple[str, Any], ...]]:
    if fields is None:
        return None
    return tuple(
        (key, value._static_cache_key if isinstance(value, TypeEngine) else value)
        for key, value in fields
    )


class _MemberSchemaEvents(SchemaEventTarget):
    """Attach member types such as a named ``Enum`` to the column, as ARRAY does.

    ``create_all`` then emits ``CREATE TYPE`` for an ENUM used inside a STRUCT,
    MAP, UNION or fixed-size ARRAY before the table that refers to it by name.
    """

    def _member_types(self) -> typing.Iterable[TypeEngine]:
        raise NotImplementedError

    def _set_parent(self, parent: Any, outer: bool = False, **kw: Any) -> None:
        if outer:
            return
        for member in self._member_types():
            if isinstance(member, SchemaEventTarget):
                member._set_parent(parent, **kw)

    def _set_parent_with_dispatch(self, parent: Any, **kw: Any) -> None:
        super()._set_parent_with_dispatch(parent, outer=True)
        for member in self._member_types():
            if isinstance(member, SchemaEventTarget):
                member._set_parent_with_dispatch(parent)


class _FieldsType(_MemberSchemaEvents, TypeEngine):
    cache_ok = True
    fields: Optional[FieldCollection]
    _fields: NormalizedFields

    def __init__(self, fields: Optional[FieldCollection] = None):
        self.fields = fields
        self._fields = _normalize_fields(fields)
        self._fields_cache_key = _normalize_fields_cache_key(self._fields)

    def _member_types(self) -> typing.Iterable[TypeEngine]:
        return [member for _, member in self._fields or ()]

    @util.memoized_property
    def _static_cache_key(self):  # type: ignore[override]
        if self._fields_cache_key is None:
            return (self.__class__,)
        return (self.__class__, ("fields", self._fields_cache_key))


class Struct(sqltypes.Indexable, _FieldsType):
    """
    Represents a STRUCT type in DuckDB

    ```python
    from duckdb_sqlalchemy.datatypes import Struct
    from sqlalchemy import Table, Column, String

    Table(
        'hello',
        Column('name', Struct({'first': String, 'last': String})
    )
    ```

    ``column["first"]`` reads one field as its declared type, so the field's
    result processor applies.

    :param fields: only optional due to limitations with how much type information DuckDB returns to us in the description field
    """

    __visit_name__ = "struct"

    class Comparator(sqltypes.Indexable.Comparator):
        def _setup_getitem(self, index: Any) -> Any:
            if not isinstance(index, str):
                raise TypeError(f"STRUCT fields are named by strings, got {index!r}")
            # DuckDB matches STRUCT field names case-insensitively for ASCII.
            wanted = index.translate(_ASCII_LOWER)
            member = next(
                (
                    member
                    for name, member in typing.cast(Struct, self.type)._fields or ()
                    if name.translate(_ASCII_LOWER) == wanted
                ),
                sqltypes.NULLTYPE,
            )
            return operators.getitem, literal(index, String()), member

    comparator_factory = Comparator
    if _KEYED_OPERATORS is not None:
        operator_classes = _KEYED_OPERATORS

    def bind_processor(self, dialect: Dialect) -> Any:
        processors = {}
        for name, member in self._fields or ():
            implementation = member.dialect_impl(dialect)
            standard_array = (
                isinstance(implementation, sqltypes.ARRAY)
                and type(implementation).bind_processor
                in (PGARRAY.bind_processor, DuckDBArray.bind_processor)
            ) or (
                isinstance(implementation, FixedArray)
                and type(implementation).bind_processor is FixedArray.bind_processor
            )
            if (
                standard_array
                and implementation.item_type.dialect_impl(dialect).bind_processor(
                    dialect
                )
                is None
            ):
                # ARRAY's no-op item conversion still turns ndarrays into
                # lists of NumPy scalars the native binder cannot accept.
                # Keep DuckDB's ndarray binding when no item hook is needed.
                continue
            processor = implementation.bind_processor(dialect)
            if processor is not None:
                if standard_array:

                    def process_array(value: Any, convert: Any = processor) -> Any:
                        # Standard array processors iterate ndarrays into NumPy
                        # scalars. Convert to native Python values before item
                        # hooks, while custom array hooks keep their own input.
                        return convert(_ndarray_to_list(value))

                    processor = process_array
                processors[name.translate(_ASCII_LOWER)] = processor
        if not processors:
            return None

        def process(value: Any) -> Any:
            if not isinstance(value, typing.Mapping):
                return value
            # DuckDB matches STRUCT fields case-insensitively for ASCII only.
            # Keep input names and unprocessed fields for the native binder.
            return {
                name: (
                    processor(item)
                    if (processor := processors.get(str(name).translate(_ASCII_LOWER)))
                    is not None
                    else item
                )
                for name, item in value.items()
            }

        return process

    def result_processor(self, dialect: Dialect, coltype: object) -> Any:
        processors = {
            name.translate(_ASCII_LOWER): processor
            for name, member in self._fields or ()
            if (
                processor := member.dialect_impl(dialect).result_processor(
                    dialect, None
                )
            )
            is not None
        }
        if not processors:
            return None

        def process(value: Any) -> Any:
            if value is None:
                return None
            return {
                name: processor(item)
                if (processor := processors.get(str(name).translate(_ASCII_LOWER)))
                is not None
                else item
                for name, item in value.items()
            }

        return process


class Map(sqltypes.Indexable, _MemberSchemaEvents, TypeEngine):
    """
    Represents a MAP type in DuckDB

    ```python
    from duckdb_sqlalchemy.datatypes import Map
    from sqlalchemy import Table, Column, String

    Table(
        'hello',
        Column('name', Map(String, String)
    )
    ```
    """

    __visit_name__ = "map"
    cache_ok = True

    class Comparator(sqltypes.Indexable.Comparator):
        def _setup_getitem(self, index: Any) -> Any:
            # DuckDB 1.3+ returns the value, or NULL for a missing key.
            map_type = typing.cast(Map, self.type)
            if isinstance(index, ColumnElement):
                if isinstance(index, BindParameter) and isinstance(
                    index.type, sqltypes.NullType
                ):
                    key: Any = index._clone()
                    key.type = map_type.key_type
                else:
                    key = index
            else:
                key = literal(index, map_type.key_type)
            return operators.getitem, key, map_type.value_type

    comparator_factory = Comparator
    if _KEYED_OPERATORS is not None:
        operator_classes = _KEYED_OPERATORS
    key_type: TypeEngine
    value_type: TypeEngine

    def __init__(self, key_type: TV, value_type: TV):
        self.key_type = type_api.to_instance(key_type)
        self.value_type = type_api.to_instance(value_type)

    def _member_types(self) -> typing.Iterable[TypeEngine]:
        return (self.key_type, self.value_type)

    def bind_processor(self, dialect: Dialect) -> Any:
        key_impl = self.key_type.dialect_impl(dialect)
        key_processor = key_impl.bind_processor(dialect)
        value_processor = self.value_type.dialect_impl(dialect).bind_processor(dialect)
        # LIST, STRUCT and MAP keys are unhashable in Python, so such maps are
        # fetched, and may be written back, as {"key": [...], "value": [...]}.
        pair_shaped = isinstance(
            key_impl, (sqltypes.ARRAY, FixedArray, _FieldsType, Map)
        )

        def _bind(value: Any) -> Any:
            if value is None:
                return None
            if pair_shaped and value.keys() == {"key", "value"}:
                keys, items = value["key"], value["value"]
            else:
                keys, items = value, value.values()
            return {
                "key": [
                    key_processor(key) if key_processor is not None else key
                    for key in keys
                ],
                "value": [
                    value_processor(item) if value_processor is not None else item
                    for item in items
                ],
            }

        return _bind

    def result_processor(self, dialect: Dialect, coltype: object) -> Any:
        key_impl = self.key_type.dialect_impl(dialect)
        key_processor = key_impl.result_processor(dialect, None)
        value_processor = self.value_type.dialect_impl(dialect).result_processor(
            dialect, None
        )
        if IS_GT_1 and key_processor is None and value_processor is None:
            return None
        if isinstance(key_impl, (sqltypes.ARRAY, FixedArray, _FieldsType, Map)):
            # Python dicts cannot have LIST, STRUCT or MAP keys, so DuckDB
            # returns {"key": [...], "value": [...]}. Keep that shape.
            def _convert_pairs(value: Any) -> Optional[Dict[str, Any]]:
                if value is None:
                    return None
                return {
                    "key": [
                        key_processor(key) if key_processor is not None else key
                        for key in value["key"]
                    ],
                    "value": [
                        value_processor(item) if value_processor is not None else item
                        for item in value["value"]
                    ],
                }

            return _convert_pairs

        def _convert(value: Any) -> Optional[Dict[Any, Any]]:
            if value is None:
                return None
            items = value.items() if IS_GT_1 else zip(value["key"], value["value"])
            return {
                (key_processor(key) if key_processor is not None else key): (
                    value_processor(item) if value_processor is not None else item
                )
                for key, item in items
            }

        return _convert


class FixedArray(_MemberSchemaEvents, sqltypes.Indexable, TypeEngine):
    """DuckDB ARRAY with an enforced size, unlike a variable-length LIST."""

    cache_ok = True
    comparator_factory = sqltypes.ARRAY.Comparator
    if hasattr(sqltypes.ARRAY, "operator_classes"):
        operator_classes = getattr(sqltypes.ARRAY, "operator_classes")
    dimensions = 1
    zero_indexes = False

    def __init__(self, item_type: TV, size: int):
        if isinstance(size, bool) or not isinstance(size, int) or size <= 0:
            raise ValueError("FixedArray size must be a positive integer")
        self.item_type = type_api.to_instance(item_type)
        self.size = size

    def _member_types(self) -> typing.Iterable[TypeEngine]:
        return (self.item_type,)

    def bind_processor(self, dialect: Dialect) -> Any:
        processor = self.item_type.dialect_impl(dialect).bind_processor(dialect)
        if processor is None:
            return None
        return lambda value: (
            None
            if value is None
            else [processor(item) for item in _ndarray_to_list(value)]
        )

    def result_processor(self, dialect: Dialect, coltype: object) -> Any:
        processor = self.item_type.dialect_impl(dialect).result_processor(dialect, None)
        if processor is None:
            # DuckDB returns a tuple. Copy it into a list without visiting
            # each item in Python, which matters for wide vectors.
            return lambda value: None if value is None else list(value)
        if processor is sa_processors.to_float:
            # SQLAlchemy converts Float items with float(), which changes
            # nothing for the floats DuckDB returns for FLOAT and DOUBLE
            # arrays. Items share one SQL type, so the first one tells.
            def process_floats(value: Any) -> Any:
                if value is None:
                    return None
                if value and type(value[0]) is float:
                    return list(value)
                return [processor(item) for item in value]

            return process_floats
        return lambda value: (
            None if value is None else [processor(item) for item in value]
        )


class Union(_FieldsType):
    """
    Represents a UNION type in DuckDB

    ```python
    from duckdb_sqlalchemy.datatypes import Union
    from sqlalchemy import Table, Column, String

    Table(
        'hello',
        Column('name', Union({"name": String, "age": String})
    )
    ```
    """

    __visit_name__ = "union"
    fields: FieldCollection

    def __init__(self, fields: FieldCollection):
        super().__init__(fields)

    def bind_processor(self, dialect: Dialect) -> Any:
        return _process_decimal_bind


class DuckDBArray(PGARRAY):
    """LIST type that binds NumPy arrays as native Python lists."""

    cache_ok = True
    if not SQLALCHEMY_2:
        # The 1.4 PostgreSQL ARRAY bind_expression returns its input unchanged.
        # Restore the base hook so this no-op does not disable bulk registration.
        bind_expression = TypeEngine.bind_expression

    def __init__(self, item_type: TV, *args: Any, **kwargs: Any) -> None:
        super().__init__(typing.cast(Any, item_type), *args, **kwargs)
        if self.dimensions is None and isinstance(self.item_type, FixedArray):
            # Without a number of dimensions SQLAlchemy looks for the items
            # below every nested list, which would enter the fixed-size arrays.
            self.dimensions = 1

    def bind_processor(self, dialect: Dialect) -> Any:
        processor = super().bind_processor(dialect)
        if processor is None:
            return None
        return lambda value: processor(_ndarray_to_list(value))


class TimestampS(sqltypes.TIMESTAMP):
    """DuckDB TIMESTAMP_S, which cuts values to whole seconds."""

    cache_ok = True


class TimestampMs(sqltypes.TIMESTAMP):
    """DuckDB TIMESTAMP_MS, which cuts values to milliseconds."""

    cache_ok = True


class TimestampNs(sqltypes.TIMESTAMP):
    """DuckDB TIMESTAMP_NS. Python datetimes hold microseconds at most."""

    cache_ok = True


class TimestampTzNs(sqltypes.TIMESTAMP):
    """DuckDB TIMESTAMPTZ_NS (DuckDB 2.0+). Python datetimes hold microseconds
    at most."""

    cache_ok = True

    def __init__(self) -> None:
        super().__init__(timezone=True)


class TimeNs(sqltypes.TIME):
    """DuckDB TIME_NS. Python times hold microseconds at most."""

    cache_ok = True


class Variant(TypeEngine):
    """Represents the DuckDB VARIANT type."""

    __visit_name__ = "variant"
    cache_ok = True


class Geometry(TypeEngine):
    """Represents the DuckDB GEOMETRY type.

    ``crs`` is the coordinate reference system, for example ``"OGC:CRS84"``.
    """

    __visit_name__ = "geometry"
    cache_ok = True

    def __init__(self, crs: Optional[str] = None) -> None:
        self.crs = crs


class Geography(TypeEngine):
    """Represents the GEOGRAPHY type of DuckDB 2.1 and later."""

    __visit_name__ = "geography"
    cache_ok = True


ISCHEMA_NAMES: Dict[str, Any] = {
    "bignum": VarInt if IS_GT_1 else sqltypes.Numeric,
    "hugeint": HugeInteger,
    "uhugeint": UHugeInteger,
    "tinyint": TinyInteger,
    "utinyint": UTinyInteger,
    "int8": BigInteger,
    "int4": Integer,
    "int2": SmallInteger,
    "timetz": sqltypes.TIME,
    "timestamptz": sqltypes.TIMESTAMP,
    # DuckDB reports 4-byte floats as FLOAT. REAL keeps them 4 bytes when a
    # reflected table is created again (generic FLOAT compiles to DOUBLE).
    "float": sqltypes.REAL,
    "float4": sqltypes.REAL,
    "real": sqltypes.REAL,
    "float8": SQLA_DOUBLE or sqltypes.FLOAT,
    "double": SQLA_DOUBLE or sqltypes.FLOAT,
    "usmallint": USmallInteger,
    "uinteger": UInteger,
    "ubigint": UBigInteger,
    "timestamp_s": TimestampS,
    "timestamp_ms": TimestampMs,
    "timestamp_ns": TimestampNs,
    "timestamptz_ns": TimestampTzNs,
    "time_ns": TimeNs,
    "enum": sqltypes.Enum,
    "bool": sqltypes.BOOLEAN,
    "variant": Variant,
    "geometry": Geometry,
    "geography": Geography,
    "varchar": String,
}
if IS_GT_1:
    ISCHEMA_NAMES["varint"] = VarInt


def register_extension_types() -> None:
    for subclass in types:
        compiles(subclass, "duckdb")(compile_uint)


@compiles(Struct, "duckdb")  # type: ignore[misc]
def visit_struct(
    instance: Struct,
    compiler: PGTypeCompiler,
    **kw: Any,
) -> str:
    return "STRUCT" + struct_or_union(instance, compiler, **kw)


@compiles(Union, "duckdb")  # type: ignore[misc]
def visit_union(
    instance: Union,
    compiler: PGTypeCompiler,
    **kw: Any,
) -> str:
    return "UNION" + struct_or_union(instance, compiler, **kw)


@compiles(TimestampS, "duckdb")  # type: ignore[misc]
def visit_timestamp_s(instance: TimestampS, compiler: PGTypeCompiler, **kw: Any) -> str:
    return "TIMESTAMP_S"


@compiles(TimestampMs, "duckdb")  # type: ignore[misc]
def visit_timestamp_ms(
    instance: TimestampMs, compiler: PGTypeCompiler, **kw: Any
) -> str:
    return "TIMESTAMP_MS"


@compiles(TimestampNs, "duckdb")  # type: ignore[misc]
def visit_timestamp_ns(
    instance: TimestampNs, compiler: PGTypeCompiler, **kw: Any
) -> str:
    return "TIMESTAMP_NS"


@compiles(TimestampTzNs, "duckdb")  # type: ignore[misc]
def visit_timestamptz_ns(
    instance: TimestampTzNs, compiler: PGTypeCompiler, **kw: Any
) -> str:
    return "TIMESTAMPTZ_NS"


@compiles(TimeNs, "duckdb")  # type: ignore[misc]
def visit_time_ns(instance: TimeNs, compiler: PGTypeCompiler, **kw: Any) -> str:
    return "TIME_NS"


@compiles(Variant, "duckdb")  # type: ignore[misc]
def visit_variant(
    instance: Variant,
    compiler: PGTypeCompiler,
    **kw: Any,
) -> str:
    return "VARIANT"


@compiles(Geometry, "duckdb")  # type: ignore[misc]
def visit_geometry(
    instance: Geometry,
    compiler: PGTypeCompiler,
    **kw: Any,
) -> str:
    if instance.crs is None:
        return "GEOMETRY"
    render = sqltypes.String().literal_processor(compiler.dialect)
    assert render is not None
    return f"GEOMETRY({render(instance.crs)})"


@compiles(Geography, "duckdb")  # type: ignore[misc]
def visit_geography(
    instance: Geography,
    compiler: PGTypeCompiler,
    **kw: Any,
) -> str:
    return "GEOGRAPHY"


def struct_or_union(
    instance: typing.Union[Union, Struct],
    compiler: PGTypeCompiler,
    identifier_preparer: Optional[IdentifierPreparer] = None,
    **kw: Any,
) -> str:
    fields = instance._fields
    if fields is None:
        raise exc.CompileError(f"DuckDB {repr(instance)} type requires fields")
    if identifier_preparer is None:
        identifier_preparer = compiler.dialect.identifier_preparer
    return _render_struct_or_union_fields(fields, compiler, identifier_preparer, **kw)


def process_type(
    value: typing.Union[TypeEngine, Type[TypeEngine]],
    compiler: PGTypeCompiler,
    **kw: Any,
) -> str:
    return compiler.process(type_api.to_instance(value), **kw)


def _render_struct_or_union_fields(
    fields: Tuple[Tuple[str, TypeEngine], ...],
    compiler: PGTypeCompiler,
    identifier_preparer: IdentifierPreparer,
    **kw: Any,
) -> str:
    rendered_fields = (
        "{} {}".format(
            identifier_preparer.quote_identifier(key),
            process_type(
                value, compiler, identifier_preparer=identifier_preparer, **kw
            ),
        )
        for key, value in fields
    )
    return "({})".format(", ".join(rendered_fields))


@compiles(Map, "duckdb")  # type: ignore[misc]
def visit_map(instance: Map, compiler: PGTypeCompiler, **kw: Any) -> str:
    return "MAP({}, {})".format(
        process_type(instance.key_type, compiler, **kw),
        process_type(instance.value_type, compiler, **kw),
    )


@compiles(FixedArray, "duckdb")  # type: ignore[misc]
def visit_fixed_array(instance: FixedArray, compiler: PGTypeCompiler, **kw: Any) -> str:
    return f"{process_type(instance.item_type, compiler, **kw)}[{instance.size}]"
