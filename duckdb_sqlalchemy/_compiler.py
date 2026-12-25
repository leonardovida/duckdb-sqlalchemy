"""Statement compiler and the column types whose SQL or values differ from PostgreSQL."""

import datetime
import decimal
import json
import math
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)

from packaging.version import Version
from sqlalchemy import literal, util
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects.postgresql import INTERVAL
from sqlalchemy.dialects.postgresql.base import PGCompiler
from sqlalchemy.exc import CompileError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import visitors
from sqlalchemy.sql.dml import UpdateBase
from sqlalchemy.sql.elements import (
    BindParameter,
    Cast,
    ColumnClause,
    TableValuedColumn,
    _truncated_label,
)
from sqlalchemy.sql.functions import FunctionElement
from sqlalchemy.sql.selectable import CompoundSelect, Select, TableClause, TableSample

from ._supports import SQLALCHEMY_2, SQLALCHEMY_VERSION, duckdb_version, processors
from .datatypes import DuckDBInteger, UHugeInteger, VarInt, _process_decimal_bind


def _json_pointer(value: Any) -> str:
    parts = value if isinstance(value, (tuple, list)) else (value,)
    if not parts:
        return "$"
    if any(isinstance(part, int) and part < 0 for part in parts):
        return "$" + "".join(
            (f"[#{part}]" if part < 0 else f"[{part}]")
            if isinstance(part, int)
            else "." + json.dumps(str(part), ensure_ascii=False)
            for part in parts
        )
    return "/" + "/".join(
        str(part).replace("~", "~0").replace("/", "~1") for part in parts
    )


class DuckDBJSONIndex(sqltypes.JSON.JSONIndexType):
    def bind_processor(self, dialect: Any) -> Any:
        return _json_pointer

    def literal_processor(self, dialect: Any) -> Any:
        render = sqltypes.String().literal_processor(dialect)
        return lambda value: render(_json_pointer(value))


class DuckDBJSONPath(sqltypes.JSON.JSONPathType):
    def bind_processor(self, dialect: Any) -> Any:
        return _json_pointer

    def literal_processor(self, dialect: Any) -> Any:
        render = sqltypes.String().literal_processor(dialect)
        return lambda value: render(_json_pointer(value))


class _SampleNumber(sqltypes.TypeDecorator):
    """Render a numeric constant even when bindparam() has no declared type."""

    impl = sqltypes.Numeric
    cache_ok = True

    def process_literal_param(self, value: Any, dialect: Any) -> str:
        number = decimal.Decimal(str(value))
        if not number.is_finite():
            raise ValueError("Sampling requires a finite number")
        return str(number)


# DuckDB list functions for PostgreSQL's key tests on JSONB.
_JSON_KEY_FUNCTIONS = {
    "?": "list_contains",
    "?|": "list_has_any",
    "?&": "list_has_all",
}


# Table functions whose rows are plain values in DuckDB 2.0.
_SCALAR_TABLE_FUNCTIONS = frozenset({"unnest", "generate_series", "range"})


def _bind_keys(elements: Iterable[Any]) -> Set[str]:
    return {
        node.key
        for element in elements
        for node in visitors.iterate(element)
        if isinstance(node, BindParameter)
    }


class DuckDBCompiler(PGCompiler):
    def _statement_nodes(self) -> Iterator[Any]:
        # Shared subqueries can have many references. Walk each node at
        # most once, and stop at leaf columns and bind parameters.
        pending: List[Any] = [entry["selectable"] for entry in self.stack]
        seen: Set[int] = set()
        while pending:
            node = pending.pop()
            if id(node) in seen:
                continue
            seen.add(id(node))
            yield node
            if not isinstance(node, (ColumnClause, BindParameter, TableClause)):
                pending.extend(node.get_children())

    @util.memoized_property
    def _constant_binds(self) -> Set[str]:
        # A bind key can occur both in a filter and in a constant-only clause.
        # SQLAlchemy needs the same rendering mode at every occurrence, even
        # when the first use precedes a subquery's LIMIT or TABLESAMPLE.
        keys: Set[str] = set()
        for node in self._statement_nodes():
            if isinstance(node, TableSample):
                for arg in (*node._get_method().clauses, node.seed):
                    if isinstance(arg, BindParameter):
                        keys.add(arg.key)
            elif isinstance(node, (Select, CompoundSelect)):
                if (node._fetch_clause_options or {}).get("percent") and isinstance(
                    node._fetch_clause, BindParameter
                ):
                    keys.add(node._fetch_clause.key)
        return keys

    @util.memoized_property
    def _scalar_aliases(self) -> Set[str]:
        return {
            node.scalar_alias.name
            for node in self._statement_nodes()
            if isinstance(node, TableValuedColumn)
        }

    def visit_table_valued_alias(self, element: Any, **kw: Any) -> str:
        sql = super().visit_table_valued_alias(element, **kw)
        # FROM unnest(...) AS v makes v a STRUCT of the row before DuckDB 2.0,
        # so name its only column v as well.
        if (
            duckdb_version.major < 2
            and kw.get("asfrom")
            and not element._render_derived
            and getattr(element.element, "name", "").lower() in _SCALAR_TABLE_FUNCTIONS
            and element.name in self._scalar_aliases
        ):
            name = element.name
            if isinstance(name, _truncated_label):
                name = self._truncated_identifier("alias", name)
            sql += f"({self.preparer.quote(name)})"
        return sql

    @util.memoized_property
    def _returning_binds(self) -> Set[str]:
        # DuckDB cannot prepare a parameter in RETURNING, so inline its values.
        # SQLAlchemy cannot do that for executemany, which keeps DuckDB's error.
        if self.for_executemany:
            return set()
        statements = [
            entry["selectable"]
            for entry in self.stack
            if isinstance(entry["selectable"], UpdateBase)
        ]
        return _bind_keys(
            column for statement in statements for column in statement._returning
        )

    def returning_clause(self, stmt: Any, returning_cols: Any, **kw: Any) -> str:
        if not self.for_executemany:
            # The ORM passes columns that the statement itself does not have.
            self._returning_binds.update(_bind_keys(returning_cols))
        return super().returning_clause(stmt, returning_cols, **kw)

    def visit_bindparam(self, bindparam: Any, *args: Any, **kw: Any) -> str:
        if (
            self.stack
            and not bindparam._is_crud
            and bindparam.key in self._constant_binds
        ):
            bindparam = bindparam.render_literal_execute()
            if isinstance(bindparam.type, (sqltypes.NullType, sqltypes.Numeric)):
                bindparam.type = _SampleNumber()
        elif (
            self.stack
            and not bindparam._is_crud
            and bindparam.key in self._returning_binds
        ):
            bindparam = bindparam.render_literal_execute()
        return super().visit_bindparam(bindparam, *args, **kw)

    def _json_extract(self, binary: Any, **kw: Any) -> str:
        as_json = isinstance(binary.type, sqltypes.JSON)
        function = "json_extract" if as_json else "json_extract_string"
        expression = f"{function}({self.process(binary.left, **kw)}, {self.process(binary.right, **kw)})"
        if as_json:
            return expression
        target_type = self.dialect.type_compiler_instance.process(binary.type)
        return f"CAST({expression} AS {target_type})"

    def visit_json_getitem_op_binary(
        self, binary: Any, operator: Any, _cast_applied: bool = False, **kw: Any
    ) -> str:
        return self._json_extract(binary, **kw)

    def visit_json_path_getitem_op_binary(
        self, binary: Any, operator: Any, _cast_applied: bool = False, **kw: Any
    ) -> str:
        return self._json_extract(binary, **kw)

    def visit_custom_op_binary(self, element: Any, operator: Any, **kw: Any) -> str:
        if isinstance(element.left.type, sqltypes.JSON):
            if operator.opstring == "#>>":
                return (
                    f"json_extract_string({self.process(element.left, **kw)}, "
                    f"{self.process(element.right, **kw)})"
                )
            if operator.opstring in _JSON_KEY_FUNCTIONS:
                return self._json_has_keys(element, operator.opstring, **kw)
        return super().visit_custom_op_binary(element, operator, **kw)

    def _json_has_keys(self, element: Any, opstring: str, **kw: Any) -> str:
        """PostgreSQL's ``?``, ``?|`` and ``?&``, which DuckDB does not have.

        They look for strings among the keys of an object, the elements of an
        array or as the whole value. json_contains() also searches the levels
        below and is no replacement.
        """
        function = _JSON_KEY_FUNCTIONS[opstring]
        kw["eager_grouping"] = True

        # Render every use on its own: SQLAlchemy 1.4 has positional parameters.
        def document() -> str:
            return self.process(element.left, **kw)

        def strings() -> str:
            rendered = self.process(element.right, **kw)
            return rendered if opstring == "?" else f"CAST({rendered} AS VARCHAR[])"

        keys = f"{function}(json_keys({document()}), {strings()})"
        members = (
            f"list_append(json_extract({document()}, '$[*]'), "
            f"json_extract({document()}, '$'))"
        )
        json_strings = f"to_json({strings()})"
        if opstring != "?":
            json_strings = f"CAST({json_strings} AS JSON[])"
        return f"({keys} OR {function}({members}, {json_strings}))"

    # DuckDB's ``~`` operator is a full-string match (regexp_full_match) and it
    # has no ``~*``; regexp_matches() searches like PostgreSQL's ``~`` and takes
    # the flags as options.
    def _regexp_matches(self, binary: Any, **kw: Any) -> str:
        args = [self.process(binary.left, **kw), self.process(binary.right, **kw)]
        flags = binary.modifiers["flags"]
        if flags is not None:
            # SQLAlchemy before 2.0.18 passes the flags as a bound parameter
            value = flags.value if isinstance(flags, BindParameter) else flags
            args.append(self.render_literal_value(value, sqltypes.STRINGTYPE))
        return "regexp_matches(%s)" % ", ".join(args)

    def visit_regexp_match_op_binary(
        self, binary: Any, operator: Any, **kw: Any
    ) -> str:
        return self._regexp_matches(binary, **kw)

    def visit_not_regexp_match_op_binary(
        self, binary: Any, operator: Any, **kw: Any
    ) -> str:
        return "NOT %s" % self._regexp_matches(binary, **kw)

    def visit_bitwise_xor_op_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        # PostgreSQL's ``#`` is not a DuckDB operator, and ``^`` is power.
        return "xor(%s, %s)" % (
            self.process(binary.left, **kw),
            self.process(binary.right, **kw),
        )

    def _between_symmetric(self, binary: Any, **kw: Any) -> str:
        # DuckDB has no BETWEEN SYMMETRIC, which accepts its bounds in any order.
        # Each use is processed again, as positional parameters need one per use.
        low, high = binary.right.clauses
        sql = [
            self.process(element, **kw)
            for element in (binary.left, low, high, binary.left, high, low)
        ]
        return "(%s BETWEEN %s AND %s OR %s BETWEEN %s AND %s)" % tuple(sql)

    def visit_between_op_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        if binary.modifiers.get("symmetric", False):
            return self._between_symmetric(binary, **kw)
        return super().visit_between_op_binary(binary, operator, **kw)

    def visit_not_between_op_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        if binary.modifiers.get("symmetric", False):
            return "NOT " + self._between_symmetric(binary, **kw)
        return super().visit_not_between_op_binary(binary, operator, **kw)

    def for_update_clause(self, select: Any, **kw: Any) -> str:
        # DuckDB has no row locks: concurrent writes to the same rows fail
        # with a TransactionException instead. Like SQLite, ignore the clause.
        return ""

    def fetch_clause(self, select: Any, **kw: Any) -> str:
        options = select._fetch_clause_options
        if select._fetch_clause is None or not (
            options["percent"] or options["with_ties"]
        ):
            return super().fetch_clause(select, **kw)
        if options["with_ties"]:
            raise CompileError("DuckDB does not support FETCH ... WITH TIES")
        # DuckDB needs a constant percentage. Render it at execution time so
        # cached statements don't reuse the first value. OFFSET accepts binds.
        percent = self.process(select._fetch_clause, **dict(kw, literal_execute=True))
        text = f"\n LIMIT {percent} PERCENT"
        if select._offset_clause is not None:
            text += " OFFSET %s" % self.process(select._offset_clause, **kw)
        return text

    def visit_tablesample(
        self, tablesample: Any, asfrom: bool = False, **kw: Any
    ) -> str:
        # SQL's TABLESAMPLE SYSTEM(10) samples 10 percent, but DuckDB reads a
        # bare number as a row count, and it accepts only constants.
        method = tablesample._get_method()
        literal_kw = dict(kw, literal_execute=True)
        arguments = ", ".join(
            f"{self.process(argument, **literal_kw)} PERCENT"
            for argument in method.clauses
        )
        text = "%s TABLESAMPLE %s(%s)" % (
            self.visit_alias(tablesample, asfrom=True, **kw),
            method.name,
            arguments,
        )
        if tablesample.seed is not None:
            text += " REPEATABLE (%s)" % self.process(tablesample.seed, **literal_kw)
        return text

    def visit_truediv_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        if getattr(self.dialect, "exact_decimal_division", False):
            exact = self._exact_decimal_division(binary, **kw)
            if exact is not None:
                return exact
        if not SQLALCHEMY_2:
            # 1.4 renders the operator itself and has no method to call.
            return self._generate_generic_binary(binary, " / ", **kw)
        return super().visit_truediv_binary(binary, operator, **kw)

    def visit_floordiv_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        if not _divides_integers(binary):
            return super().visit_floordiv_binary(binary, operator, **kw)
        # FLOOR(a / b) divides in DOUBLE, which rounds beyond 2**53. DuckDB's
        # integer division is exact but truncates, so negative quotients with
        # a remainder are one too high. NULLIF: DuckDB 2.0 raises on `x // 0`.
        # Each use is processed again, as in _between_symmetric.
        left, right = binary.left, binary.right
        quotient, remainder = (
            f"{function}({self.process(left, **kw)}, "
            f"nullif({self.process(right, **kw)}, 0))"
            for function in ("divide", "mod")
        )
        return (
            f"({quotient} - CASE WHEN {remainder} <> 0 "
            f"AND (({self.process(left, **kw)}) < 0) <> "
            f"(({self.process(right, **kw)}) < 0) THEN 1 ELSE 0 END)"
        )

    def _exact_decimal_division(self, binary: Any, **kw: Any) -> Optional[str]:
        # DuckDB divides DECIMALs in DOUBLE. With declared precision and
        # scale on both sides, divide the unscaled HUGEINTs instead and round
        # half away from zero to R fractional digits, as DECIMAL(38, R).
        result = binary.type
        if not isinstance(result, sqltypes.Numeric) or isinstance(
            result, sqltypes.Float
        ):
            return None
        left = _exact_decimal_operand(binary.left)
        right = _exact_decimal_operand(binary.right)
        if left is None or right is None or left[2] and right[2]:
            return None
        (p1, s1, _), (_, s2, _) = left, right
        # The quotient has at most p1 - s1 + s2 integer digits. Keep at least
        # 16 fractional digits, otherwise fall back to DuckDB's DOUBLE.
        integer_digits = p1 - s1 + s2
        if integer_digits > 22:
            return None
        scale = min(max(s1, s2, 16), 38 - integer_digits)
        factor = 10 ** (scale + s2 - s1)

        # Each use is processed again, as in _between_symmetric.
        def numerator() -> str:
            unscaled = self._unscaled_decimal(binary.left, left, **kw)
            return f"({unscaled} * CAST({factor} AS HUGEINT))"

        def divisor() -> str:
            # NULLIF keeps division by zero NULL: DuckDB 2.0 raises on `x // 0`.
            unscaled = self._unscaled_decimal(binary.right, right, **kw)
            return f"nullif({unscaled}, 0)"

        def quotient() -> str:
            return f"({numerator()} // {divisor()})"

        rounded = (
            f"{quotient()} + CASE WHEN "
            f"abs(({numerator()} - {quotient()} * {divisor()})) "
            f">= (abs({divisor()}) + 1) >> 1 "
            f"THEN sign({numerator()}) * sign({divisor()}) ELSE 0 END"
        )
        unit = f"CAST('{decimal.Decimal(1).scaleb(-scale):f}' AS DECIMAL(38, {scale}))"
        return f"(CAST({rounded} AS DECIMAL(38, 0)) * {unit})"

    def _unscaled_decimal(
        self, element: Any, shape: Tuple[int, int, bool], **kw: Any
    ) -> str:
        precision, scale, _ = shape
        value = self.process(element, **kw)
        if not scale:
            return f"CAST({value} AS HUGEINT)"
        # DECIMAL(p, s) renders exactly s fractional digits, so dropping the
        # point yields the unscaled integer even when p + s exceeds 38.
        return (
            f"CAST(replace(CAST(CAST({value} AS DECIMAL({precision}, {scale})) "
            f"AS VARCHAR), '.', '') AS HUGEINT)"
        )


def _divides_integers(binary: Any) -> bool:
    for operand in (binary.left, binary.right):
        # DuckDB divides UHUGEINT and BIGNUM in DOUBLE.
        if operand.type._type_affinity is not sqltypes.Integer or isinstance(
            operand.type, (UHugeInteger, VarInt)
        ):
            return False
        # The exact form repeats its operands, which must not change in between.
        for element in visitors.iterate(operand):
            if isinstance(element, FunctionElement) and (
                str(getattr(element, "name", "")).lower()
                in ("next_value", "nextval", "random")
            ):
                return False
    return True


def _exact_decimal_operand(element: Any) -> Optional[Tuple[int, int, bool]]:
    """Return (precision, scale, is_integer) when the SQL type is declared.

    Only columns and casts of columns or bound values qualify: other
    expressions may have a different DuckDB type, or a volatile value that the
    exact rewrite would evaluate more than once.
    """
    if isinstance(element, Cast):
        if not isinstance(element.clause, (ColumnClause, BindParameter)):
            return None
    elif not isinstance(element, ColumnClause) or element.is_literal:
        return None
    type_ = element.type
    if isinstance(type_, sqltypes.Numeric):
        if (
            isinstance(type_, sqltypes.Float)
            or type_.precision is None
            or type_.scale is None
            or not 0 <= type_.scale <= type_.precision <= 38
        ):
            return None
        return type_.precision, type_.scale, False
    if isinstance(type_, DuckDBInteger):
        # unsigned, HUGEINT and VARINT ranges may not fit the quotient
        return None
    if isinstance(type_, sqltypes.SmallInteger):
        return 5, 0, True
    if isinstance(type_, sqltypes.BigInteger):
        return 19, 0, True
    if isinstance(type_, sqltypes.Integer):
        return 10, 0, True
    return None


class DuckDBNumeric(sqltypes.Numeric):
    """Numeric for a DBAPI that binds and returns ``Decimal`` natively.

    DECIMAL columns come back as exact ``Decimal`` values, but expressions
    SQLAlchemy types as Numeric (``avg()`` over a DECIMAL column, for example)
    may return DOUBLE or integer values, so only those are converted.
    """

    def bind_processor(self, dialect: Any) -> Any:
        return _process_decimal_bind

    def literal_processor(self, dialect: Any) -> Any:
        base = super().literal_processor(dialect)

        def process(value: Any) -> str:
            # DuckDB parses 1.5E-7 as DOUBLE. Plain notation keeps it DECIMAL.
            if isinstance(value, decimal.Decimal) and value.is_finite():
                return format(value, "f")
            return base(value)

        return process

    def _float_scale(self) -> int:
        # DECIMAL values never get here. A DOUBLE is mostly the result of `a / b`,
        # which SQLAlchemy gives the type of one operand. Its scale can be 0.
        if self.decimal_return_scale is not None:
            return self.decimal_return_scale
        return max(self.scale or 0, self._default_decimal_return_scale)

    def result_processor(self, dialect: Any, coltype: object) -> Any:
        if not self.asdecimal:
            return processors.to_float
        float_to_decimal = processors.to_decimal_processor_factory(
            decimal.Decimal,
            self._float_scale(),
        )

        def process(value: Any) -> Any:
            if isinstance(value, float):
                return float_to_decimal(value)
            if isinstance(value, int) and not isinstance(value, bool):
                return decimal.Decimal(value)
            return value

        return process


class DuckDBFloat(sqltypes.Float):
    def bind_processor(self, dialect: Any) -> Any:
        return _process_decimal_bind

    def literal_processor(self, dialect: Any) -> Any:
        base = super().literal_processor(dialect)

        def process(value: Any) -> str:
            # Bare nan and inf are column names in DuckDB.
            if isinstance(value, float) and not math.isfinite(value):
                return f"CAST('{value}' AS DOUBLE)"
            return base(value)

        return process


# An inlined value needs its type: DuckDB cannot tell '2024-01-02' from text, so
# a view would store VARCHAR and `timestamp - '...'` has no matching operator.
def _typed_literal(dialect: Any, render: Callable[[Any], str]) -> Callable[[Any], str]:
    quote = sqltypes.String().literal_processor(dialect)
    return lambda value: quote(value) if isinstance(value, str) else render(value)


class DuckDBDate(sqltypes.Date):
    def literal_processor(self, dialect: Any) -> Any:
        return _typed_literal(dialect, _date_literal)


class DuckDBDateTime(sqltypes.DateTime):
    def literal_processor(self, dialect: Any) -> Any:
        return _typed_literal(dialect, _datetime_literal)


class DuckDBTime(sqltypes.Time):
    def literal_processor(self, dialect: Any) -> Any:
        return _typed_literal(dialect, _time_literal)


class DuckDBInterval(INTERVAL):
    @classmethod
    def adapt_emulated_to_native(cls, interval: Any, **kw: Any) -> "DuckDBInterval":
        return cls(precision=interval.second_precision)

    def literal_processor(self, dialect: Any) -> Any:
        return _typed_literal(dialect, _interval_literal)


class DuckDBLargeBinary(sqltypes.LargeBinary):
    def literal_processor(self, dialect: Any) -> Any:
        return _binary_literal


if TYPE_CHECKING or SQLALCHEMY_2:

    class DuckDBUuid(sqltypes.Uuid[Any]):
        def literal_processor(self, dialect: Any) -> Any:
            base: Any = super().literal_processor(dialect)
            if not self.native_uuid:
                return base
            return lambda value: f"CAST({base(value)} AS UUID)"


def _date_literal(value: datetime.date) -> str:
    # A datetime in a DATE column is cut to its date.
    return f"DATE '{value.isoformat()[:10]}'"


def _datetime_literal(value: datetime.date) -> str:
    if not isinstance(value, datetime.datetime):
        return _date_literal(value)
    name = "TIMESTAMP" if value.utcoffset() is None else "TIMESTAMPTZ"
    return f"{name} '{value.isoformat(' ')}'"


def _time_literal(value: datetime.time) -> str:
    name = "TIME" if value.utcoffset() is None else "TIMETZ"
    return f"{name} '{value.isoformat()}'"


def _interval_literal(value: datetime.timedelta) -> str:
    # Days stay apart from the time, as in a bound timedelta.
    microseconds = value.seconds * 1_000_000 + value.microseconds
    return f"INTERVAL '{value.days} days {microseconds} microseconds'"


def _binary_literal(value: Any) -> str:
    # Hex escapes for every byte: DuckDB reads a backslash in text as an escape
    # when it casts to BLOB, and rejects bytes above 127.
    escaped = "".join(f"\\x{byte:02X}" for byte in bytes(value))
    return f"CAST('{escaped}' AS BLOB)"


class DuckDBNullType(sqltypes.NullType):
    def literal_processor(self, dialect: Any) -> Any:
        """Render the lists and mappings that table functions take as arguments."""

        def process(value: Any) -> str:
            if value is None:
                return "NULL"
            if isinstance(value, (list, tuple)):
                return f"[{', '.join(map(process, value))}]"
            if (
                isinstance(value, Mapping)
                and value
                and all(isinstance(key, str) for key in value)
            ):
                fields = (f"{process(key)}: {process(value[key])}" for key in value)
                return f"{{{', '.join(fields)}}}"
            type_ = literal(value).type.dialect_impl(dialect)
            render = type_.literal_processor(dialect)
            if render is None or isinstance(type_, sqltypes.NullType):
                raise CompileError(
                    f"Cannot render {value!r} as a literal. Give it a type, for "
                    "example with literal(value, type_)."
                )
            return render(value)

        return process

    def result_processor(self, dialect: Any, coltype: object) -> Any:
        if coltype == "JSON":
            return sqltypes.JSON().result_processor(dialect, coltype)
        else:
            return super().result_processor(dialect, coltype)


if SQLALCHEMY_VERSION >= Version("2.0.14"):
    from sqlalchemy import TryCast  # type: ignore[attr-defined]

    @compiles(TryCast, "duckdb")  # type: ignore[misc]
    def visit_try_cast(
        instance: TryCast,
        compiler: Any,
        **kw: Any,
    ) -> str:
        return "TRY_CAST({} AS {})".format(
            compiler.process(instance.clause, **kw),
            compiler.process(instance.typeclause, **kw),
        )
