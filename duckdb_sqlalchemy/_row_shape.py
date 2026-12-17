from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from itertools import chain
from typing import Any, Optional, Tuple, Union, cast


def rows_use_mapping_shape(rows: Sequence[Any]) -> bool:
    return bool(rows) and isinstance(rows[0], Mapping)


def infer_mapping_column_keys(rows: Sequence[Any]) -> Optional[list[str]]:
    if not rows_use_mapping_shape(rows):
        return None
    return [str(key) for key in cast(Mapping[str, Any], rows[0]).keys()]


def _mapping_rows(
    rows: Iterable[Union[Mapping[str, Any], Sequence[Any]]],
    columns: Sequence[str],
    strict: bool,
) -> Iterable[Sequence[Any]]:
    for index, row in enumerate(rows):
        if type(row) is not dict and not isinstance(row, Mapping):
            raise TypeError(
                f"copy_from_rows row {index} must be a mapping like the first row"
            )
        if strict:
            for column in columns:
                if column not in row:
                    raise ValueError(f"mapping row {index} is missing key {column!r}")
        yield [row.get(column) for column in columns]


def _positional_rows(
    rows: Iterable[Sequence[Any]],
) -> Iterable[Sequence[Any]]:
    for index, row in enumerate(rows):
        # A mapping here would silently write its keys instead of its values.
        if type(row) not in (tuple, list) and (
            isinstance(row, (str, bytes, bytearray, memoryview, Mapping))
            or not isinstance(row, Iterable)
        ):
            raise TypeError(
                f"copy_from_rows row {index} must be a sequence of values. "
                "Wrap a single value in a one-element tuple."
            )
        yield row


def rows_as_sequences(
    first: Union[Mapping[str, Any], Sequence[Any]],
    rows: Iterable[Union[Mapping[str, Any], Sequence[Any]]],
    columns: Optional[Sequence[str]],
    *,
    strict: bool = False,
) -> Tuple[Iterable[Sequence[Any]], Optional[Sequence[str]]]:
    all_rows = chain((first,), rows)
    if isinstance(first, Mapping):
        if columns is None:
            columns = list(first)
            if not columns:
                raise ValueError(
                    "copy_from_rows cannot infer columns from empty mapping row 0. "
                    "Pass columns explicitly for sparse mappings."
                )
            if not all(isinstance(key, str) for key in columns):
                raise TypeError(
                    "copy_from_rows requires string column names in mapping row 0"
                )
        elif not columns:
            raise ValueError("copy_from_rows requires non-empty columns for mappings")
        return _mapping_rows(all_rows, columns, strict), columns
    return _positional_rows(cast(Iterable[Sequence[Any]], all_rows)), columns
