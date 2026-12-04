"""
How each SQL dialect reads a location in FROM, as data.

The verification walk (`sql_data_guard.py`) only asks generic questions: is this FROM item a
location, and which locations does it read. The answers that depend on the dialect live here, one
`DialectLocations` per sqlglot dialect. They describe the SQL language of the dialect, not a
particular deployment of its engine: a service that runs DuckDB (or another engine) with fewer
readers or other storage is covered by the same entry, as a reader it does not have simply fails
there, and an approval still only covers the configured `resources`.

Two kinds of rules, with different defaults:

- rejection rules (`file_suffixes`: names the engine reads as a file): an unknown dialect
  (`None`) applies those of every dialect, so a query is never let through as a table because
  the dialect was not given;
- approval rules (`readers`): a dialect has only its own, and an unknown dialect none. A table
  function that is not a registered reader is never a location source and is rejected like any
  table function.

What is *not* registered matters as much: a reader whose input names other locations (for
example a table-format scanner that follows the file paths in its metadata, or one that takes a
location per partition), a reader of raw file content or of file metadata (statistics hold data
values), and file listing cannot be scoped to an approved location, so they stay blocked.
"""

from typing import FrozenSet, List, NamedTuple, Optional, Tuple

import sqlglot.expressions as expr

from .resource_locations import LocationError


class DialectLocations(NamedTuple):
    # table functions whose first argument is the location they read (a string, or a list)
    readers: FrozenSet[str] = frozenset()
    # options of those readers that are not allowed (side effects)
    denied_options: FrozenSet[str] = frozenset()
    # a FROM name with one of these suffixes is read as a (relative) file path
    file_suffixes: Tuple[str, ...] = ()


_DIALECTS = {
    "duckdb": DialectLocations(
        readers=frozenset(
            {
                "read_parquet",
                "parquet_scan",
                "read_csv",
                "read_csv_auto",
                "read_json",
                "read_json_auto",
                "read_ndjson",
                "read_ndjson_auto",
                "read_json_objects",
                "read_json_objects_auto",
                "read_ndjson_objects",
                "read_avro",
            }
        ),
        # store_rejects & co. write the rejected rows to a table
        denied_options=frozenset(
            {"store_rejects", "rejects_table", "rejects_scan", "rejects_limit"}
        ),
        # DuckDB replacement scans: `FROM 'x.csv'` reads the file
        file_suffixes=(
            ".csv",
            ".tsv",
            ".txt",
            ".parquet",
            ".json",
            ".jsonl",
            ".ndjson",
            ".gz",
            ".zst",
            ".xlsx",
        ),
    ),
}

_UNKNOWN_DIALECT = DialectLocations(
    file_suffixes=tuple(s for d in _DIALECTS.values() for s in d.file_suffixes),
)


def for_dialect(dialect: Optional[str]) -> DialectLocations:
    """The location rules of a dialect; for `None`, every rejection rule and no reader."""
    name = str(dialect or "").lower()
    if not name:
        return _UNKNOWN_DIALECT
    return _DIALECTS.get(name, DialectLocations())


def looks_like_location(name: str, rules: DialectLocations) -> bool:
    """True if a FROM name is read as a location: a path or URI, or a file name of the dialect."""
    return (
        "/" in name
        or "\\" in name
        or name.startswith("~")
        or name.lower().endswith(rules.file_suffixes)
    )


# what a constant reader option may contain (`header = true`, `columns = {'a': 'INT'}`, `x = [1]`)
_CONSTANT_NODES = (
    expr.Literal,
    expr.Boolean,
    expr.Null,
    expr.Array,
    expr.Struct,
    expr.PropertyEQ,
    expr.Identifier,
    expr.Neg,
    expr.Paren,
    expr.Tuple,
    expr.Alias,
)


def _is_constant(e: expr.Expression) -> bool:
    return all(isinstance(node, _CONSTANT_NODES) for node in e.walk())


def reader_locations(func: expr.Func, rules: DialectLocations) -> List[str]:
    """
    The locations a registered reader call reads: its first argument, a string literal or an
    array of string literals. The other arguments must be `name = <constant>` (or `:=`) options.
    Raises LocationError.
    """
    if isinstance(func, expr.Anonymous):
        positional = list(func.expressions)
    else:
        # sqlglot has typed nodes for some readers (ReadCSV, ReadParquet...), with the location
        # in `this` or in `expressions` depending on the release
        if any(v for k, v in func.args.items() if k not in ("this", "expressions")):
            raise LocationError("unsupported arguments")
        this = func.args.get("this")
        positional = ([this] if isinstance(this, expr.Expression) else []) + list(
            func.expressions
        )
    if not positional:
        raise LocationError("no location given")
    location, options = positional[0], positional[1:]
    for option in options:
        key = option.this if isinstance(option, (expr.EQ, expr.PropertyEQ)) else None
        if not (
            isinstance(key, (expr.Column, expr.Identifier, expr.Var))
            and not (isinstance(key, expr.Column) and key.table)
            and _is_constant(option.expression)
        ):
            raise LocationError("reader options must be `name = <constant>`")
        if key.name.lower() in rules.denied_options:
            raise LocationError(f"option {key.name} is not allowed")
    items = location.expressions if isinstance(location, expr.Array) else [location]
    if not items or not all(isinstance(i, expr.Literal) and i.is_string for i in items):
        raise LocationError("the location must be a string literal")
    return [i.name for i in items]
