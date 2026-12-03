from typing import Generator, List, Optional, Type

import sqlglot.expressions as expr


def split_to_expressions(
    exp: expr.Expression, exp_type: Type[expr.Expression]
) -> Generator[expr.Expression, None, None]:
    if isinstance(exp, exp_type):
        yield from exp.flatten()
    else:
        yield exp


def find_direct(exp: expr.Expression, exp_type: Type[expr.Expression]):
    for child in exp.args.values():
        if isinstance(child, exp_type):
            yield child


def names_equal(node: expr.Expression, config_name: str) -> bool:
    """
    Compares the name of a table/column node with a name from the configuration.

    Unquoted identifiers are case-insensitive in SQL; quoted ones are case-sensitive in most
    databases, so a quoted identifier must match the configuration exactly.
    """
    ident = node.this
    if isinstance(ident, expr.Identifier) and ident.quoted:
        return node.name == config_name
    return node.name.lower() == str(config_name).lower()


def same_name(a: str, b: str) -> bool:
    """Case-insensitive comparison of two (already unquoted) qualifiers or aliases."""
    return a.lower() == b.lower()


def column_in(col: expr.Column, columns) -> bool:
    """True if the column node is one of the configured column names."""
    return any(names_equal(col, c) for c in columns)


# Column name of a CTE / derived table whose SELECT kept a `*` (see `table_level_access`): every
# column of the tables it reads is approved, so any column may be referenced through it.
WILDCARD = "*"


def column_allowed(col: expr.Column, config_table: dict) -> bool:
    """
    True if the configured table allows the column. A table without `columns` is approved as a
    whole (only valid with `table_level_access`), so any column is allowed.
    """
    return "columns" not in config_table or column_in(col, config_table["columns"])


def table_matches(table: expr.Table, config_table: dict) -> bool:
    """
    Checks if a table reference in a query refers to a table in the configuration.

    The table name must match. If the query qualifies the table with a schema/database
    and the configuration defines a database_name, they must match too; the same for the
    catalog/project of a 3-part name (`catalog.schema.table`) and catalog_name.
    """
    if not names_equal(table, config_table["table_name"]):
        return False
    catalog_name = config_table.get("catalog_name")
    if table.catalog and catalog_name and table.catalog.lower() != catalog_name.lower():
        return False
    database_name = config_table.get("database_name")
    if table.db and database_name:
        return table.db.lower() == database_name.lower()
    return True


def get_where(query: expr.Expression):
    """The WHERE clause of this query only (not of nested CTEs or subqueries)."""
    return query.args.get("where")


def get_from(query: expr.Expression):
    """The FROM clause of this query only. Newer sqlglot versions call the arg "from_"."""
    return query.args.get("from") or query.args.get("from_")


def _scope_sources(col: expr.Column) -> tuple:
    """Tables and dynamic names (aliases of subqueries, CTEs...) a column may refer to."""
    tables: List[expr.Table] = []
    names = set()
    node: Optional[expr.Expression] = col
    while node is not None:
        if isinstance(node, expr.Select):
            for src in [get_from(node), *(node.args.get("joins") or [])]:
                if src is None:
                    continue
                for t in src.find_all(expr.Table, expr.Subquery, expr.Lateral, expr.Unnest):
                    if isinstance(t, expr.Table):
                        tables.append(t)
                    elif t.alias:
                        names.add(t.alias.lower())
        if isinstance(node, expr.Query) and node.args.get("with"):
            names.update(c.alias.lower() for c in node.args["with"].expressions)
        node = node.parent
    return tables, names


def normalize_struct_access(parsed: expr.Expression) -> None:
    """
    sqlglot reads `l.dns.provider` as catalog/db/table/column parts. When the leading parts do
    not name a visible table, the extra parts are struct fields of a column: rewrite them as
    `Dot(Column(l.dns), provider)` so the column checks (allow-list, masks) see the real column.
    """
    for col in list(parsed.find_all(expr.Column)):
        parts = [col.args.get(k) for k in ("catalog", "db", "table")]
        parts = [p for p in parts if p] + [col.this]
        if len(parts) < 2 or not isinstance(col.this, expr.Identifier):
            continue
        tables, names = _scope_sources(col)
        qual_len = 0
        for n in (3, 2, 1):
            if n >= len(parts):
                continue
            qual = parts[:n]
            if any(
                same_name(t.alias_or_name if n == 1 else t.name, qual[-1].name)
                and (n < 2 or same_name(t.db, qual[-2].name))
                and (n < 3 or same_name(t.catalog, qual[-3].name))
                for t in tables
            ):
                qual_len = n
                break
        else:
            if parts[0].name.lower() in names:
                qual_len = 1
        if len(parts) - qual_len < 2:
            continue
        args = {"this": parts[qual_len].copy()}
        for key, p in zip(("table", "db", "catalog"), reversed(parts[:qual_len])):
            args[key] = p.copy()
        node: expr.Expression = expr.Column(**args)
        for field in parts[qual_len + 1 :]:
            node = expr.Dot(this=node, expression=field.copy())
        col.replace(node)


def _identifier_chain(node: expr.Expression) -> Optional[List[expr.Identifier]]:
    """`a`, `a.b`, `a.b.c`...: the identifiers of a Dot chain made only of identifiers, else None."""
    parts: List[expr.Identifier] = []
    while isinstance(node, expr.Dot) and isinstance(node.expression, expr.Identifier):
        parts.insert(0, node.expression)
        node = node.this
    if not isinstance(node, expr.Identifier):
        return None
    parts.insert(0, node)
    return parts


def _chain_to_column(parts: List[expr.Identifier]) -> expr.Expression:
    head, rest = parts[:4], parts[4:]
    args = {"this": head[-1].copy()}
    for key, ident in zip(("table", "db", "catalog"), reversed(head[:-1])):
        args[key] = ident.copy()
    node: expr.Expression = expr.Column(**args)
    for field in rest:
        node = expr.Dot(this=node, expression=field.copy())
    return node


def _columnize(node: expr.Expression) -> expr.Expression:
    """Turns the bare identifiers of an expression into Columns (parentheses, operators, calls)."""
    parts = _identifier_chain(node)
    if parts is not None:
        return _chain_to_column(parts)
    if isinstance(node, (expr.Paren, expr.Binary, expr.Unary, expr.Func)) and not isinstance(
        node, expr.Lambda
    ):
        for key, value in list(node.args.items()):
            if isinstance(value, expr.Expression):
                node.set(key, _columnize(value))
            elif isinstance(value, list):
                node.set(key, [_columnize(v) if isinstance(v, expr.Expression) else v for v in value])
    return node


def normalize_dot_calls(parsed: expr.Expression) -> None:
    """
    DuckDB's dot function chaining (`jersey_no.abs()`, `p.name.upper()`, `(a + b).abs()`) is
    parsed as `Dot(<expression>, Anonymous)` with bare Identifiers instead of Columns, so no
    column check saw them. They are rewritten to Columns (the SQL text does not change). A
    schema-qualified function call (`main.fn(x)`) has the same shape and is treated the same way:
    the qualifier is checked as a column and rejected, as it cannot be told apart.
    """
    for dot in list(parsed.find_all(expr.Dot)):
        if isinstance(dot.expression, expr.Func) and dot.this is not None:
            dot.set("this", _columnize(dot.this))
