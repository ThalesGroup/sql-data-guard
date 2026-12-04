"""
Suggesting and applying allow-list changes to a configuration.

``suggest_config`` answers "what would this query need to be allowed?" and ``merge_config``
applies such an answer to a configuration. Both only deal with the allow-lists (``tables`` and
their columns, ``databases`` and location ``resources``); restrictions, masks, function lists,
limits, catalogs and ``allowed_schemes`` are never touched.
"""

import copy
import logging
from typing import List, Optional

from .resource_locations import LocationError, merge_resources, validate_resource_list
from .sql_data_guard import _verify_sql

logger = logging.getLogger(__name__)

# Every configured table needs at least one column, so a table that is being added is seeded
# with this name to let the verification go on and find the columns the query really uses.
_PLACEHOLDER_COLUMN = "__sql_data_guard_placeholder__"
_MAX_ROUNDS = 25
_DELTA_TABLE_KEYS = {"table_name", "database_name", "columns"}


def _identity(table_name: str, database_name: Optional[str]) -> tuple:
    return str(table_name).lower(), str(database_name or "").lower()


def _find_entry(tables: List[dict], table_name: str, database_name: Optional[str]) -> Optional[dict]:
    """The configured table a query reference refers to (same rule as table_matches)."""
    for entry in tables:
        if str(entry["table_name"]).lower() != str(table_name).lower():
            continue
        configured_db = entry.get("database_name")
        if database_name and configured_db and str(database_name).lower() != str(configured_db).lower():
            continue
        return entry
    return None


def _has_column(entry: dict, column: str) -> bool:
    if "columns" not in entry:
        return True  # approved as a whole (table_level_access)
    return str(column).lower() in {str(c).lower() for c in entry["columns"]}


def validate_delta(delta: dict, table_level: bool = False) -> None:
    """
    Raises ValueError unless ``delta`` has the shape produced by ``suggest_config``. A table
    without ``columns`` is only valid with ``table_level`` (the config sets ``table_level_access``).
    """
    if (
        not isinstance(delta, dict)
        or "tables" not in delta
        or not set(delta) <= {"tables", "databases", "resources"}
        or not isinstance(delta["tables"], list)
    ):
        raise ValueError(
            "A config delta must be an object with a 'tables' list and optionally "
            "'databases' and 'resources' lists."
        )
    if "resources" in delta:
        validate_resource_list(delta["resources"])
    if "databases" in delta:
        databases = delta["databases"]
        if not isinstance(databases, list) or not all(isinstance(d, str) and d for d in databases):
            raise ValueError("'databases' must be a list of database names.")
    for table in delta["tables"]:
        if not isinstance(table, dict) or not set(table) <= _DELTA_TABLE_KEYS:
            raise ValueError(f"A delta table may only have the keys {sorted(_DELTA_TABLE_KEYS)}.")
        if not isinstance(table.get("table_name"), str) or not table["table_name"]:
            raise ValueError("Each delta table must have a 'table_name'.")
        db = table.get("database_name")
        if db is not None and not isinstance(db, str):
            raise ValueError("'database_name' must be a string.")
        columns = table.get("columns")
        if table_level and "columns" not in table:
            continue  # a table approved as a whole (table_level_access)
        if not isinstance(columns, list) or not columns or not all(isinstance(c, str) and c for c in columns):
            raise ValueError("A delta table's 'columns' must be a non-empty list of names.")


def merge_config(config: dict, delta: dict) -> dict:
    """
    Returns a copy of ``config`` with the tables, columns and databases of ``delta`` added.

    A delta table with the same name (and database) as a configured one adds its missing columns
    to it; any other delta table is appended. Delta databases missing from ``databases`` are
    appended (the list is created if the configuration has none), and so are delta resources
    (entries covered by a broader approved one are dropped). Nothing else in the
    configuration changes, and the arguments are not modified. Raises ValueError if ``delta`` is
    malformed.
    """
    validate_delta(delta, config.get("table_level_access") is True)
    merged = copy.deepcopy(config)
    if delta.get("resources"):
        try:
            merged["resources"] = merge_resources(merged.get("resources") or [], delta["resources"])
        except LocationError as e:  # an invalid resource already in the configuration
            raise ValueError(f"Invalid resource in the configuration: {e}") from None
    if delta.get("databases"):
        databases = merged.setdefault("databases", [])
        for database in delta["databases"]:
            if database.lower() not in {d.lower() for d in databases}:
                databases.append(database)
    tables = merged.setdefault("tables", [])
    for table in delta["tables"]:
        existing = next(
            (
                t
                for t in tables
                if _identity(t["table_name"], t.get("database_name"))
                == _identity(table["table_name"], table.get("database_name"))
            ),
            None,
        )
        if existing is None:
            tables.append(copy.deepcopy(table))
            continue
        for column in table.get("columns", []):
            if not _has_column(existing, column):
                existing["columns"].append(column)
    return merged


def suggest_config(sql: str, config: dict, dialect: Optional[str] = None) -> Optional[dict]:
    """
    Suggests the smallest allow-list addition that lets ``sql`` run as written.

    Returns ``{"tables": [{"table_name", "database_name"?, "columns": [...]}, ...]}``, plus
    ``"databases": [...]`` when the configuration has a ``databases`` allow-list that lacks a
    database the query uses, and ``"resources": [{"uri": ...}]`` for locations the query reads
    (``FROM 's3://...'``, ``read_parquet(...)``) that no approved resource covers, when their
    scheme is in ``allowed_schemes``: the exact location, or for a ``*`` its directory (never a
    whole bucket/host). These are applied with ``merge_config``; ``{"tables": []}`` if the
    query needs nothing added. Returns None when widening the allow-list cannot make the query
    acceptable:

    - the query is rejected for another reason (DML/DDL, several statements, a blocked function,
      a column that cannot be attributed to one table, a table of another catalog, an
      unqualified table in strict mode, a location that cannot be approved, ...);
    - it needs a table without naming any column (``SELECT *`` or ``COUNT(*)`` on a table the
      configuration does not know), because a configured table must list its columns. With
      ``table_level_access`` the table is suggested without ``columns`` instead.

    The suggestion is always checked: ``verify_sql`` on ``merge_config(config, delta)`` accepts
    the query (allowed, or fixable). It never raises.
    """
    try:
        return _suggest(sql, config, dialect)
    except Exception as e:  # noqa: BLE001 - never suggest anything on unexpected errors
        logger.error(f"Unexpected error while suggesting a config ({type(e).__name__})")
        return None


def _suggest(sql: str, config: dict, dialect: Optional[str]) -> Optional[dict]:
    if not isinstance(config, dict) or not isinstance(config.get("tables"), list):
        return None
    working = copy.deepcopy(config)
    table_level = working.get("table_level_access") is True
    tables = working["tables"]
    delta_tables: dict = {}  # identity -> delta table
    delta_databases: List[str] = []
    delta_resources: List[dict] = []

    def delta_for(entry: dict) -> dict:
        key = _identity(entry["table_name"], entry.get("database_name"))
        if key not in delta_tables:
            table = {"table_name": entry["table_name"]}
            if entry.get("database_name"):
                table["database_name"] = entry["database_name"]
            delta_tables[key] = table
        return delta_tables[key]

    for _ in range(_MAX_ROUNDS):
        violations: List[dict] = []
        _verify_sql(sql, working, dialect, violations)
        progress = False
        for v in violations:
            if v["type"] == "database":
                known = {d.lower() for d in working["databases"]}
                if v["database_name"].lower() not in known:
                    working["databases"].append(v["database_name"])
                    delta_databases.append(v["database_name"])
                    progress = True
                continue
            if v["type"] == "resource":
                if v["uri"] is None:
                    return None  # a location that cannot be approved
                if v["uri"] not in {r["uri"] for r in delta_resources}:
                    resource = {"uri": v["uri"]}
                    working["resources"] = [*(working.get("resources") or []), resource]
                    delta_resources.append(resource)
                    progress = True
                continue
            if v["type"] not in ("table", "column"):
                return None  # e.g. a catalog mismatch: not an allow-list problem
            if v["table_name"] is None:
                return None  # a column that belongs to no single table: nothing to suggest
            entry = _find_entry(tables, v["table_name"], v["database_name"])
            if v["type"] == "table":
                if entry is None:
                    entry = {
                        "table_name": v["table_name"],
                        **({"database_name": v["database_name"]} if v["database_name"] else {}),
                    }
                    if not table_level:
                        entry["columns"] = [_PLACEHOLDER_COLUMN]
                    tables.append(entry)
                    delta_for(entry)  # listed even if no real column is found (rejected below)
                    progress = True
            else:
                if entry is None:
                    return None
                if not _has_column(entry, v["column"]):
                    entry["columns"].append(v["column"])
                    delta_for(entry).setdefault("columns", []).append(v["column"])
                    progress = True
        if not progress:
            break
    else:
        return None  # did not settle

    # a table can only be configured with columns (unless table_level_access): drop what was found for none
    result = [t for t in delta_tables.values() if t.get("columns") or table_level]
    if len(result) != len(delta_tables):
        return None
    delta: dict = {"tables": result}
    if delta_databases:
        delta["databases"] = delta_databases
    if delta_resources:
        delta["resources"] = delta_resources
    merged = merge_config(config, delta)
    verdict = _verify_sql(sql, merged, dialect)
    if not verdict["allowed"] and verdict["fixed"] is None:
        return None
    return delta
