"""Location resources: URI parsing and coverage, configuration, suggestion and merge."""

import pytest

from sql_data_guard import merge_config, suggest_config, validate_config, verify_sql
from sql_data_guard.resource_locations import (
    LocationError,
    covers,
    parse_approved,
    parse_location,
    suggestion_for,
)

TABLES = [{"table_name": "orders", "database_name": "db", "columns": ["id", "amount"]}]
CONFIG = {
    "tables": TABLES,
    "allowed_schemes": ["s3"],
    "resources": [{"uri": "s3://bucket/sales/"}, {"uri": "s3://bucket/ref/fx.parquet"}],
}


@pytest.mark.parametrize(
    "text,expected",
    [
        ("s3://bucket/a/b.parquet", ("s3", "bucket", "/a/b.parquet")),
        ("S3://Bucket/A/b", ("s3", "bucket", "/A/b")),  # the path keeps its case
        ("s3://bucket/a/", ("s3", "bucket", "/a/")),
        ("file:///data/x.csv", ("file", "", "/data/x.csv")),
        ("/data/x.csv", ("file", "", "/data/x.csv")),
        ("https://host.example.com/x/y.csv", ("https", "host.example.com", "/x/y.csv")),
        ("s3://bucket/year=2024/*.parquet", ("s3", "bucket", "/year=2024/*.parquet")),
    ],
)
def test_parse_location(text, expected):
    assert tuple(parse_location(text)) == expected


@pytest.mark.parametrize(
    "text",
    [
        "",
        "x.csv",
        "data/x.csv",
        "~/x.csv",
        "//host/x",
        "s3://bucket",
        "s3://bucket/",
        "s3:///x",
        "s3://user@bucket/x",
        "s3://user:pw@bucket/x",
        "https://host:8443/x",
        "s3://bucket/a//b",
        "s3://bucket/./b",
        "s3://bucket/a/../b",
        "s3://bucket/a/%2e%2e/b",
        "s3://bucket/a?s3_endpoint=evil.example",
        "s3://bucket/a#frag",
        "s3://bucket/a[b]",
        "s3://bucket/a{b,c}",
        "s3://bucket/a b",
        "s3://bucket/a\\b",
        "s3://bucket/a\nb",
        "file://host/x",
        "1s3://bucket/x",
    ],
)
def test_invalid_locations(text):
    with pytest.raises(LocationError):
        parse_location(text)


@pytest.mark.parametrize(
    "approved,location,expected",
    [
        ("s3://b/data/", "s3://b/data/x.parquet", True),
        ("s3://b/data/", "s3://b/data/2024/x.parquet", True),
        ("s3://b/data/", "s3://b/data-secret/x.parquet", False),
        ("s3://b/data/", "s3://b/data", False),
        ("s3://b/data/", "s3://B/data/x", True),  # bucket / host names are case-insensitive
        ("s3://b/data/", "s3://b/DATA/x", False),
        ("s3://b/data/", "s3://c/data/x", False),
        ("s3://b/data/", "gs://b/data/x", False),
        ("s3://b/data/x.parquet", "s3://b/data/x.parquet", True),
        ("s3://b/data/x.parquet", "s3://b/data/x.parquet.bak", False),
        ("s3://b/data/x.parquet", "s3://b/data/x.parquet/y", False),
        # a glob needs a directory that contains the literal part before the first `*`
        ("s3://b/data/", "s3://b/data/*.parquet", True),
        ("s3://b/data/", "s3://b/data/**/*.parquet", True),
        ("s3://b/data/", "s3://b/data*/x", False),
        ("s3://b/data/", "s3://b/dat*", False),
        ("s3://b/data/x.parquet", "s3://b/data/x.parq*", False),
        ("s3://b/data/2024/", "s3://b/data/*/x", False),
    ],
)
def test_covers(approved, location, expected):
    assert covers(parse_approved(approved), parse_location(location)) is expected


@pytest.mark.parametrize(
    "location,expected",
    [
        ("s3://b/data/x.parquet", "s3://b/data/x.parquet"),
        ("s3://b/data/*.parquet", "s3://b/data/"),
        ("s3://b/data/2024*/x", "s3://b/data/"),
        ("s3://b/*.parquet", None),
        ("s3://b/*/x", None),
    ],
)
def test_suggestion_for(location, expected):
    assert suggestion_for(parse_location(location)) == expected


@pytest.mark.parametrize(
    "extra,error",
    [
        ({"allowed_schemes": "s3"}, "'allowed_schemes' must be a list"),
        ({"allowed_schemes": ["s3://"]}, "'allowed_schemes' must be a list"),
        ({"resources": {"uri": "s3://b/x"}}, "'resources' must be a list."),
        ({"resources": [{"uri": "s3://b/x", "x": 1}]}, "only a 'uri' key"),
        ({"resources": ["s3://b/x"]}, "only a 'uri' key"),
        ({"resources": [{"uri": "s3://b/"}]}, "below its root"),
        ({"resources": [{"uri": "s3://b/*.parquet"}]}, "must not contain '*'"),
        ({"resources": [{"uri": "s3://b/a/../c"}]}, "'..'"),
        ({"resources": [{"uri": 5}]}, "non-empty string"),
    ],
)
def test_invalid_config(extra, error):
    problems = validate_config({"tables": TABLES, **extra})
    assert len(problems) == 1 and error in problems[0], problems


def test_valid_config():
    assert validate_config(CONFIG) == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM 's3://bucket/sales/2024/x.parquet'",
        "SELECT * FROM read_parquet('s3://bucket/sales/*.parquet', hive_partitioning = 1)",
        "SELECT * FROM read_csv('s3://bucket/sales/a.csv', header = true, columns = {'a': 'INT'})",
        "SELECT * FROM read_csv_auto('s3://bucket/sales/a.csv')",
        "SELECT * FROM read_json('s3://bucket/sales/a.json')",
        "SELECT * FROM parquet_scan(['s3://bucket/sales/a.parquet', 's3://bucket/ref/fx.parquet'])",
        "SELECT f.rate, o.amount FROM db.orders o JOIN 's3://bucket/ref/fx.parquet' f ON o.id = f.id",
        "SELECT r.a, r.b FROM read_parquet('s3://bucket/sales/x.parquet') AS r(a, b)",
        "WITH s AS (SELECT * FROM 's3://bucket/sales/x.parquet') SELECT * FROM s",
    ],
)
def test_approved_locations(sql):
    result = verify_sql(sql, CONFIG, "duckdb")
    assert result == {"allowed": True, "errors": [], "fixed": None, "risk": 0}


@pytest.mark.parametrize(
    "sql,errors",
    [
        (
            "SELECT * FROM 's3://bucket/sales-2024/x.parquet'",
            ["Location s3://bucket/sales-2024/x.parquet is not allowed"],
        ),
        (
            "SELECT * FROM 's3://bucket/sales/x.parquet'",  # resources ignored without the scheme
            ["Location s3://bucket/sales/x.parquet is not allowed: scheme s3 is not in allowed_schemes"],
        ),
    ],
)
def test_rejected_locations(sql, errors):
    config = CONFIG if "2024" in sql else {**CONFIG, "allowed_schemes": []}
    result = verify_sql(sql, config, "duckdb")
    assert result["errors"] == errors and result["fixed"] is None


def test_readers_are_only_recognized_for_duckdb():
    # read_parquet is a DuckDB reader; in another (or no) dialect it stays a blocked function
    for dialect in (None, "postgres", "spark"):
        result = verify_sql("SELECT * FROM read_parquet('s3://bucket/sales/x.parquet')", CONFIG, dialect)
        assert "Function read_parquet is not allowed" in result["errors"], (dialect, result)


@pytest.mark.parametrize(
    "sql,dialect",
    [
        ("SELECT * FROM parquet.`s3://bucket/sales/x.parquet`", "spark"),
        ("SELECT * FROM text.`s3://bucket/sales/x.parquet`", "spark"),
        ("SELECT * FROM @stage/sales/x.parquet", "snowflake"),
        ("SELECT * FROM 'x.csv'", "duckdb"),
        ("SELECT * FROM 'data/x.csv'", "duckdb"),
    ],
)
def test_unsupported_location_forms_are_not_approvable(sql, dialect):
    result = verify_sql(sql, CONFIG, dialect)
    assert not result["allowed"] and result["fixed"] is None
    assert suggest_config(sql, CONFIG, dialect) is None


def test_a_configured_table_named_like_a_file_is_a_table():
    config = {"tables": [{"table_name": "x.csv", "columns": ["a"]}]}
    assert verify_sql("SELECT a FROM 'x.csv'", config, "duckdb")["allowed"]


def test_suggest_a_location():
    sql = "SELECT o.id, h.n FROM db.orders o JOIN read_parquet('s3://bucket/hr/2024/*.parquet') h ON o.id = h.id"
    delta = suggest_config(sql, CONFIG, "duckdb")
    assert delta == {"tables": [], "resources": [{"uri": "s3://bucket/hr/2024/"}]}
    assert verify_sql(sql, merge_config(CONFIG, delta), "duckdb")["allowed"]


def test_suggest_a_location_and_a_column():
    sql = "SELECT o.secret, h.n FROM db.orders o, 's3://bucket/hr/x.parquet' h"
    assert suggest_config(sql, CONFIG, "duckdb") == {
        "tables": [{"table_name": "orders", "database_name": "db", "columns": ["secret"]}],
        "resources": [{"uri": "s3://bucket/hr/x.parquet"}],
    }


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM 's3://bucket/*.parquet'",  # a whole bucket
        "SELECT * FROM 'gs://bucket/x/y.parquet'",  # scheme not allowed
        "SELECT * FROM read_csv('s3://bucket/' || 'x')",
        "SELECT secret FROM db.orders, 's3://bucket/sales/x.parquet'",  # cannot be attributed
    ],
)
def test_no_suggestion(sql):
    assert suggest_config(sql, CONFIG, "duckdb") is None


def test_no_suggestion_without_allowed_schemes():
    config = {k: v for k, v in CONFIG.items() if k != "allowed_schemes"}
    assert suggest_config("SELECT * FROM 's3://bucket/hr/x.parquet'", config, "duckdb") is None


def test_merge_drops_covered_resources():
    delta = {
        "tables": [],
        "resources": [
            {"uri": "s3://bucket/sales/2024/x.parquet"},  # covered by s3://bucket/sales/
            {"uri": "s3://bucket/ref/"},  # covers s3://bucket/ref/fx.parquet
            {"uri": "s3://bucket/hr/x.parquet"},
            {"uri": "s3://bucket/hr/x.parquet"},
        ],
    }
    merged = merge_config(CONFIG, delta)
    assert merged["resources"] == [
        {"uri": "s3://bucket/sales/"},
        {"uri": "s3://bucket/ref/"},
        {"uri": "s3://bucket/hr/x.parquet"},
    ]
    assert CONFIG["resources"] == [{"uri": "s3://bucket/sales/"}, {"uri": "s3://bucket/ref/fx.parquet"}]


@pytest.mark.parametrize(
    "delta",
    [
        {"tables": [], "resources": [{"uri": "s3://bucket/"}]},
        {"tables": [], "resources": [{"uri": "s3://bucket/*"}]},
        {"tables": [], "resources": "s3://bucket/x"},
        {"tables": [], "allowed_schemes": ["file"]},  # a delta never widens the schemes
    ],
)
def test_merge_rejects_invalid_deltas(delta):
    with pytest.raises(ValueError):
        merge_config(CONFIG, delta)


def test_unqualified_column_with_whole_tables_only():
    # the table is approved as a whole, so an unqualified column cannot reach a hidden column
    config = {
        "tables": [{"table_name": "orders"}],
        "table_level_access": True,
        "allowed_schemes": ["s3"],
        "resources": [{"uri": "s3://bucket/sales/"}],
    }
    result = verify_sql("SELECT n FROM orders, 's3://bucket/sales/x.parquet' s", config, "duckdb")
    assert result["allowed"], result


def test_unqualified_column_through_a_star_cte_is_rejected():
    # was accepted: `secret` is resolved to orders.secret when whole_t has no such column
    config = {
        "tables": [{"table_name": "whole_t"}, {"table_name": "orders", "columns": ["id"]}],
        "table_level_access": True,
    }
    sql = "WITH c AS (SELECT * FROM whole_t) SELECT secret FROM orders, c"
    result = verify_sql(sql, config, "duckdb")
    assert not result["allowed"] and result["fixed"] is None
    assert suggest_config(sql, config, "duckdb") is None
    assert verify_sql("WITH c AS (SELECT * FROM whole_t) SELECT c.secret FROM orders, c", config, "duckdb")[
        "allowed"
    ]


def test_a_relative_file_is_not_suggested_as_a_table():
    config = {"tables": [{"table_name": "orders", "columns": ["id"]}]}
    assert suggest_config("SELECT a FROM 'dir/x.csv'", config, "duckdb") is None
    assert suggest_config("SELECT a FROM 'x.parquet'", config, "duckdb") is None


# DuckDB-dialect forms. Engine-specific table functions (an engine or a service built on DuckDB
# can add its own, such as catalog functions) are covered by one rule: a table function that is
# not a registered reader is rejected, whatever it is.
DUCKDB_CONFIG = {
    "tables": [
        {
            "table_name": "orders_iceberg",
            "database_name": "sales_db",
            "columns": ["order_id", "customer"],
            "restrictions": [{"column": "order_id", "value": 1}],
        }
    ],
    "allowed_schemes": ["s3"],
    "resources": [{"uri": "s3://bkt/ok/"}],
    "allow_metadata": True,
}


@pytest.mark.parametrize(
    "sql",
    [
        # `name := value` named parameters
        "SELECT * FROM read_csv('s3://bkt/ok/x.csv', header := true, names := ['a', 'b'])",
        "SELECT * FROM read_parquet('s3://bkt/ok/*.parquet', union_by_name := true, filename := true)",
        "SELECT * FROM read_parquet('s3://bkt/ok/**/*.parquet', hive_partitioning := true)",
        "SELECT * FROM read_json('s3://bkt/ok/x.json', columns := {id: 'INTEGER'})",
        "SELECT * FROM read_avro('s3://bkt/ok/x.avro')",
        "SELECT * FROM read_json_objects('s3://bkt/ok/x.json')",
        "SELECT * FROM read_json_objects_auto('s3://bkt/ok/x.json')",
        "SELECT * FROM read_ndjson_objects('s3://bkt/ok/x.json')",
        "SELECT * FROM READ_PARQUET('s3://bkt/ok/x.parquet')",
        "SELECT * FROM 's3://bkt/ok/region=east/x.parquet'",
        "FROM 's3://bkt/ok/x.parquet' SELECT a",  # FROM-first
        "FROM 's3://bkt/ok/x.parquet'",
        "SELECT * FROM 's3://bkt/ok/x.parquet' USING SAMPLE 10%",
        "SELECT * FROM 's3://bkt/ok/x.parquet' t(a, b) WHERE t.a > 1",
    ],
)
def test_duckdb_location_forms(sql):
    result = verify_sql(sql, DUCKDB_CONFIG, "duckdb")
    assert result["allowed"], result


@pytest.mark.parametrize(
    "sql",
    [
        # readers whose input names other locations
        "SELECT * FROM iceberg_scan('s3://bkt/ok/t/metadata/00003.metadata.json')",
        "SELECT * FROM iceberg_scan('s3://bkt/ok/t', version := '3', allow_moved_paths := true)",
        "SELECT * FROM hive_scan('s3://bkt/ok/', schema := {id: 'INTEGER'})",
        "SELECT * FROM hive_scan('s3://bkt/ok/', schema := {id: 'INTEGER'}, "
        "partitions := [{dt: '1', location: 's3://bkt/secret/'}])",
        # raw content, file metadata (statistics hold data values), file listing
        "SELECT * FROM read_text('s3://bkt/ok/x.csv')",
        "SELECT * FROM read_blob('s3://bkt/ok/x.csv')",
        "SELECT * FROM parquet_metadata('s3://bkt/ok/x.parquet')",
        "SELECT * FROM parquet_schema('s3://bkt/ok/x.parquet')",
        "SELECT * FROM parquet_file_metadata('s3://bkt/ok/x.parquet')",
        "SELECT * FROM parquet_kv_metadata('s3://bkt/ok/x.parquet')",
        "SELECT * FROM parquet_full_metadata('s3://bkt/ok/x.parquet')",
        "SELECT * FROM parquet_page_index('s3://bkt/ok/x.parquet')",
        "SELECT * FROM parquet_bloom_probe('s3://bkt/ok/x.parquet', 'ssn', '123')",
        "SELECT * FROM avro_metadata('s3://bkt/ok/x.avro')",
        "SELECT * FROM sniff_csv('s3://bkt/ok/x.csv')",
        "SELECT * FROM glob('s3://bkt/ok/*')",
        "SELECT (SELECT count(*) FROM glob('s3://bkt/secret/*')) AS n",
        # catalog functions, whichever engine provides them (extensions, services), and catalog
        # changes
        "SELECT * FROM iceberg_snapshots('sales_db.orders_iceberg')",
        "SELECT * FROM iceberg_column_stats('sales_db.orders_iceberg')",
        "SELECT * FROM iceberg_files('sales_db.orders_iceberg')",
        "SELECT * FROM glue_get_table_response('sales_db.secret')",
        "SELECT * FROM glue_get_database_response('sales_db')",
        "SELECT * FROM glue_partitions('sales_db.secret')",
        "SELECT * FROM glue_add_partition('sales_db.orders_iceberg', {dt: '2026-10-03'})",
        "CALL glue_add_partition('sales_db.orders_iceberg', {dt: '2026-10-03'})",
        "CALL glue_set_table_location('sales_db.orders_iceberg', 's3://bkt/secret/')",
        "SELECT * FROM duckdb_columns()",
        "SELECT * FROM duckdb_tables()",
        "SELECT * FROM information_schema.columns",
        "SELECT * FROM pragma_version()",
        "SELECT * FROM repeat_row(1, num_rows := 3)",
        # execution parameters as the location
        "SELECT * FROM read_parquet(?)",
        "SELECT * FROM read_parquet($1)",
        # other statements over a location
        "SUMMARIZE SELECT * FROM 's3://bkt/ok/x.parquet'",
        "SUMMARIZE 's3://bkt/ok/x.parquet'",
        "EXPLAIN SELECT * FROM 's3://bkt/secret/x.parquet'",
        "DESCRIBE SELECT * FROM 's3://bkt/secret/x.parquet'",
        "DESCRIBE 's3://bkt/secret/x.parquet'",
        "COPY (SELECT * FROM 's3://bkt/ok/x.parquet') TO 's3://bkt/ok/out.parquet'",
        "CREATE TABLE sales_db.t AS SELECT * FROM 's3://bkt/ok/x.parquet'",
        "INSERT INTO sales_db.orders_iceberg SELECT * FROM 's3://bkt/ok/x.parquet'",
        "SELECT * FROM 's3://bkt/ok/x.parquet' UNPIVOT (v FOR k IN (a, b))",
        # a restricted table paired with a location before WHERE runs
        "SELECT o.order_id, v.n FROM sales_db.orders_iceberg o POSITIONAL JOIN 's3://bkt/ok/n.csv' v",
        "SELECT v.n, o.order_id FROM 's3://bkt/ok/n.csv' v ASOF JOIN sales_db.orders_iceberg o "
        "ON v.n >= o.order_id",
    ],
)
def test_duckdb_rejected_forms(sql):
    result = verify_sql(sql, DUCKDB_CONFIG, "duckdb")
    assert not result["allowed"] and result["fixed"] is None, result
    assert suggest_config(sql, DUCKDB_CONFIG, "duckdb") is None


@pytest.mark.parametrize(
    "version", ["VERSION => 1294122691170353594", "TIMESTAMP => TIMESTAMP '2026-11-24 05:28:21'"]
)
def test_time_travel_keeps_the_restriction(version):
    sql = f"SELECT o.customer FROM sales_db.orders_iceberg AS o AT ({version})"
    result = verify_sql(sql, DUCKDB_CONFIG, "duckdb")
    if result["fixed"] is None:  # sqlglot 25.x cannot parse AT (...): rejected
        assert not result["allowed"] and result["errors"][0].startswith("Error parsing sql"), result
    else:
        assert result["fixed"].endswith("WHERE o.order_id = 1"), result


def test_double_quoted_path_is_the_same_location():
    # DuckDB reads `FROM "s3://..."` as a file too; the guard's rewrite uses this form
    for path in ("'s3://bkt/secret/x.parquet'", '"s3://bkt/secret/x.parquet"'):
        result = verify_sql(f"SELECT * FROM {path}", DUCKDB_CONFIG, "duckdb")
        assert result["errors"] == ["Location s3://bkt/secret/x.parquet is not allowed"]
    result = verify_sql("SELECT r.a, o.customer FROM 's3://bkt/ok/x.parquet' r, sales_db.orders_iceberg o", DUCKDB_CONFIG, "duckdb")
    assert '"s3://bkt/ok/x.parquet"' in result["fixed"]


def test_a_quoted_table_name_is_a_table():
    # a quoted name without a scheme or file suffix is a table name
    result = verify_sql("SELECT customer FROM 'orders_iceberg'", DUCKDB_CONFIG, "duckdb")
    assert result["errors"] == ["Missing restriction for table: orders_iceberg column: order_id value: 1"]


def test_dialect_rules():
    from sql_data_guard.location_sources import for_dialect

    duckdb_rules = for_dialect("duckdb")
    assert "read_parquet" in duckdb_rules.readers and ".csv" in duckdb_rules.file_suffixes
    assert for_dialect("DuckDB") == duckdb_rules
    # unknown dialect: every rejection rule, no approval
    assert for_dialect(None).readers == frozenset()
    assert set(duckdb_rules.file_suffixes) <= set(for_dialect(None).file_suffixes)
    # another dialect: only its own rules (none registered yet)
    assert for_dialect("postgres").readers == frozenset() and for_dialect("postgres").file_suffixes == ()


@pytest.mark.parametrize("dialect", [None, "duckdb"])
def test_a_file_name_is_never_a_table_without_a_dialect(dialect):
    # the rejection rule applies when the dialect is not given
    result = verify_sql("SELECT a FROM 'x.csv'", DUCKDB_CONFIG, dialect)
    assert not result["allowed"] and result["fixed"] is None
