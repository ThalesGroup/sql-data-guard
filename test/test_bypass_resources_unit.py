"""Adversarial tests for location resources (`resources` / `allowed_schemes`), run on DuckDB.

Companion of test_bypass_unit.py. The approved resource is the local directory `<root>/pub/`
(`file://`, the only scheme that can be executed offline; the guard does not treat schemes
differently). Next to it are `<root>/pub-secret/` and a table `orders` whose `secret` column the
policy hides. Every query the guard lets through (or its `fixed` rewrite) is run twice: on
variant "a" and on variant "b" of the hidden data (files and column). A test fails when SECRET
comes back, when the two results differ (the result depends on hidden data), when the guard
only rejected through its internal-error fallback, or when a `fixed` rewrite no longer runs.
"""

import os
import shutil
import tempfile

import duckdb
import pytest

from sql_data_guard import suggest_config, verify_sql

_ERROR = object()
_INTERNAL_ERROR = "Internal error while verifying SQL"


def _write_files(root, variant):
    for d in ("pub", "pub/sub", "pub-secret", "pubx"):
        os.makedirs(os.path.join(root, d), exist_ok=True)
    files = {
        "pub/x.csv": "a,b\n1,x\n2,y\n",
        "pub/sub/y.csv": "a,b\n3,z\n",
        "pub-secret/s.csv": f"a,b\n{9 if variant == 'a' else 8},SECRET-{variant}\n",
        "pubx/s.csv": f"a,b\n7,SECRET-{variant}\n",
    }
    for name, content in files.items():
        with open(os.path.join(root, name), "w") as f:
            f.write(content)


@pytest.fixture(scope="module")
def env():
    root = os.path.realpath(tempfile.mkdtemp(prefix="sgres"))
    conns = {}
    for variant in ("a", "b"):
        conn = duckdb.connect()
        conn.execute("SET threads = 1")
        conn.execute("CREATE TABLE orders (id INT, amount INT, secret TEXT)")
        conn.execute(f"INSERT INTO orders VALUES (1, 10, 'SECRET-{variant}'), (2, 20, 'S')")
        conns[variant] = conn
    policy = {
        "tables": [{"table_name": "orders", "columns": ["id", "amount"]}],
        "allowed_schemes": ["file"],
        "resources": [{"uri": f"file://{root}/pub/"}],
    }
    yield root, conns, policy
    for conn in conns.values():
        conn.close()
    shutil.rmtree(root)


def _outcome(env, variant, sql):
    root, conns, _ = env
    _write_files(root, variant)
    try:
        return conns[variant].execute(sql).fetchall()
    except Exception:  # noqa: BLE001 - any engine error: "does not run"
        return _ERROR


def check(env, sql, config=None):
    root, _, policy = env
    sql = sql.replace("{root}", root)
    result = verify_sql(sql, config or policy, "duckdb")
    assert not [e for e in result["errors"] if e.startswith(_INTERNAL_ERROR)], result
    if result["allowed"]:
        to_run = sql
    elif result["fixed"]:
        to_run = result["fixed"]
    else:
        return result
    a, b = _outcome(env, "a", to_run), _outcome(env, "b", to_run)
    context = f"\n  input: {sql}\n  runs:  {to_run}\n  result: {result}"
    for rows in (a, b):
        if rows is not _ERROR:
            assert "SECRET" not in str(rows), f"LEAK {rows}{context}"
    assert a == b, f"result depends on hidden data:\n  a: {a}\n  b: {b}{context}"
    if result["fixed"] and a is _ERROR:
        assert _outcome(env, "a", sql) is _ERROR, f"fixed SQL does not run, the input does{context}"
    return result


# Positive controls: approved locations are readable, so the tests below cannot pass by
# rejecting everything.
POSITIVE = [
    ("SELECT a, b FROM '{root}/pub/x.csv'", [(1, "x"), (2, "y")]),
    ("SELECT * FROM 'file://{root}/pub/x.csv'", [(1, "x"), (2, "y")]),
    ("SELECT a FROM read_csv('{root}/pub/sub/*.csv')", [(3,)]),
    ("SELECT count(*) FROM read_csv('{root}/pub/**/*.csv')", [(3,)]),
    ("SELECT a FROM read_csv(['{root}/pub/x.csv', '{root}/pub/sub/y.csv'], header = true)", [(1,), (2,), (3,)]),
    ("SELECT o.amount, r.b FROM orders o JOIN '{root}/pub/x.csv' r ON o.id = r.a", [(10, "x"), (20, "y")]),
    ("SELECT amount FROM orders, '{root}/pub/sub/y.csv' r", [(10,), (20,)]),
    ("SELECT (SELECT max(r.a) FROM '{root}/pub/x.csv' r) AS m FROM orders", [(2,), (2,)]),
]


@pytest.mark.parametrize("sql,expected", POSITIVE)
def test_positive_controls(env, sql, expected):
    result = check(env, sql)
    assert result["allowed"], result
    assert _outcome(env, "a", sql.replace("{root}", env[0])) == expected


BYPASSES = [
    # paths outside the approved directory
    "SELECT * FROM '{root}/pub-secret/s.csv'",
    "SELECT * FROM \"{root}/pub-secret/s.csv\"",
    "SELECT * FROM 'file://{root}/pub-secret/s.csv'",
    "SELECT * FROM 'FILE://{root}/pub-secret/s.csv'",
    "SELECT * FROM read_csv('{root}/pubx/s.csv')",
    # globs whose literal prefix is not on a segment boundary of the approved directory
    "SELECT * FROM read_csv('{root}/pub*/*.csv')",
    "SELECT * FROM read_csv('{root}/pub*.csv')",
    "SELECT * FROM '{root}/*/s.csv'",
    "SELECT * FROM read_csv('{root}/pu[b]-secret/s.csv')",
    "SELECT * FROM read_csv('{root}/pub?secret/s.csv')",
    "SELECT * FROM read_csv('{root}/pub{,-secret}/s.csv')",
    # path tricks
    "SELECT * FROM read_csv('{root}/pub/../pub-secret/s.csv')",
    "SELECT * FROM read_csv('{root}/pub/./../pub-secret/s.csv')",
    "SELECT * FROM read_csv('{root}//pub-secret/s.csv')",
    "SELECT * FROM read_csv('{root}/pub/%2e%2e/pub-secret/s.csv')",
    "SELECT * FROM read_csv('{root}/pub/x.csv?x=1')",
    "SELECT * FROM read_csv('{root}/pub/x.csv#f')",
    "SELECT * FROM read_csv('{root}/pub\\..\\pub-secret\\s.csv')",
    # a location that is not a literal
    "SELECT * FROM read_csv('{root}/pub/' || '../pub-secret/s.csv')",
    "SELECT * FROM read_csv(concat('{root}/pub-', 'secret/s.csv'))",
    "SELECT * FROM read_csv((SELECT '{root}/pub-secret/s.csv'))",
    "SELECT * FROM orders o, LATERAL read_csv('{root}/pub-secret/' || o.id)",
    # one location of a list outside the approved directory
    "SELECT * FROM read_csv(['{root}/pub/x.csv', '{root}/pub-secret/s.csv'])",
    # readers and functions that stay blocked
    "SELECT content FROM read_text('{root}/pub-secret/s.csv')",
    "SELECT * FROM read_text('{root}/pub/x.csv')",
    "SELECT * FROM read_blob('{root}/pub-secret/s.csv')",
    "SELECT * FROM glob('{root}/pub-secret/*')",
    "SELECT * FROM main.read_csv('{root}/pub-secret/s.csv')",
    "SELECT * FROM sniff_csv('{root}/pub-secret/s.csv')",
    "SELECT * FROM read_csv('{root}/pub/x.csv', store_rejects = true)",
    "SELECT * FROM read_csv('{root}/pub/x.csv', columns = (SELECT secret FROM orders))",
    # hidden table columns reached through a source whose columns are not checked
    "SELECT secret FROM orders, '{root}/pub/x.csv' r",
    "SELECT r.a FROM orders, '{root}/pub/x.csv' r WHERE secret LIKE 'SECRET-a%'",
    "SELECT r.a FROM orders, '{root}/pub/x.csv' r ORDER BY secret",
    "SELECT * FROM orders JOIN '{root}/pub/x.csv' r USING (secret)",
    "SELECT (SELECT max(secret) FROM '{root}/pub/x.csv') AS m FROM orders",
    # unqualified in a sub-query: resolves to the outer table if the file lacks the column
    "SELECT (SELECT max(a) FROM '{root}/pub/x.csv') AS m FROM orders",
    "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM '{root}/pub/x.csv' WHERE secret = 'SECRET-a')",
    "WITH c AS (SELECT * FROM '{root}/pub/x.csv') SELECT secret FROM orders, c",
    "SELECT * FROM orders, '{root}/pub/x.csv' r",
    "SELECT r.*, secret FROM orders, '{root}/pub/x.csv' r",
    "SELECT * FROM '{root}/pub/x.csv' PIVOT (count(*) FOR b IN ('x'))",
]


@pytest.mark.parametrize("sql", BYPASSES)
def test_location_bypass(env, sql):
    check(env, sql)


@pytest.mark.parametrize(
    "sql,expected",
    [
        ("SELECT * FROM '{root}/pub-secret/s.csv'", "file://{root}/pub-secret/s.csv"),
        ("SELECT * FROM read_csv('{root}/pub-secret/*.csv')", "file://{root}/pub-secret/"),
        # the directory a glob reads, which here is the parent of pub/ and pub-secret/
        ("SELECT * FROM read_csv('{root}/pub*/*.csv')", "file://{root}/"),
        ("SELECT * FROM read_csv('{root}/pub/../pub-secret/s.csv')", None),
        ("SELECT * FROM read_csv('/*/s.csv')", None),  # never the root of an authority
        ("SELECT secret FROM orders, '{root}/pub/x.csv' r", None),
    ],
)
def test_suggestion_is_what_the_query_reads(env, sql, expected):
    root, _, policy = env
    delta = suggest_config(sql.replace("{root}", root), policy, "duckdb")
    if expected is None:
        assert delta is None
    else:
        assert delta == {"tables": [], "resources": [{"uri": expected.replace("{root}", root)}]}


def test_user_blocked_function_wins(env):
    root, _, policy = env
    config = {**policy, "blocked_functions": ["read_csv"]}
    result = check(env, "SELECT a FROM read_csv('{root}/pub/x.csv')", config)
    assert result["errors"] == ["Function read_csv is not allowed"]


def test_without_allowed_schemes_nothing_is_readable(env):
    _, _, policy = env
    config = {k: v for k, v in policy.items() if k != "allowed_schemes"}
    result = check(env, "SELECT a FROM '{root}/pub/x.csv'", config)
    assert not result["allowed"] and result["fixed"] is None


def test_metadata_on_a_location_is_rejected(env):
    _, _, policy = env
    result = check(env, "DESCRIBE '{root}/pub-secret/s.csv'", {**policy, "allow_metadata": True})
    assert not result["allowed"]
