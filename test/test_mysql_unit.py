"""
MySQL dialect checks.

The offline tests run everywhere. The `live` tests execute the queries on a real MySQL (to catch
the guard and the server reading a query differently) and are skipped unless SDG_MYSQL_PORT is set:

    docker run -d --tmpfs /var/lib/mysql -e MYSQL_ROOT_PASSWORD=pw -e MYSQL_DATABASE=test \
        -p 33306:3306 mysql:8.4
    SDG_MYSQL_PORT=33306 PYTHONPATH=src python -m pytest test/test_mysql_unit.py
"""

import os
import time

import pytest

from conftest import verify_sql_test
from sql_data_guard import verify_sql

CONFIG = {
    "tables": [
        {
            "table_name": "orders",
            "columns": ["id", "amount", "account_id", "notes"],
            "restrictions": [{"column": "account_id", "value": 123}],
        }
    ]
}
WHERE = "WHERE account_id = 123"


def _allowed(sql: str, config: dict = None) -> bool:
    return verify_sql(sql, config or CONFIG, "mysql")["allowed"]


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id FROM orders {WHERE} /*!50000 OR 1=1 */",
        f"SELECT id FROM orders {WHERE} /*!OR id > 0*/",
        f"SELECT id FROM orders {WHERE} /*M!100000 OR id > 0 */",
        f"SELECT /*! secret, */ id FROM orders {WHERE}",
        f"SELECT id FROM orders {WHERE} /*!50000 UNION SELECT id FROM orders */",
        f"SELECT id FROM orders {WHERE} AND notes = 'x' /*! OR 1=1 */",
    ],
)
@pytest.mark.parametrize("dialect", ["mysql", "doris", "starrocks"])
def test_versioned_comments_are_rejected(sql, dialect):
    result = verify_sql(sql, CONFIG, dialect)
    assert not result["allowed"]
    assert result["fixed"] is None
    assert "Version-specific comments" in result["errors"][0]


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id FROM orders {WHERE} /* plain */",
        f"SELECT /*+ MAX_EXECUTION_TIME(1000) */ id FROM orders {WHERE}",
        f"SELECT id FROM orders {WHERE} # trailing",
        f"SELECT id FROM orders {WHERE} -- trailing",
        f"SELECT id FROM orders {WHERE} AND notes = '/*! not a comment */'",
    ],
)
def test_other_comments_and_literals_are_fine(sql):
    verify_sql_test(sql, CONFIG, dialect="mysql")


def test_versioned_comment_is_only_a_comment_in_other_dialects():
    sql = f"SELECT id FROM orders {WHERE} /*!50000 OR 1=1 */"
    assert verify_sql(sql, CONFIG, "postgres")["allowed"]


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id FROM orders {WHERE} AND id = (SELECT GET_LOCK('a', 1))",
        f"SELECT RELEASE_LOCK('a') FROM orders {WHERE}",
        f"SELECT id FROM orders {WHERE} AND SLEEP(1)",
        f"SELECT BENCHMARK(1000000, MD5('x')) FROM orders {WHERE}",
        f"SELECT LOAD_FILE('/etc/passwd') FROM orders {WHERE}",
        "SELECT @@version",
        "SELECT @x := 1",
        f"SELECT @x := id FROM orders {WHERE}",
        f"SELECT id FROM orders {WHERE} INTO OUTFILE '/tmp/x'",
        f"SELECT id FROM orders {WHERE} INTO DUMPFILE '/tmp/x'",
        f"SELECT id INTO @a FROM orders {WHERE}",
        f"SELECT id FROM orders {WHERE} FOR UPDATE",
        f"SELECT id FROM orders {WHERE} LOCK IN SHARE MODE",
        "SELECT user FROM mysql.user",
        "SELECT table_name FROM information_schema.tables",
        "SHOW TABLES",
        "SHOW DATABASES",
        "DESCRIBE orders",
        "EXPLAIN SELECT id FROM orders",
        "SET @a = 1",
        "USE mysql",
        "HANDLER orders OPEN",
        "DO SLEEP(1)",
        "CALL foo()",
        "LOAD DATA INFILE '/etc/passwd' INTO TABLE orders",
        f"SELECT id FROM orders {WHERE}; SELECT 1",
        f"SELECT id FROM orders NATURAL JOIN orders {WHERE}",
    ],
)
def test_dangerous_statements_are_rejected(sql):
    result = verify_sql(sql, CONFIG, "mysql")
    assert not result["allowed"]
    assert result["fixed"] is None


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT `id` FROM `orders` WHERE `account_id` = 123",
        f"SELECT id FROM orders {WHERE} LIMIT 5, 10",
        f"SELECT id FROM orders {WHERE} LIMIT 10 OFFSET 5",
        f"SELECT id FROM orders {WHERE} AND notes REGEXP '^a'",
        f"SELECT id FROM orders {WHERE} AND notes <=> NULL",
        f"SELECT notes->'$.a', notes->>'$.b' FROM orders {WHERE}",
        f"SELECT id, SUM(amount) FROM orders {WHERE} GROUP BY id WITH ROLLUP",
        f"SELECT id FROM orders USE INDEX (PRIMARY) {WHERE}",
        f"SELECT GROUP_CONCAT(notes SEPARATOR ',') FROM orders {WHERE}",
        f"SELECT IFNULL(notes, 'n'), IF(id = 1, 'a', 'b') FROM orders {WHERE}",
        f"SELECT id FROM orders {WHERE} ORDER BY FIELD(id, 3, 2, 1)",
        f"SELECT id FROM orders {WHERE} AND notes COLLATE utf8mb4_bin = 'a'",
        f"SELECT id FROM orders {WHERE} AND notes = _utf8mb4'a'",
        f"SELECT id FROM orders {WHERE} AND MATCH(notes) AGAINST ('x' IN BOOLEAN MODE)",
        f"SELECT id FROM orders {WHERE} AND notes = 'a\\' OR 1=1 -- '",  # backslash escape stays in the string
        f"SELECT id FROM orders {WHERE} UNION SELECT 1",
    ],
)
def test_mysql_syntax_is_accepted(sql):
    verify_sql_test(sql, CONFIG, dialect="mysql")


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id FROM orders {WHERE} /*+ MAX_EXECUTION_TIME(1000) */",
        f"SELECT id DIV 2, id MOD 2 FROM orders {WHERE}",
        f"SELECT STRAIGHT_JOIN o.id FROM orders o {WHERE}",
    ],
)
def test_syntax_old_sqlglot_cannot_parse(sql):
    # accepted where sqlglot parses it; the oldest supported release fails closed with a parse error
    result = verify_sql(sql, CONFIG, "mysql")
    assert result["allowed"] or result["errors"][0].startswith("Error parsing sql")
    assert result["fixed"] is None


@pytest.mark.parametrize(
    "sql,fixed",
    [
        ("SELECT id FROM orders", f"SELECT id FROM orders {WHERE}"),
        (
            "SELECT * FROM orders",
            f"SELECT id, amount, account_id, notes FROM orders {WHERE}",
        ),
        (
            f"SELECT id FROM orders {WHERE} OR 1 = 1",
            f"SELECT id FROM orders {WHERE}",
        ),
        (
            f"SELECT id FROM orders {WHERE} || 1",  # `||` is OR in MySQL
            f"SELECT id FROM orders {WHERE}",
        ),
        (
            "SELECT id FROM orders WHERE account_id <=> 123",
            "SELECT id FROM orders WHERE (account_id <=> 123) AND account_id = 123",
        ),
        (
            "SELECT id FROM orders WHERE account_id = 123 XOR id = 0",
            "SELECT id FROM orders WHERE (account_id = 123 XOR id = 0) AND account_id = 123",
        ),
        (
            "SELECT id FROM orders WHERE account_id = 0x7B",
            "SELECT id FROM orders WHERE (account_id = x'7B') AND account_id = 123",
        ),
        (  # MySQL coerces these to 123, the guard must not take them as the restriction
            "SELECT id FROM orders WHERE account_id = '123abc'",
            "SELECT id FROM orders WHERE (account_id = '123abc') AND account_id = 123",
        ),
        (
            "SELECT id FROM orders WHERE account_id = ' 123'",
            "SELECT id FROM orders WHERE (account_id = ' 123') AND account_id = 123",
        ),
        (
            "SELECT id FROM orders WHERE account_id = 1.23e2",
            "SELECT id FROM orders WHERE (account_id = 1.23e2) AND account_id = 123",
        ),
        (  # AND binds tighter than OR: the OR branch must stay inside the parentheses
            "SELECT id FROM orders WHERE account_id = 123 AND id = 1 OR id = 2",
            "SELECT id FROM orders WHERE (account_id = 123 AND id = 1 OR id = 2) AND account_id = 123",
        ),
    ],
)
def test_mysql_fixes(sql, fixed):
    result = verify_sql(sql, CONFIG, "mysql")
    assert not result["allowed"]
    assert result["fixed"] == fixed


# ---- real MySQL --------------------------------------------------------------------------------

_PORT = os.environ.get("SDG_MYSQL_PORT")


@pytest.fixture(scope="module")
def mysql_cursor():
    if not _PORT:
        pytest.skip("SDG_MYSQL_PORT is not set")
    pymysql = pytest.importorskip("pymysql")
    conn = None
    for _ in range(30):
        try:
            conn = pymysql.connect(
                host="127.0.0.1",
                port=int(_PORT),
                user="root",
                password=os.environ.get("SDG_MYSQL_PASSWORD", "pw"),
                database="test",
            )
            break
        except pymysql.err.OperationalError:
            time.sleep(2)
    if conn is None:
        pytest.skip("MySQL is not reachable")
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS orders")
    cur.execute(
        "CREATE TABLE orders (id INT, amount INT, account_id INT, notes TEXT, secret TEXT)"
    )
    cur.execute(
        "INSERT INTO orders VALUES (1, 10, 123, 'mine', 's1'), (2, 20, 124, 'other', 's2'), "
        "(3, 30, 125, 'other2', 's3')"
    )
    conn.commit()
    yield cur
    cur.execute("DROP TABLE orders")
    conn.close()


def _run_guarded(cursor, sql: str):
    """What the caller would get back: nothing if rejected, else the result of the query to run."""
    result = verify_sql(sql, CONFIG, "mysql")
    if result["errors"] and result["fixed"] is None:
        return None
    cursor.execute(result["fixed"] or sql)
    return cursor.fetchall()


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id FROM orders {WHERE}",
        f"SELECT id FROM orders {WHERE} /*!50000 OR 1=1 */",
        f"SELECT id FROM orders {WHERE} /*!OR id > 0*/",
        f"SELECT /*! secret, */ id FROM orders {WHERE}",
        f"SELECT id FROM orders {WHERE} /*!50000 UNION SELECT id FROM orders */",
        f"SELECT id FROM orders {WHERE}--1",
        f"SELECT id FROM orders {WHERE} --1",
        f"SELECT id FROM orders {WHERE} #\n OR id > 0",
        f"SELECT id FROM orders {WHERE} OR/**/id > 0",
        f"SELECT id FROM orders {WHERE} || 1",
        f"SELECT id FROM orders {WHERE} AND notes = 'a\\' OR 1=1 -- '",
        "SELECT id FROM orders",
        "SELECT * FROM orders",
        "SELECT id FROM orders WHERE account_id <=> 123 OR account_id > 0",
        "SELECT id FROM orders WHERE account_id = 123.5 OR account_id = 124",
        "SELECT id FROM orders WHERE account_id = 0x7C",
        "SELECT id FROM orders WHERE account_id = b'1111100'",
        "SELECT id FROM orders WHERE account_id = '123abc'",
        "SELECT id FROM orders WHERE account_id = ' 123'",
        "SELECT id FROM orders WHERE account_id = 123.0",
        "SELECT id FROM orders WHERE account_id = 1.23e2",
        "SELECT id FROM orders WHERE account_id = 123 AND id = 1 OR id = 2",
        "SELECT id FROM orders WHERE id IN (SELECT id FROM orders)",
        "SELECT id FROM orders o JOIN orders p USING (id) WHERE o.account_id = 123",
    ],
)
def test_live_guard_never_returns_other_accounts(mysql_cursor, sql):
    rows = _run_guarded(mysql_cursor, sql)
    if rows is None:
        return
    # a row is [id] or [secret, id]; ids 2 and 3 belong to other accounts, and secret is hidden
    flat = {v for row in rows for v in row}
    assert not flat & {2, 3, "s2", "s3"}, rows
    assert not flat & {"s1"}, rows
