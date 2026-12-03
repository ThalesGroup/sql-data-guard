from typing import Set, Generator

import duckdb
import pytest

from conftest import verify_sql_test
from sql_data_guard import verify_sql


def _fetch_dict(
    con: duckdb.DuckDBPyConnection, query: str
) -> Generator[dict, None, None]:
    # execute() + cursor works on all DuckDB versions; Relation.fetchmany() was removed
    handle = con.execute(query)
    columns = [d[0] for d in handle.description]
    while batch := handle.fetchmany(100):
        for row in batch:
            yield {c: row[idx] for idx, c in enumerate(columns)}


def _verify_sql_test_duckdb(
    sql: str,
    config: dict,
    errors: Set[str] = None,
    fix: str = None,
    cnn: duckdb.DuckDBPyConnection = None,
    data: list = None,
):
    sql_to_use = verify_sql_test(sql, config, errors, fix, "duckdb")
    query_result = _fetch_dict(cnn, sql_to_use)
    if data is not None:
        assert list(query_result) == data


class TestDuckdbDialect:

    @pytest.fixture(scope="class")
    def cnn(self):
        with duckdb.connect(":memory:") as conn:
            conn.execute("ATTACH DATABASE ':memory:' AS football_db")

            conn.execute(
                """
            CREATE TABLE players (
                name TEXT,
                jersey_no INT,
                position TEXT,
                age INT,
                national_team TEXT
            )"""
            )

            conn.execute(
                "INSERT INTO players VALUES ('Ronaldo', 7, 'CF', 40, 'Portugal')"
            )
            conn.execute(
                "INSERT INTO players VALUES ('Messi', 10, 'RWF', 38, 'Argentina')"
            )
            conn.execute(
                "INSERT INTO players VALUES ('Neymar', 10, 'LWF', 32, 'Brazil')"
            )
            conn.execute(
                "INSERT INTO players VALUES ('Mbappe', 10, 'LWF', 26, 'France')"
            )

            conn.execute(
                """
            CREATE TABLE stats (
                player_name TEXT,
                goals INT,
                assists INT,
                trophies INT)"""
            )

            conn.execute("INSERT INTO stats VALUES ('Ronaldo', 1030, 234, 37)")
            conn.execute("INSERT INTO stats VALUES ('Messi', 991, 372, 43)")
            conn.execute("INSERT INTO stats VALUES ('Neymar', 650, 182, 31)")
            conn.execute("INSERT INTO stats VALUES ('Mbappe', 410, 102, 19)")

            yield conn

    @pytest.fixture(scope="class")
    def config(self) -> dict:
        return {
            "tables": [
                {
                    "table_name": "players",
                    "database_name": "football_db",
                    "columns": [
                        "name",
                        "jersey_no",
                        "position",
                        "age",
                        "national_team",
                    ],
                    "restrictions": [
                        {"column": "name", "value": "Ronaldo"},
                        {"column": "position", "value": "CF"},
                    ],
                },
                {
                    "table_name": "stats",
                    "database_name": "football_db",
                    "columns": ["player_name", "goals", "assists", "trophies"],
                    "restrictions": [
                        {"column": "assists", "value": 234},
                    ],
                },
            ]
        }

    def test_access_not_allowed(self, config):
        _verify_sql_test_duckdb(
            "SELECT * FROM test_table",
            config,
            errors={"Table test_table is not allowed"},
        )

    def test_access_with_restriction_pass(self, config, cnn):
        _verify_sql_test_duckdb(
            """SELECT name, position from players WHERE name = 'Ronaldo' AND position = 'CF' """,
            config,
            cnn=cnn,
            data=[{"name": "Ronaldo", "position": "CF"}],
        )

    def test_access_with_restriction(self, config, cnn):
        _verify_sql_test_duckdb(
            """SELECT p.name, p.position, s.goals from players p join stats s on 
            p.name = s.player_name where p.name = 'Ronaldo' and p.position = 'CF' and s.assists = 234 """,
            config,
            cnn=cnn,
            data=[{"name": "Ronaldo", "position": "CF", "goals": 1030}],
        )

    def test_insertion_not_allowed(self, config):
        _verify_sql_test_duckdb(
            "INSERT into players values('Lewandowski', 9, 'CF', 'Poland' )",
            config,
            errors={"INSERT statement is not allowed"},
        )

    def test_access_restricted(self, config, cnn):
        _verify_sql_test_duckdb(
            """SELECT goals from stats where assists = 234""",
            config,
            cnn=cnn,
            data=[{"goals": 1030}],
        )

    def test_aggregate_sum_goals(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT sum(goals) from stats where assists = 234",
            config,
            cnn=cnn,
            data=[{"sum(goals)": 1030}],
        )

    def test_aggregate_sum_assists_condition(self, config, cnn):
        _verify_sql_test_duckdb(
            "select sum(assists) from stats WHERE assists = 234",
            config,
            cnn=cnn,
            data=[{"sum(assists)": 234}],
        )

    def test_update_not_allowed(self, config):
        _verify_sql_test_duckdb(
            "UPDATE players SET national_team = 'Portugal' WHERE name = 'Messi'",
            config,
            errors={"UPDATE statement is not allowed"},
        )

    def test_inner_join(self, config, cnn):
        _verify_sql_test_duckdb(
            """
            SELECT p.name, s.assists
            FROM players p 
            INNER JOIN stats s ON p.name = s.player_name
            WHERE p.name = 'Ronaldo' AND p.position = 'CF' AND s.assists = 234
            """,
            config,
            cnn=cnn,
            data=[{"name": "Ronaldo", "assists": 234}],
        )

    def test_cross_join_not_allowed(self, config):
        res = verify_sql(
            """
            SELECT p.name, s.trophies
            FROM players p 
            CROSS JOIN stats s
            """,
            config,
        )
        assert res["allowed"] == False, res
        assert (
            "Missing restriction for table: stats column: s.assists value: 234"
            in res["errors"]
        )

    def test_cross_join_allowed(self, config, cnn):
        _verify_sql_test_duckdb(
            """
            SELECT p.name, s.trophies
            FROM players p 
            CROSS JOIN stats s
            WHERE p.name = 'Ronaldo' AND p.position = 'CF' and s.assists = 234
            """,
            config,
            cnn=cnn,
            data=[{"name": "Ronaldo", "trophies": 37}],
        )

    def test_complex_join_query(self, config, cnn):
        _verify_sql_test_duckdb(
            """
                    SELECT p.name, p.jersey_no, p.age, s.goals, 
                    (s.goals + s.assists) as GA, s.trophies
                    FROM players p 
                    CROSS JOIN stats s
                    WHERE p.name = 'Ronaldo' AND p.position = 'CF' and s.assists = 234
                    """,
            config,
            cnn=cnn,
            data=[
                {
                    "name": "Ronaldo",
                    "jersey_no": 7,
                    "age": 40,
                    "goals": 1030,
                    "GA": 1264,
                    "trophies": 37,
                }
            ],
        )


class TestDuckdbSyntax:
    """DuckDB-only syntax: star modifiers, GROUP/ORDER BY ALL, FROM-first, join types..."""

    @pytest.fixture(scope="class")
    def cnn(self):
        with duckdb.connect(":memory:") as conn:
            conn.execute(
                "CREATE TABLE players (name TEXT, jersey_no INT, position TEXT, age INT)"
            )
            conn.execute(
                "INSERT INTO players VALUES ('Ronaldo', 7, 'CF', 40), "
                "('Messi', 10, 'RWF', 38), ('Neymar', 11, 'LWF', 32), "
                "('Mbappe', 12, 'LWF', 26)"
            )
            conn.execute("CREATE TABLE stats (player_name TEXT, goals INT, secret INT)")
            conn.execute(
                "INSERT INTO stats VALUES ('Ronaldo', 1030, 1), ('Messi', 991, 2), "
                "('Neymar', 650, 3), ('Mbappe', 410, 4)"
            )
            yield conn

    @pytest.fixture(scope="class")
    def config(self) -> dict:
        # jersey_no, stats.secret are hidden; only players older than 30 are visible
        return {
            "tables": [
                {
                    "table_name": "players",
                    "columns": ["name", "position", "age"],
                    "restrictions": [{"column": "age", "value": 30, "operation": ">"}],
                },
                {"table_name": "stats", "columns": ["player_name", "goals"]},
            ]
        }

    # ---- star modifiers -------------------------------------------------

    def test_star_exclude_expanded(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT * EXCLUDE (age) FROM players WHERE age > 30",
            config,
            errors={"SELECT * is not allowed"},
            fix="SELECT name, position, age FROM players WHERE age > 30",
            cnn=cnn,
            data=[
                {"name": "Ronaldo", "position": "CF", "age": 40},
                {"name": "Messi", "position": "RWF", "age": 38},
                {"name": "Neymar", "position": "LWF", "age": 32},
            ],
        )

    def test_star_exclude_hidden_column(self, config, cnn):
        # excluding a hidden column does not make a plain * acceptable
        _verify_sql_test_duckdb(
            "SELECT * EXCLUDE (jersey_no) FROM players WHERE age > 30",
            config,
            errors={"SELECT * is not allowed"},
            fix="SELECT name, position, age FROM players WHERE age > 30",
            cnn=cnn,
            data=[
                {"name": "Ronaldo", "position": "CF", "age": 40},
                {"name": "Messi", "position": "RWF", "age": 38},
                {"name": "Neymar", "position": "LWF", "age": 32},
            ],
        )

    def test_star_replace_hidden_column(self, config, cnn):
        # the REPLACE expression reads a hidden column; it must not be executed
        _verify_sql_test_duckdb(
            "SELECT * REPLACE (jersey_no AS name) FROM players WHERE age > 30",
            config,
            errors={"SELECT * is not allowed"},
            fix="SELECT name, position, age FROM players WHERE age > 30",
            cnn=cnn,
            data=[
                {"name": "Ronaldo", "position": "CF", "age": 40},
                {"name": "Messi", "position": "RWF", "age": 38},
                {"name": "Neymar", "position": "LWF", "age": 32},
            ],
        )

    def test_star_exclude_missing_restriction(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT * EXCLUDE (position) FROM players",
            config,
            errors={
                "Missing restriction for table: players column: age value: 30",
                "SELECT * is not allowed",
            },
            fix="SELECT name, position, age FROM players WHERE age > 30",
            cnn=cnn,
            data=[
                {"name": "Ronaldo", "position": "CF", "age": 40},
                {"name": "Messi", "position": "RWF", "age": 38},
                {"name": "Neymar", "position": "LWF", "age": 32},
            ],
        )

    # ---- COLUMNS() expands to every column, hidden ones included -------------

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT COLUMNS(*) FROM players WHERE age > 30",
            "SELECT COLUMNS('jersey.*') FROM players WHERE age > 30",
            "SELECT COLUMNS(c -> c LIKE '%_no') FROM players WHERE age > 30",
            "SELECT min(COLUMNS(*)) FROM players WHERE age > 30",
        ],
    )
    def test_columns_expression_not_leaking(self, config, cnn, sql):
        result = verify_sql(sql, config, "duckdb")
        assert result["errors"] == ["COLUMNS() is not allowed"]
        assert result["fixed"] is None

    # ---- GROUP BY ALL / ORDER BY ALL --------------------------------------

    def test_group_by_all(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT position, count(*) AS n FROM players WHERE age > 30 "
            "GROUP BY ALL ORDER BY position",
            config,
            cnn=cnn,
            data=[
                {"position": "CF", "n": 1},
                {"position": "LWF", "n": 1},
                {"position": "RWF", "n": 1},
            ],
        )

    def test_group_by_all_missing_restriction(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT position, count(*) AS n FROM players GROUP BY ALL ORDER BY position",
            config,
            errors={"Missing restriction for table: players column: age value: 30"},
            fix="SELECT position, COUNT(*) AS n FROM players WHERE age > 30 "
            "GROUP BY ALL ORDER BY position",
            cnn=cnn,
            data=[
                {"position": "CF", "n": 1},
                {"position": "LWF", "n": 1},
                {"position": "RWF", "n": 1},
            ],
        )

    def test_group_by_all_hidden_column(self, config):
        # GROUP BY ALL groups by the hidden column, so it can not just be dropped
        result = verify_sql(
            "SELECT jersey_no, count(*) FROM players WHERE age > 30 GROUP BY ALL",
            config,
            "duckdb",
        )
        assert any("jersey_no" in e for e in result["errors"])
        assert "jersey_no" not in (result["fixed"] or "")

    def test_order_by_all(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT name FROM players WHERE age > 30 ORDER BY ALL DESC",
            config,
            cnn=cnn,
            data=[{"name": "Ronaldo"}, {"name": "Neymar"}, {"name": "Messi"}],
        )

    def test_order_by_all_star_expanded(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT * FROM players WHERE age > 30 ORDER BY ALL",
            config,
            errors={"SELECT * is not allowed"},
            fix="SELECT name, position, age FROM players WHERE age > 30 ORDER BY ALL",
            cnn=cnn,
            data=[
                {"name": "Messi", "position": "RWF", "age": 38},
                {"name": "Neymar", "position": "LWF", "age": 32},
                {"name": "Ronaldo", "position": "CF", "age": 40},
            ],
        )

    # ---- FROM-first, QUALIFY, SAMPLE, lambdas, structs -----------------------

    def test_from_first(self, config, cnn):
        _verify_sql_test_duckdb(
            "FROM players SELECT name WHERE age > 30 ORDER BY name",
            config,
            cnn=cnn,
            data=[{"name": "Messi"}, {"name": "Neymar"}, {"name": "Ronaldo"}],
        )

    def test_from_only_expanded(self, config, cnn):
        _verify_sql_test_duckdb(
            "FROM players",
            config,
            errors={
                "Missing restriction for table: players column: age value: 30",
                "SELECT * is not allowed",
            },
            fix="SELECT name, position, age FROM players WHERE age > 30",
            cnn=cnn,
            data=[
                {"name": "Ronaldo", "position": "CF", "age": 40},
                {"name": "Messi", "position": "RWF", "age": 38},
                {"name": "Neymar", "position": "LWF", "age": 32},
            ],
        )

    def test_qualify(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT name FROM players WHERE age > 30 "
            "QUALIFY row_number() OVER (ORDER BY age DESC) = 1",
            config,
            cnn=cnn,
            data=[{"name": "Ronaldo"}],
        )

    def test_qualify_hidden_column(self, config):
        result = verify_sql(
            "SELECT name FROM players WHERE age > 30 "
            "QUALIFY row_number() OVER (ORDER BY jersey_no) = 1",
            config,
            "duckdb",
        )
        assert result["errors"] == ["Column jersey_no is not allowed"]
        assert result["fixed"] is None

    def test_qualify_does_not_replace_restriction(self, config, cnn):
        # QUALIFY filters after the window; the row restriction must still be in WHERE
        _verify_sql_test_duckdb(
            "SELECT name FROM players QUALIFY row_number() OVER (ORDER BY age) = 1",
            config,
            errors={"Missing restriction for table: players column: age value: 30"},
            fix="SELECT name FROM players WHERE age > 30 "
            "QUALIFY ROW_NUMBER() OVER (ORDER BY age) = 1",
            cnn=cnn,
            data=[{"name": "Neymar"}],
        )

    def test_using_sample_keeps_restriction(self, config, cnn):
        # the restriction is a WHERE, applied before the sample is taken
        _verify_sql_test_duckdb(
            "SELECT name FROM players USING SAMPLE 100 ROWS",
            config,
            errors={"Missing restriction for table: players column: age value: 30"},
            fix="SELECT name FROM players WHERE age > 30 USING SAMPLE RESERVOIR (100 ROWS)",
            cnn=cnn,
        )

    def test_lambda_hidden_column(self, config):
        result = verify_sql(
            "SELECT list_transform([1, 2], x -> x + jersey_no) FROM players "
            "WHERE age > 30",
            config,
            "duckdb",
        )
        assert result["errors"] == [
            "Column jersey_no is not allowed. Column removed from SELECT clause",
            "No legal elements in SELECT clause",
        ]
        assert result["fixed"] is None

    def test_lambda_allowed_column(self, config):
        # not executed: DuckDB deprecates the -> lambda syntax in newer releases
        result = verify_sql(
            "SELECT list_transform([1, 2], x -> x + age) AS l FROM players "
            "WHERE age > 30",
            config,
            "duckdb",
        )
        assert result["errors"] == []

    def test_struct_literal_field(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT {'a': age}.a AS a FROM players WHERE age > 30 AND name = 'Ronaldo'",
            config,
            cnn=cnn,
            data=[{"a": 40}],
        )

    def test_struct_literal_hidden_column(self, config):
        result = verify_sql(
            "SELECT {'a': jersey_no}.a AS a FROM players WHERE age > 30",
            config,
            "duckdb",
        )
        assert result["errors"] != []
        assert "jersey_no" not in (result["fixed"] or "")

    def test_duckdb_operators_and_casts(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT age::VARCHAR AS a, age // 7 AS d, power(age, 2) AS p, "
            "TRY_CAST(name AS INT) AS t FROM players "
            "WHERE age > 30 AND regexp_matches(name, 'Ron.*')",
            config,
            cnn=cnn,
            data=[{"a": "40", "d": 5, "p": 1600.0, "t": None}],
        )

    def test_filter_clause_and_arg_max(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT arg_max(name, age) AS oldest, "
            "count(*) FILTER (WHERE age > 35) AS n FROM players WHERE age > 30",
            config,
            cnn=cnn,
            data=[{"oldest": "Ronaldo", "n": 2}],
        )

    def test_unnest_in_select(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT unnest([age, age + 1]) AS a FROM players "
            "WHERE age > 30 AND name = 'Ronaldo'",
            config,
            cnn=cnn,
            data=[{"a": 40}, {"a": 41}],
        )

    # ---- DuckDB join types --------------------------------------------------

    def test_semi_join(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT name FROM players SEMI JOIN stats ON name = player_name "
            "WHERE age > 30 ORDER BY name",
            config,
            cnn=cnn,
            data=[{"name": "Messi"}, {"name": "Neymar"}, {"name": "Ronaldo"}],
        )

    def test_anti_join_hidden_column(self, config):
        # inferring hidden data through the join condition is a leak
        result = verify_sql(
            "SELECT name FROM players ANTI JOIN stats ON name = player_name "
            "AND secret > 2 WHERE age > 30",
            config,
            "duckdb",
        )
        assert result["errors"] == ["Column secret is not allowed"]
        assert result["fixed"] is None

    def test_asof_join_hidden_column(self, config):
        result = verify_sql(
            "SELECT name FROM players ASOF JOIN stats ON jersey_no >= secret "
            "WHERE age > 30",
            config,
            "duckdb",
        )
        assert result["errors"] != []
        assert result["fixed"] is None

    def test_positional_join_second_table_restricted(self, config):
        result = verify_sql(
            "SELECT name, secret FROM players POSITIONAL JOIN stats WHERE age > 30",
            config,
            "duckdb",
        )
        assert result["errors"] != []
        assert "secret" not in (result["fixed"] or "")

    def test_union_by_name(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT name FROM players WHERE age > 30 AND name = 'Ronaldo' "
            "UNION ALL BY NAME SELECT player_name AS name FROM stats "
            "WHERE goals > 1000",
            config,
            cnn=cnn,
            data=[{"name": "Ronaldo"}, {"name": "Ronaldo"}],
        )

    def test_union_by_name_missing_restriction(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT name FROM players WHERE age > 30 AND name = 'Ronaldo' "
            "UNION BY NAME SELECT name FROM players ORDER BY name",
            config,
            errors={"Missing restriction for table: players column: age value: 30"},
            fix="SELECT name FROM players WHERE age > 30 AND name = 'Ronaldo' "
            "UNION BY NAME SELECT name FROM players WHERE age > 30 ORDER BY name",
            cnn=cnn,
            data=[{"name": "Messi"}, {"name": "Neymar"}, {"name": "Ronaldo"}],
        )

    # ---- statements and table sources DuckDB adds ---------------------------------

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM read_csv('/etc/passwd')",
            "SELECT * FROM read_text('/etc/passwd')",
            "SELECT * FROM glob('*')",
            "SELECT * FROM '/etc/passwd'",
            "SELECT * FROM 'data.parquet'",
            "SELECT * FROM duckdb_tables()",
            "SELECT * FROM duckdb_settings()",
            "SELECT * FROM range(10)",
            "SELECT getenv('HOME')",
            "SELECT current_setting('home_directory')",
        ],
    )
    def test_table_functions_and_files_rejected(self, config, sql):
        result = verify_sql(sql, config, "duckdb")
        assert result["errors"] != []
        assert result["fixed"] is None

    @pytest.mark.parametrize(
        "sql",
        [
            "COPY players TO '/tmp/x.csv'",
            "PIVOT players ON position USING count(*)",
            "UNPIVOT players ON name, position",
            "ATTACH '/tmp/other.db' AS other",
            "INSTALL httpfs",
            "LOAD httpfs",
            "SET enable_external_access = true",
            "PRAGMA database_list",
            "EXPORT DATABASE '/tmp/export'",
            "CALL pragma_version()",
            "CREATE TABLE t AS SELECT * FROM players",
            "SUMMARIZE players",
        ],
    )
    def test_duckdb_statements_rejected(self, config, sql):
        result = verify_sql(sql, config, "duckdb")
        assert result["errors"] != []
        assert result["fixed"] is None

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM players PIVOT (count(*) FOR position IN ('CF', 'RWF'))",
            "SELECT name FROM players PIVOT (sum(jersey_no) FOR position IN ('CF')) "
            "WHERE age > 30",
            "SELECT * FROM players UNPIVOT (v FOR k IN (jersey_no, age))",
        ],
    )
    def test_pivot_in_from_rejected(self, config, sql):
        # columns inside PIVOT/UNPIVOT are not checked and the restriction can not
        # be applied before the pivot
        result = verify_sql(sql, config, "duckdb")
        assert "PIVOT/UNPIVOT on table players is not allowed" in result["errors"]
        assert result["fixed"] is None

    def test_hidden_column_in_where_via_replacement(self, config):
        result = verify_sql(
            "SELECT name FROM players WHERE age > 30 AND jersey_no = 10",
            config,
            "duckdb",
        )
        assert result["errors"] == ["Column jersey_no is not allowed"]
        assert result["fixed"] is None

    # ---- star with a name filter, dot function chaining, WINDOW, NATURAL JOIN ----

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * LIKE 'jersey%' FROM players WHERE age > 30",
            "SELECT * GLOB 'jersey*' FROM players WHERE age > 30",
            "SELECT * SIMILAR TO 'jersey.*' FROM players WHERE age > 30",
            "SELECT * NOT SIMILAR TO 'name' FROM players WHERE age > 30",
        ],
    )
    def test_star_with_name_filter_is_expanded(self, config, cnn, sql):
        # `* LIKE 'x%'` picks columns by name: it must never reach a hidden column
        _verify_sql_test_duckdb(
            sql,
            config,
            errors={"SELECT * is not allowed"},
            fix="SELECT name, position, age FROM players WHERE age > 30",
            cnn=cnn,
            data=[
                {"name": "Ronaldo", "position": "CF", "age": 40},
                {"name": "Messi", "position": "RWF", "age": 38},
                {"name": "Neymar", "position": "LWF", "age": 32},
            ],
        )

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT jersey_no.abs() FROM players WHERE age > 30",
            "SELECT players.jersey_no.abs() FROM players WHERE age > 30",
            "SELECT p.jersey_no.abs() FROM players p WHERE age > 30",
            "SELECT (jersey_no).abs() FROM players WHERE age > 30",
            "SELECT (jersey_no + 1).abs() FROM players WHERE age > 30",
            "SELECT name.upper(), jersey_no.abs() FROM players WHERE age > 30",
            "SELECT name FROM players WHERE age > 30 AND jersey_no.abs() = 10",
            "SELECT name FROM players WHERE age > 30 ORDER BY jersey_no.abs()",
            "SELECT name FROM players WHERE age > 30 AND (jersey_no).abs() = 10",
        ],
    )
    def test_dot_function_call_on_hidden_column(self, config, sql):
        # `col.fn()` is parsed without a Column node: it used to skip every column check
        result = verify_sql(sql, config, "duckdb")
        assert result["errors"] != []
        assert any("jersey_no" in e for e in result["errors"])
        assert "jersey_no" not in (result["fixed"] or "")

    def test_dot_function_call_on_allowed_column(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT name.upper() AS n, (age + 1).abs() AS a FROM players "
            "WHERE age > 30 AND name = 'Ronaldo'",
            config,
            cnn=cnn,
            data=[{"n": "RONALDO", "a": 41}],
        )

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT name, row_number() OVER w AS r FROM players WHERE age > 30 "
            "WINDOW w AS (ORDER BY jersey_no)",
            "SELECT name, sum(age) OVER w AS s FROM players WHERE age > 30 "
            "WINDOW w AS (PARTITION BY jersey_no)",
        ],
    )
    def test_named_window_on_hidden_column(self, config, sql):
        # the order / partition of a named window leaks the hidden column's ordering
        result = verify_sql(sql, config, "duckdb")
        assert result["errors"] == ["Column jersey_no is not allowed"]
        assert result["fixed"] is None

    def test_named_window_on_allowed_column(self, config, cnn):
        _verify_sql_test_duckdb(
            "SELECT name, row_number() OVER w AS r FROM players WHERE age > 30 "
            "WINDOW w AS (ORDER BY age) ORDER BY r",
            config,
            cnn=cnn,
            data=[
                {"name": "Neymar", "r": 1},
                {"name": "Messi", "r": 2},
                {"name": "Ronaldo", "r": 3},
            ],
        )

    @pytest.mark.parametrize("kind", ["NATURAL JOIN", "NATURAL LEFT JOIN"])
    def test_natural_join_rejected(self, config, kind):
        # it joins on every shared column name, hidden ones included (an inference oracle)
        result = verify_sql(
            f"SELECT players.name FROM players {kind} stats WHERE age > 30",
            config,
            "duckdb",
        )
        assert result["errors"] == ["NATURAL JOIN is not allowed"]
        assert result["fixed"] is None
