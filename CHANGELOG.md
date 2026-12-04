# Changelog

## Unreleased

## 0.3.0 - 2026-12-04

### Security
- DuckDB `POSITIONAL JOIN` and `ASOF JOIN` are rejected when a table with restrictions is joined: they pair rows by position / with the nearest row before the restriction's `WHERE` runs, so the result depended on the rows the restriction hides (for example `orders POSITIONAL JOIN (SELECT ... ) v`, which the guard rewrote and ran).
- An unqualified column in a query with a source whose columns are not checked (a CTE / derived table that kept a `*` with `table_level_access`, or a location) and a column-level table was accepted, although the database resolves it to the table, hidden columns included, when the other source lacks it. It is now rejected unless the table allows the column.
- A FROM name that DuckDB reads as a file (`FROM 'x.csv'`, `FROM 'dir/x.csv'`, `FROM "@stage/x"`) was handled as a table name, and `suggest_config` suggested approving it as a table. Unless a configured table has that name, it is now a location: rejected, and only approvable as a resource.
- MySQL version-specific comments (`/*! ... */`, and MariaDB `/*M! ... */`) are rejected for the MySQL family of dialects (mysql, doris, starrocks). The server executes their content but sqlglot reads them as plain comments, so `WHERE account_id = 123 /*!50000 OR 1=1 */` or `SELECT /*! secret, */ id ...` passed verification and returned rows and columns the policy hides (confirmed on MySQL 8.4). Plain `/* */`, `/*+ hint */`, `#` and `-- ` comments, and `/*!` inside a string literal, are still accepted.
- MySQL `@var := value` (writes session state) is rejected, and `GET_LOCK`, `RELEASE_LOCK`, `RELEASE_ALL_LOCKS`, `IS_FREE_LOCK`, `IS_USED_LOCK`, `MASTER_POS_WAIT`, `SOURCE_POS_WAIT` and the GTID wait functions join the default blocked functions (they block or lock the connection).

### Added
- Locations as approvable resources: `allowed_schemes` and `resources` (`[{"uri": "s3://bucket/sales/"}]`) let a query read files/objects directly, for now DuckDB's `FROM 's3://...'` / `FROM '/abs/path'` and its readers (`read_parquet`, `read_csv`, `read_json`... as FROM sources). A URI ending with `/` covers the directory on segment boundaries, any other URI one object; a `*` needs an approved directory containing the path before it. `suggest_config` suggests the exact location (or a glob's directory, never a whole bucket/host) when its scheme is allowed, and `merge_config` accepts `resources`. Without `allowed_schemes`, every location is rejected as before. See "Locations" in `docs/manual.md`.
- `test/test_mysql_unit.py`: MySQL syntax, rejection and fix cases, plus differential tests that run the guarded query on a real MySQL when `SDG_MYSQL_PORT` is set (skipped otherwise).

## 0.2.5 - 2026-12-03

### Fixed
- `SHOW ...` with `allow_metadata` off is again rejected with "SHOW statement is not allowed" on newer sqlglot (30.37), where trino/mysql parse it into a `Show` node and the error became "Could not find a query statement".
- `UNNEST` as the only FROM source (`FROM UNNEST(...) AS t(n)`) was rejected: its column alias was resolved against the policy's tables. UNNEST aliases now work in FROM as they did in a JOIN, and `(VALUES ...) AS h(c)` exposes its column list.
- Struct field access (`l.dns.provider`, `dns.provider`) was read as column `provider` of table `l`/`dns` and dropped from SELECT (silently rewriting the query) or rejected elsewhere. The leading parts that do not name a visible table are now read as the column, and the rest as its fields, so the column allow-list and masks apply to the real column (`dns`).

### Security
- DuckDB `COLUMNS(...)` (`COLUMNS(*)`, `COLUMNS('regex')`, `min(COLUMNS(*))`) expands to every column of the table, hidden ones included, and was accepted. It is now rejected.
- DuckDB `* LIKE 'x%'` / `* GLOB` / `* SIMILAR TO` (a star limited by column name) was not recognised as a star and returned hidden columns. It is expanded to the allowed columns, like `*`.
- DuckDB dot function chaining (`jersey_no.abs()`, `(a + b).abs()`) is parsed without a column node, so the column allow-list, masks and restrictions never saw the column (also in WHERE / ORDER BY, where the "fixed" query kept the condition). The identifiers are now checked as columns (DuckDB or unspecified dialect).
- A named window (`WINDOW w AS (ORDER BY hidden)`) was not checked against the column allow-list; it exposed the ordering or grouping of a hidden column.
- `NATURAL JOIN` is rejected: it joins on every column name the tables share, hidden ones included.
- `PIVOT`/`UNPIVOT` attached to a table in FROM (DuckDB) is rejected: the columns inside it were not checked against the allow-list and the row restriction cannot be applied before the pivot (the rewrite did not run).
- Columns inside the arguments of an `UNNEST` in FROM/JOIN (`CROSS JOIN UNNEST(ARRAY[c.secret])`) were never checked against the column allow-list.

## 0.2.4 - 2026-11-25

### Fixed
- A `VALUES` CTE (`WITH x (c) AS (VALUES ...)`) is accepted on the oldest supported sqlglot (25.20.1) too, where it is parsed as a bare `VALUES` instead of `SELECT * FROM (VALUES ...)` and was rejected with "VALUES statement is not allowed in a WITH clause". Sub-queries inside the rows are still verified. 0.2.3 was tagged but never published because of this.

## 0.2.3 - 2026-11-25

### Fixed
- `SELECT * FROM <cte>` (or over a derived table) was rejected with "SELECT * is not allowed" and "No legal elements in SELECT clause", although the CTE body is verified on its own. `*` is now kept over CTEs and derived tables; a real column-level table in the same FROM is still expanded or rejected as before.
- A `VALUES` CTE (`WITH x (c) AS (VALUES ...)`) was rejected with "SELECT * is not allowed" and "No legal elements in SELECT clause": sqlglot parses it as `SELECT * FROM (VALUES ...)`, which has no table to expand `*` against. Constant rows are now accepted; sub-queries inside the rows are still verified.

## 0.2.2 - 2026-11-12

### Added
- `table_level_access` config option: `columns` becomes optional, and a table without it is approved as a whole, so `SELECT *` / `t.*` are kept on it. Tables that list `columns` (and every masked table) stay column-level. `suggest_config` suggests tables without `columns` in this mode. See the manual, "Table-level access".
- `allow_metadata` config option: allows `SHOW` / `DESCRIBE` schema-discovery statements (`DESCRIBE t`, `SHOW COLUMNS`, `SHOW CREATE TABLE`/`VIEW`, `SHOW TABLES`/`VIEWS`, `SHOW SCHEMAS`/`DATABASES`, `SHOW CATALOGS`, `SHOW PARTITIONS`, `SHOW TBLPROPERTIES`, `DESCRIBE DATABASE`), scoped by the configured tables, `databases`, `strict_database` and `catalog_name`. Other forms stay rejected. Results are not filtered: see the manual, "Metadata statements".

## 0.2.1 - 2026-11-12

### Added
- Database name options: a top-level `databases` allow-list (a table qualified with an unlisted database is rejected, and every `database_name` must be listed), `strict_database` (every table needs a `database_name` and unqualified table references are rejected) and `catalog_name` (top level or per table: the catalog/project of a 3-part name must match). See the manual, "Database names".
- `validate_config(config)`: returns the configuration's problems as a list without verifying a query, to tell a bad configuration from a blocked query.
- `suggest_config` adds missing databases to its delta (`"databases": [...]`) when the configuration has a `databases` list, and `merge_config` merges them. It returns `None` for a catalog mismatch or an unqualified table in strict mode.

### Security
- Restrictions are only satisfied by literal values. `account_id IN (SELECT 999)` counted as satisfying `account_id = 123` (the list of literals was empty), and `region = eu` counted as `region = 'eu'` when a derived table exposed a column named `eu`; both returned other tenants' rows. `account_id = 7 + 1` and `= -123` no longer count as `= 7` / `= 123` either.
- `=`/`IN`/`BETWEEN` conditions are checked against the restriction's operation: with `score < 4`, `WHERE score = 4` (or `IN (3, 4)`, `BETWEEN 0 AND 4`) satisfied it and returned rows outside it. An `=` restriction with several `values` no longer accepts a `BETWEEN` range.
- A CTE named like a configured table no longer gets that table's restrictions added outside its body, nor its columns in a `SELECT *` expansion (the `fixed` query referred to columns the CTE does not have). The body itself is still restricted.
- A column qualified with a CTE/derived-table alias must be one that the alias exposes (`SELECT t.secret FROM (SELECT * FROM orders) t` is reported instead of producing a broken `fixed` query).
- Table names with more than three parts are rejected. `proj.sales.evil.orders` was matched as `proj.sales.orders` (the extra part was ignored), so a query could read a table of another schema.

### Fixed
- Malformed configurations (`columns` that are not strings, `restrictions` that are not a list of objects, a restriction without a `column` or `value`, an `operation` that is not a string, a non-integer `max_length`, a non-string `database_name`...) return a clear configuration error instead of an internal error.
- A parenthesized table in FROM (`FROM (t)`, `FROM (a JOIN b ON ...)`) is rejected with a clear error instead of an internal error.
- `=` restrictions with several `values` add `col IN (...)` (they added invalid SQL `col = 1, 2`), with values escaped for the dialect.
- `col < x` / `col > x` satisfy a `<` / `>` restriction with the same limit (the condition was added a second time), and `col <= 9` satisfies `< 10`.
- `allowed_functions` mode rejected every query with `AND`/`OR` on sqlglot 30 (logical connectors are function nodes there), and `COLLATE` and MySQL `XOR` on every version. They are syntax, not function calls.

### Breaking changes
- Stricter configuration validation: a restriction's `column` must be a plain column name (no `;`, qualifier or expression), `value`s must be numbers, strings or booleans (not lists, `null`, NaN or infinity; `>`/`<`/`>=`/`<=`/`BETWEEN` need numbers, not booleans), `restrictions: null` and `max_length` that is not a positive integer are rejected. These configurations were accepted before, and either crashed or added conditions that could not work.

## 0.2.0 - 2026-11-11

### Added
- `suggest_config(sql, config, dialect)` and `merge_config(config, delta)`: compute the table/column additions a rejected query needs, and apply them to a copy of the configuration (see the manual, "Suggesting configuration changes"). `suggest_config` returns `None` when widening the allow-list cannot make the query acceptable, and its result is verified with `verify_sql` before it is returned.
- Column masking: `column_masks` per table (`redact` policy). A masked column is returned as a constant under its own name when selected directly, and rejected in every other use.
- `allowed_functions` config option: allow-list mode for functions (deny-list and `blocked_functions` still win). `blocked_functions` and `allowed_functions` must be lists of non-empty strings.
- `force_limit` config option: caps the rows returned by the outermost query (adds, clamps or replaces `LIMIT`, including `LIMIT ALL`/`NULL`/`-1`, expressions and `FETCH FIRST`).

### Security
- MCP wrapper: the rewritten query was always written to an argument called `query`, whatever `arg-name` said. With the postgres example (`arg-name: sql`) a blocked query was still sent to the server unchanged. It is now written to the configured argument.
- MCP wrapper: a query that cannot be repaired is no longer replaced by a `SELECT ... UNION ALL SELECT '<error>'` query. The error texts contain parts of the attacker's query and were pasted into SQL unescaped. The wrapper now answers the client itself and nothing reaches the server.
- MCP wrapper: the message that was verified is the message that is forwarded (re-serialised), and messages with duplicate JSON keys, batches and malformed `tools/call` are refused, so a difference between JSON parsers cannot hide a second query. A repaired query is verified again before it is sent.
- MCP wrapper: tools that are not configured are refused (see Breaking changes), so a second SQL tool such as `write_query` cannot bypass the guard.
- Correlated sub-queries: a column qualified with an enclosing query's table alias (`o.notes`) is now checked against that table. Before, it was accepted if the sub-query's own table allowed a column of that name, giving an inference oracle on a forbidden column. Derived tables and `LATERAL` bodies are verified with the other tables of their FROM clause in scope.
- Reject queries with more than one statement (`SELECT ...; DROP ...`) and empty input.
- Columns used in WHERE, JOIN ON, GROUP BY, HAVING, ORDER BY and QUALIFY are now checked against the allow-list.
- Removed the `sub_select` qualifier bypass. Qualified columns resolve strictly against the table named in FROM.
- Only CTE names can be referenced as tables; a subquery alias can no longer let an unlisted table through.
- A schema/database qualifier on a table must match the configured `database_name`.
- Block dangerous functions (file access, sleep, command execution, etc.). Extend with `blocked_functions` in the config.
- Tokenizer errors no longer raise; they return a rejection. Parse errors no longer log the SQL text.
- Restriction values are escaped for the SQL dialect.
- An outer query no longer inherits the WHERE of a nested CTE/subquery, so its own restrictions are injected.
- A column selected inside a derived table/CTE no longer authorizes itself: aliases are registered after their body is verified, and visible only to the query that uses them.
- `JOIN ... USING (col)` columns are checked against the allow-list (also on the joined table).
- `SELECT ... INTO` and locking clauses (`FOR UPDATE`/`FOR SHARE`) are rejected.
- More functions are blocked by default (`set_config`, `getenv`, `randomblob`, `zeroblob`, `version`, `current_setting`, `sqlite_version`, `UTL_*`/`DBMS_*` packages) and `@@` system variables.
- `verify_sql` fails closed: any unexpected error (deep nesting, malformed config, non-string SQL) returns a rejection instead of raising.
- Duplicate table entries in the config are rejected instead of silently widening the allow-list.
- CTE names are scoped to the query that defines them: a CTE in one subquery no longer makes a real table of the same name usable elsewhere, and a non-recursive CTE cannot read the real table it shadows.
- CTE bodies on set operations (`WITH ... SELECT ... UNION ...`) are verified, and data-modifying CTEs (`WITH x AS (DELETE ...)`) are rejected explicitly.

### Fixed
- Unquoted table and column names match the config case-insensitively (`FROM ORDERS`); quoted names must match exactly.
- Recursive CTEs work again with scoped aliases.
- `<`, `>`, `<=`, `>=` and `BETWEEN` restrictions compare numerically, and `BETWEEN` no longer crashes on non-numeric values.
- Injected conditions use the configured comparison operator instead of always `=`.
- `IN` restrictions accept any non-empty list of numbers or strings.
- An invalid restriction config returns an error result instead of raising `ValueError`.

### Changed
- MCP wrapper: no longer crashes on client responses and notifications (no `method`), server messages without an `id`, log lines that are not JSON, or output chunks that cut a line; validates its configuration at start with a clear message; documented in `docs/mcp-wrapper.md`. The postgres example now uses the `postgres` dialect.
- Dify plugin 0.0.3: the `errors` variable is a sorted list with any library release, input is validated (the policy must be a JSON object, an empty dialect means the default), README and PRIVACY corrected, tests added. The plugin has no telemetry.
- `sqlglot` is now bounded to `>=25.20.1,<31` (the range the test-suite passes on). CI tests the oldest and newest allowed versions, plus an informational job against the newest sqlglot ignoring the bound.
- CI: the full unit suite on Python 3.10-3.14 and on pull requests, coverage (minimum 90%), ruff and mypy; lint and type-check run against the oldest supported sqlglot.
- Release workflow retries the post-publish install instead of sleeping a fixed time, and also runs the bypass scenarios against the published package.
- Docs: `docs/manual.md` is now a full configuration and behavior reference, the README examples show real output (and no longer claim a payload-detection module), `SECURITY.md` and `CONTRIBUTING.md` describe the actual policy and workflow.
- The Python compatibility workflow file is renamed (`python-compatibility-test.yaml`).
- The library logs through its own `sql_data_guard` logger instead of the root logger.
- REST service: bodies that are not JSON objects and wrongly typed fields return 400 instead of 500; optional bearer token (`APP_API_TOKEN`), request size limit, and it binds to `127.0.0.1` unless `APP_HOST` says otherwise (the Docker image sets `0.0.0.0`). An unknown or invalid `dialect` is rejected with a clear error instead of an internal one.
- The REST Docker image runs gunicorn (`gthread` workers, `WEB_CONCURRENCY`/`APP_THREADS`) instead of the Flask development server. gunicorn is installed in the image only; the library's dependencies are unchanged.
- Docker images: built only after a successful PyPI release, from the released commit, pinned to the released library version, tagged with the version (they were tagged `main`/`latest`), and the REST image runs as a non-root user.

### Breaking changes
- MCP wrapper: a `tools/call` for a tool that is in neither `mcp-tools` nor the new `passthrough-tools` list is refused. Add the harmless tools you need (for example `list_tables`) to `passthrough-tools`; the examples are updated. The wrapper's output to the client now contains only JSON-RPC messages (server logs go to standard error), and blocked queries get a tool error (`isError: true`) from the wrapper instead of a result row from the database.
- Python 3.8 and 3.9 are no longer supported (`requires-python >=3.10`). Both are past end of life, and sqlglot 27+ already requires 3.9 or newer, so 3.8 users could not get a current parser. pip keeps installing the last compatible release for them. The CI matrix now covers Python 3.10-3.14.
- Queries that filter, join, group or order by columns outside the allow-list are now rejected.
- `result["errors"]` is a sorted list instead of a set.
- `<`, `>` and `<=` restrictions require a numeric value (as `>=` already did).
