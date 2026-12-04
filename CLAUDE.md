# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

sql-data-guard is a safety layer for LLM-generated SQL. `verify_sql(sql, config, dialect)` (in `src/sql_data_guard/sql_data_guard.py`) parses a query with **sqlglot**, checks it against a JSON config of allowed tables/columns/row restrictions, and returns `{allowed, errors, fixed, risk}`. `fixed` is a rewritten query when the problems are fixable (disallowed SELECT columns dropped, `*` expanded, static conditions like `1=1` removed, missing restriction predicates injected). The only runtime dependency is `sqlglot`, bounded in `pyproject.toml`/`requirements.txt`; CI tests the oldest and newest allowed version, so check both when touching parsing code.

## Commands

Use the repo's `venv/` (or any env with `requirements.txt` + `test/test.requirements.txt`).

```sh
# all unit tests (what CI runs)
PYTHONPATH=src python -m pytest --color=yes test/*_unit.py

# single file / single test
PYTHONPATH=src python -m pytest test/test_sql_guard_unit.py -k "test_name"
```

- Test files are named `*_unit.py` (not `test_*.py` only), so pass them explicitly or by glob. `test_sql_guard_llm.py` needs AWS Bedrock credentials and is manual-only.
- Tests import `conftest.verify_sql_test`, which asserts exact `errors`, `fixed`, `risk` and can execute the (fixed) SQL against a sqlite/duckdb connection.
- Lint/types (CI runs both): `ruff check src test` and `mypy` (type-check with the oldest supported sqlglot, `pip install sqlglot==25.20.1`: newer releases change the type hierarchy). Coverage: add `--cov` to the pytest command (minimum 90%). Versions come from git tags (`pyproject.toml` has a placeholder version patched by the publish workflow).
- Work happens directly on the `dev` branch; `main` is the release branch.

## Architecture

The verification pipeline lives in `src/sql_data_guard/` and spans several modules:

- `sql_data_guard.py` – entry point and the recursive walk. `verify_sql` checks the config, length (`max_length`, default 10,000), parses with `sqlglot.parse` (more than one statement is rejected), rejects DML/DDL/commands, then `_verify_query_statement` recurses through unions, CTEs, FROM/JOIN subqueries, SELECT subqueries, WHERE subqueries and ORDER/GROUP/HAVING subqueries. The AST is mutated in place and `fixed` is `parsed.sql()` at the end.
- `verification_context.py` – per-call state: errors, a `can_fix` flag, risk scores (averaged), `dynamic_tables` (CTE/subquery/lateral aliases and their columns) and `cte_names` (the only dynamic names that may be referenced as a table).
- `restriction_verification.py` – checks that each configured restriction appears among the top-level AND conjuncts of WHERE and injects the missing ones. Comparisons are numeric.
- `restriction_validation.py` – validates the config's restriction operations; raises `UnsupportedRestrictionError` / `ValueError`, which `verify_sql` turns into an error result.
- `column_masking.py` – validation and lookup of per-table `column_masks`; the SELECT-clause code rewrites a directly selected masked column and rejects every other use of it.
- `resource_locations.py` – locations (`FROM 's3://…'`, DuckDB `read_parquet(...)`) approved through `allowed_schemes` + `resources`: strict URI parsing (no `?`, `%`, `..`, `[`...), segment-boundary coverage, glob directory rule. The walk diverts location sources in `_get_from_clause_tables` (`_location_kind` / `_verify_location_source`). Dialect knowledge (readers, file-name suffixes, denied reader options) is data in `location_sources.py`, per sqlglot dialect, never per engine deployment (no Athena/MotherDuck-specific rules); `None` gets every rejection rule and no reader and registers them as dynamic tables with `WILDCARD` columns. `_verify_functions` exempts a registered reader only as a FROM source; one the walk never reaches is rejected afterwards (`pending_location_functions`). An unqualified column justified only by a `WILDCARD` source is rejected when a visible column-level table could resolve it (`_unqualified_wildcard_column_allowed`).
- `config_suggestion.py` – `suggest_config` / `merge_config`. The walk records structured table/column violations (`VerificationContext.add_violation`, collected through `_verify_sql(..., violations=[...])`); `suggest_config` loops verify → add what is missing → verify (new tables are seeded with a placeholder column, as a configured table must have columns) and finally re-verifies the merged config, returning `None` if the query is still rejected. It must never suggest anything beyond `tables`/`columns`, `databases` (a missing database, when the config has a `databases` list) and `resources` (a `resource` violation with a `uri`; `uri: None` means not approvable); violations of another type (`catalog`) make it return `None`. It never touches `allowed_schemes`.
- `verification_utils.py` – `split_to_expressions`, `find_direct` (direct children only; prefer it over `find`, which searches nested subqueries too), and `table_matches` (name plus optional `database_name` match).

Key semantics to keep in mind:
- `add_error(msg, can_fix, risk)`: a `can_fix=False` error means `fixed` is `None` and the query is simply rejected. Disallowed columns in SELECT are fixable (removed); disallowed columns in WHERE/JOIN/GROUP BY/HAVING/ORDER BY are not.
- The column allow-list applies to every clause, not just SELECT (`_verify_other_clauses_columns`). Tests that filter on a column must include it in the test config's `columns`; note that adding a column to a config also changes `SELECT *` expansion.
- Functions are checked against a default deny-list plus `config["blocked_functions"]`, and `config["allowed_functions"]` when set (`_verify_functions`); `force_limit` caps the outermost query's rows (`_enforce_force_limit`); `databases`, `strict_database` and `catalog_name` are checked per table reference in `_verify_from_tables` (`table_matches` compares the catalog, the top-level `catalog_name` is copied into each table by `_effective_config`). `validate_config` is the config check `verify_sql` runs first. With `allow_metadata`, SHOW/DESCRIBE go to `metadata_statements.py` (a strict whitelist: SHOW is matched on the tokens after SHOW, since most dialects do not parse it; DESCRIBE on sqlglot's `Describe`) and `_verify_metadata`, which reuses `_verify_table_reference` (the per-table check of `_verify_from_tables`).
- `VerificationContext` keeps scope stacks (CTE names, dynamic-table sources, real tables). Qualified columns resolve through the table scopes innermost-first, so correlated sub-queries are checked against the table they really refer to; derived tables/LATERAL bodies are verified with their sibling tables in scope.
- `result["errors"]` is a sorted list. `verify_sql` never raises: unexpected errors become a rejection.
- `test/test_bypass_unit.py` holds adversarial scenarios executed against seeded sqlite data (fails if forbidden data comes back). Add new bypass attempts there (location ones in `test/test_bypass_resources_unit.py`, which runs DuckDB on local `file://` data); list unfixed ones in its `_KNOWN_*` tables as strict xfails. It also fails when a rejection comes only from the internal-error fallback, or a `fixed` rewrite no longer runs. `test/test_bypass_policies_unit.py` does the same for IN/BETWEEN/comparison restrictions, masks, `database_name`, `force_limit` and function lists on sqlite and duckdb, and compares results on two databases that differ only in hidden data (so inference oracles fail too).

Integrations built on the library:
- `rest/sql_data_guard_rest.py` – Flask `POST /verify-sql`; the client supplies the policy config, so it is not an enforcement point for untrusted callers. Optional bearer token via `APP_API_TOKEN`. The image runs it with gunicorn (`rest/gunicorn.conf.py`); `python sql_data_guard_rest.py` is the Flask development server, for local use only. The `Dockerfile` copies this file from the repo but installs the **library from PyPI** (pinned to the released version by the workflow), so this file must keep working with older library releases (for example `errors` was a set up to 0.1.9).
- `mcpwrapper/mcp_wrapper.py` – stdio proxy that runs a real MCP server in Docker (`wrapper.Dockerfile`; examples in `examples/`, guide in `docs/mcp-wrapper.md`). `SqlGuardProxy` holds the decisions (testable without Docker, see `test/test_mcp_wrapper_unit.py`): `mcp-tools` are verified, `passthrough-tools` forwarded, every other tool refused; a query that cannot be repaired is answered by the wrapper and never reaches the server; the verified message is the one forwarded. Keep it a single file: the image copies it standalone, and `docker` is imported lazily.
- `plugins/dify/` – Dify tool plugin wrapping `verify_sql`; pins a published `sql_data_guard` version, so library changes do not reach it until released. Its tests (`test/test_dify_plugin_unit.py`) stub the Dify SDK, so the SDK is not a project dependency. `manifest.yaml` `version` is the plugin version; `meta.version` is the manifest format version and stays.

## Release

Push a git tag `vX.Y.Z`; `pypi-publish.yaml` patches the version, publishes to TestPyPI then PyPI. Docker images and the Dify plugin have their own workflows in `.github/workflows/`. User-visible and breaking changes go in `CHANGELOG.md`.
