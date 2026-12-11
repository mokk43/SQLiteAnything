# [P1] Keep MySQL string values inert through SQLite translation

> Source spec/ADR: Whole-project security review of HEAD 221720b, findings “Convert MySQL string escapes before executing SQL in SQLite” and “Restore masked SQL literals without recursive substitution”.

## What to build

Applications using MySQL text-protocol driver parameters or binary prepared statements must be able to store and query arbitrary supported string values without changing the meaning of their SQL. Treat decoding, translation and restoration as one complete value-preservation boundary for both MySQL 5.7 and 8.0 services.

This is a high-priority compatibility and data-correctness fix even when every local application is trusted: ordinary parameter values must not change predicates or affect unintended rows.

Decode supported MySQL string-literal syntax and safely bind or re-encode values for SQLite. Restore masked literals in one pass that never processes inserted text again. Prevent collisions between internal placeholders, original SQL identifiers and user values. Keep the server free of third-party runtime dependencies.

## Acceptance criteria

- [x] Reproduce both reported failures against the implementation baseline using isolated test data; record the before/after results.
- [x] A default PyMySQL parameterized predicate containing a quote, backslash and SQL-comment-looking text returns only exact matches; an injection-shaped value cannot broaden its predicate or modify other rows.
- [x] A COM_STMT_EXECUTE predicate with the reported internal-placeholder-shaped first value and comment-shaped second value preserves both values literally and cannot bypass an additional password predicate.
- [x] Round trips cover quotes, doubled quotes, supported backslash escapes, Unicode, empty strings and supported control characters; supported quote modes have an explicit tested interpretation.
- [x] Placeholder-shaped values and identifiers, repeated values and multiple literals cannot collide with restoration or trigger recursive substitution. Existing function translation, quoted identifiers, transactions and prepared-statement types still work.
- [x] Focused translation regressions and real text/binary wire-path tests pass for both advertised MySQL versions. PyMySQL compatibility is verified as a development/test client without adding a server dependency.
- [x] Document the supported literal semantics and any deliberate incompatibility uncovered by the fix.

## Implementation status

Implemented, reviewed and ready to commit on branch `ticket/01-mysql-literal-safety`. The base is `92a1c8e`.

- **Approach.** MySQL string literals are decoded once in `server/mysql/sql.py`. The class `_Literals` replaces them with placeholders whose prefix never occurs in the input SQL. Literals are then restored in one `re.sub` pass as SQLite literals. A string containing NUL is restored as `CAST(X'..' AS TEXT)`. `COM_QUERY`, including PyMySQL client-side interpolation, and `COM_STMT_EXECUTE` both use this path on 5.7 and 8.0.
- **Before and after.** On the baseline, a PyMySQL predicate with the value `' OR 1=1 -- ` returned all rows, and the matching `UPDATE` changed 2 rows. A `COM_STMT_EXECUTE` call with `['__SQLITESTR1__', ' OR 1=1 -- ']` bypassed the password predicate. After the fix, the predicate returns no rows, the `UPDATE` changes 0 rows, and the prepared call returns `[]`. `tests/mysql/test_literals.py` fails on the baseline (117 failures, 64 errors) and passes now.
- **Quote modes.** Parsing always uses MySQL default mode. Assigning `ANSI_QUOTES`, `ANSI` or `NO_BACKSLASH_ESCAPES` to the system variable `sql_mode`, with `=` or `:=`, returns 1231. This is tested.
- **Review fixes.** The upsert conflict target, `SHOW CREATE TABLE`, `DESCRIBE` and `information_schema` defaults, constraint keywords inside quoted defaults, NUL depth and `ALTER` defaults, executable comments, the `sql_mode` guard scope and `:=`, and invalid UTF-8 SQL text all have regression tests. Invalid UTF-8 now returns 1366 instead of being silently replaced.
- **Deliberate incompatibilities.** These are documented in `docs/mysql.md` sections 3.4 and 5:
  - quote modes other than the default;
  - `LIKE '\%'` and `SHOW ... LIKE` escapes;
  - `LENGTH()` of strings that contain NUL;
  - adjacent literal concatenation;
  - `_charset'..'`, `_binary'..'`, `N'..'` and `b'..'` prefixes;
  - non-UTF-8 bytes in text-protocol SQL.
- **Open item.** The 6 new parity cases in `tests/realenv/test_mysql.py` pass on the simulator only. They have not been run against real MySQL 5.7 or 8.0 because Docker was unavailable. Run `python -m tests.realenv.run_compare --targets sim,real --only mysql` to record those results.
- **Not in scope.** Two problems existed before this change and are left unchanged. Function rewrites (`@@var`, `DATABASE()`, `IF()`) are not applied on the `ON DUPLICATE KEY UPDATE` path. `core.py:_handle_field_list` does not escape backticks in table names; that belongs to ticket 02.
## Blocked by

None — can start immediately.
