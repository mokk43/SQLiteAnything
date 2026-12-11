# [P2] Reject filesystem-capable SQL in local project services

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Reject filesystem-capable SQLite statements in both SQL frontends”.

## What to build

A local application must not accidentally read, modify or create sibling project files by sending SQLite-only filesystem operations to a MySQL or PostgreSQL substitute. Reject those operations in both MySQL versions and PostgreSQL, including fallback execution, maintenance, prepared execution and statement description wherever they can execute SQL.

Use targeted statement restrictions backed by a SQLite authorizer after trusted initialization. Keep trusted in-memory metadata setup and supported SQL working, and include console SQL execution paths wherever they reuse these sessions or execute equivalent client SQL. Focus the policy on filesystem-capable operations exposed by these execution paths.

This P2 work preserves useful project-data separation for trusted local applications. It does not establish hostile-tenant isolation or prevent a local process running as the same OS user from accessing files directly.

## Acceptance criteria

- [x] Reproduce cross-database attachment against temporary sibling service and project databases, then show the fixed endpoints reject it before accessing or modifying the target.
- [x] Client-issued ATTACH, DETACH, VACUUM INTO and equivalent filesystem-capable operations are rejected with the frontend's normal protocol error. URI filenames, relative paths, casing, comments and whitespace do not bypass enforcement.
- [x] Define and test a small explicit policy for filesystem-changing PRAGMAs and filesystem/extension-capable functions exposed by the supported SQLite build; keep extension loading disabled and preserve safe introspection. A general SQL sandbox or permission system is outside scope.
- [x] Enforcement applies to all client-executing connections, including reconnects, MySQL text/prepared paths, PostgreSQL simple/extended paths, Describe where it executes SQL, and console SQL paths.
- [x] Tests assert sibling database contents remain unchanged and forbidden output files are not created. Rejected operations leave connections and transaction state consistent with each protocol.
- [x] Legitimate initialization, MySQL information_schema introspection, supported DDL/DML, PostgreSQL catalog queries and supported safe maintenance still work. Any internal authorizer exception is narrow and unavailable to client statements.
- [x] Focused regressions and both SQL frontend suites pass; document the rejected SQLite-only operations and the distinction between project-data separation and OS-level security isolation.

## Implementation status

Status: implemented and reviewed (final review 2026-12-11); ready to commit.

- `server/sqlguard.py` adds the shared guard. A statement layer rejects `ATTACH`, `DETACH` and `VACUUM ... INTO`. A SQLite authorizer denies the filesystem PRAGMAs `temp_store_directory`, `data_store_directory`, `lock_proxy_file` and `writable_schema`, writes to `journal_mode`, and the functions `load_extension`, `fts3_tokenizer`, `readfile`, `writefile` and `edit`. Extension loading is disabled. The only exception is the empty-filename temporary `ATTACH` that SQLite makes internally during a validated in-place `VACUUM`, and it is allowed only while that statement runs.
- The MySQL 5.7/8.0 sessions, the PostgreSQL sessions and both console SQL paths open guarded connections. Each connection is armed after trusted initialization and before any stored schema is read. Denials return MySQL 1227/`42000` or PostgreSQL `42501`. `PRAGMA` keeps its existing `0A000` on PostgreSQL.
- Transaction state on denial: in MySQL, a denied statement does not leave an implicit transaction open and does not commit pending work. In PostgreSQL, a denial follows the failed-transaction rules (`25P02` until `ROLLBACK` or `ROLLBACK TO SAVEPOINT`), and this includes Describe and resumed portals. `VACUUM INTO` inside a transaction block is reported as a policy denial (`42501`).
- Tests: `tests/server/test_sqlguard.py`, `tests/{mysql,pgwire,console}/…filesystem_isolation.py`, `tests/e2e/test_sql_filesystem_isolation.py` (PyMySQL, psycopg and raw protocol), and sim-side parity in `tests/realenv/test_{mysql,pgwire}.py`. Documentation is in `docs/mysql.md` §5.1, `docs/pgwire.md` §5.4 and `docs/config.md`.
- Known gaps:
  - The comparison against real MySQL and PostgreSQL containers (`python -m tests.realenv.run_compare --targets sim,real`) has not run, because Docker was not available. The expected real-server error codes come from the servers' documentation.
  - In a multi-statement simple Query or an extended batch, PostgreSQL still commits earlier statements one at a time (see `docs/pgwire.md` §10 item 21). This behaviour predates this ticket.

## Blocked by

None — can start immediately.
