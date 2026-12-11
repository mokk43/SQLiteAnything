# [P2] Reject filesystem-capable SQL in local project services

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Reject filesystem-capable SQLite statements in both SQL frontends”.

## What to build

A local application must not accidentally read, modify or create sibling project files by sending SQLite-only filesystem operations to a MySQL or PostgreSQL substitute. Reject those operations in both MySQL versions and PostgreSQL, including fallback execution, maintenance, prepared execution and statement description wherever they can execute SQL.

Use targeted statement restrictions backed by a SQLite authorizer after trusted initialization. Keep trusted in-memory metadata setup and supported SQL working, and include console SQL execution paths wherever they reuse these sessions or execute equivalent client SQL. Focus the policy on filesystem-capable operations exposed by these execution paths.

This P2 work preserves useful project-data separation for trusted local applications. It does not establish hostile-tenant isolation or prevent a local process running as the same OS user from accessing files directly.

## Acceptance criteria

- [ ] Reproduce cross-database attachment against temporary sibling service and project databases, then show the fixed endpoints reject it before accessing or modifying the target.
- [ ] Client-issued ATTACH, DETACH, VACUUM INTO and equivalent filesystem-capable operations are rejected with the frontend's normal protocol error. URI filenames, relative paths, casing, comments and whitespace do not bypass enforcement.
- [ ] Define and test a small explicit policy for filesystem-changing PRAGMAs and filesystem/extension-capable functions exposed by the supported SQLite build; keep extension loading disabled and preserve safe introspection. A general SQL sandbox or permission system is outside scope.
- [ ] Enforcement applies to all client-executing connections, including reconnects, MySQL text/prepared paths, PostgreSQL simple/extended paths, Describe where it executes SQL, and console SQL paths.
- [ ] Tests assert sibling database contents remain unchanged and forbidden output files are not created. Rejected operations leave connections and transaction state consistent with each protocol.
- [ ] Legitimate initialization, MySQL information_schema introspection, supported DDL/DML, PostgreSQL catalog queries and supported safe maintenance still work. Any internal authorizer exception is narrow and unavailable to client statements.
- [ ] Focused regressions and both SQL frontend suites pass; document the rejected SQLite-only operations and the distinction between project-data separation and OS-level security isolation.

## Blocked by

None — can start immediately.
