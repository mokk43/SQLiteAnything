# [P1] Keep MySQL string values inert through SQLite translation

> Source spec/ADR: Whole-project security review of HEAD 221720b, findings “Convert MySQL string escapes before executing SQL in SQLite” and “Restore masked SQL literals without recursive substitution”.

## What to build

Applications using MySQL text-protocol driver parameters or binary prepared statements must be able to store and query arbitrary supported string values without changing the meaning of their SQL. Treat decoding, translation and restoration as one complete value-preservation boundary for both MySQL 5.7 and 8.0 services.

This is a high-priority compatibility and data-correctness fix even when every local application is trusted: ordinary parameter values must not change predicates or affect unintended rows.

Decode supported MySQL string-literal syntax and safely bind or re-encode values for SQLite. Restore masked literals in one pass that never processes inserted text again. Prevent collisions between internal placeholders, original SQL identifiers and user values. Keep the server free of third-party runtime dependencies.

## Acceptance criteria

- [ ] Reproduce both reported failures against the implementation baseline using isolated test data; record the before/after results.
- [ ] A default PyMySQL parameterized predicate containing a quote, backslash and SQL-comment-looking text returns only exact matches; an injection-shaped value cannot broaden its predicate or modify other rows.
- [ ] A COM_STMT_EXECUTE predicate with the reported internal-placeholder-shaped first value and comment-shaped second value preserves both values literally and cannot bypass an additional password predicate.
- [ ] Round trips cover quotes, doubled quotes, supported backslash escapes, Unicode, empty strings and supported control characters; supported quote modes have an explicit tested interpretation.
- [ ] Placeholder-shaped values and identifiers, repeated values and multiple literals cannot collide with restoration or trigger recursive substitution. Existing function translation, quoted identifiers, transactions and prepared-statement types still work.
- [ ] Focused translation regressions and real text/binary wire-path tests pass for both advertised MySQL versions. PyMySQL compatibility is verified as a development/test client without adding a server dependency.
- [ ] Document the supported literal semantics and any deliberate incompatibility uncovered by the fix.

## Blocked by

None — can start immediately.
