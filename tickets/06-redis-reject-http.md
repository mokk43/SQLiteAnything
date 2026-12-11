# [P1] Close Redis connections carrying HTTP traffic

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Reject HTTP traffic before accepting Redis inline commands”.

## What to build

A hostile webpage must not turn an HTTP request to an unauthenticated Redis port into Redis commands. Detect HTTP request signatures and header-shaped attack traffic at the RESP connection boundary and close the connection immediately, without continuing into headers, blank lines or the request body.

Keep legitimate RESP arrays and supported Redis inline commands working, including values that happen to contain HTTP-looking text.

This remains P1 to protect local development data while the developer browses unrelated websites. Actual browser access to loopback depends on browser policy; verify the Redis handling independently with raw socket requests and distinguish it from browser reachability. Keep the fix at the protocol boundary without adding Redis ACLs or requiring authentication for ordinary local development.

## Acceptance criteria

- [ ] Seed temporary Redis data and send a browser-shaped text/plain POST whose body contains FLUSHALL and a visible write. The connection closes and neither command executes, with the console disabled and Redis authentication unset.
- [ ] Test HTTP request-line detection and Host-header-shaped traffic, with relevant method/case variations, fragmented socket writes and a complete pipelined request. Rejection is terminal even when commands are already buffered after the detected signature.
- [ ] GET as a legitimate Redis command remains usable; detection distinguishes HTTP request structure from ordinary Redis arguments.
- [ ] RESP bulk values and quoted inline values containing HTTP-looking text are accepted as data. Normal redis-py usage, valid inline commands, authentication and pipelining remain functional.
- [ ] Tests assert the stored data is unchanged and that no subsequent body command receives successful execution. Parser-level checks and real socket regressions pass with the relevant Redis suite.
- [ ] Document the intentional connection-close behavior for HTTP traffic on the Redis port and distinguish deterministic socket-test results from any browser reachability evidence.

## Implementation status

Status: implemented and reviewed (final review 2026-12-11); ready to commit.

- `server/resp.py` checks each command-position line before RESP marker dispatch. An HTTP request line (`METHOD target HTTP/x.y`, case-insensitive) or a header-shaped `token:` line raises `HttpTrafficError`. The method must be one of GET, HEAD, POST, PUT, DELETE, CONNECT, OPTIONS, TRACE, PATCH or PRI, or an extension method that is not a Redis command. The target must have a real request-target shape. Rejection is sticky: the reader clears its buffer and every later read raises again, so buffered headers, body and pipelined commands are never parsed. RESP bulk values and quoted inline arguments are not inspected.
- `server/daemon.py` closes the connection with no reply and logs a `[WARN]` line (peer address only). `RedisHandler.has_command` tells extension methods apart from Redis commands. No ACL or authentication change.
- Tests:
  - `tests/redis/test_http_rejection.py` (25): parser-level first-read rejection, split at every byte offset, buffered commands, legitimate inline/RESP data, and real-socket cases with and without `requirepass`, asserting unchanged data and command counters.
  - `tests/e2e/test_redis.py` `RedisHttpRejectionE2E` (H01–H03): a `main.py serve` subprocess with the console disabled and no password.
  - `tests/realenv/test_redis.py` `RedisHttpTrafficParity` (H01–H03): sim-side parity for the forms real Redis also closes on (`POST`, `Host:`) and for inline `GET`.
- Docs: `docs/redis.md` §3.6 documents the intentional close and separates deterministic socket evidence from browser reachability, which was not verified. `docs/realenv/redis.md` and `SUMMARY.md` record the new parity cases.
- Known gaps:
  - The parity cases have not run against the real Redis 7.4 container (`python -m tests.realenv.run_compare --targets sim,real --only redis`) because Docker was not available. The expected real behaviour, and the intentional differences (this implementation also closes on other request lines and any header-shaped line), come from the Redis source and were not measured.
  - `tests/redis/test_zset.py::test_zpopmin_zpopmax` fails with the installed redis-py 7.1.0. It also fails on the base commit and is unrelated to this ticket.

## Blocked by

None — can start immediately.
