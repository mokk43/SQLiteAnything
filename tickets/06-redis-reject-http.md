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

## Blocked by

None — can start immediately.
