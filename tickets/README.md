# Local development reliability and browser safety tickets

These eight implementation tickets cover the nine findings from the whole-project security review of HEAD 221720b. Their priorities and scope reflect the project's role as a local development, testing, CI and demonstration substitute for middleware. The review findings remain implementation hypotheses to reproduce; writing these tickets does not establish that live browser exploits were verified.

## Working assumptions

Local applications and scripts are trusted. Browser pages visited while the tool is running, and content displayed in the console, can be untrusted. Preserve driver/protocol correctness, prevent accidental project-data loss, protect the console from foreign pages and stored active content, and keep individual requests from exhausting the shared process.

Separate project directories provide useful data separation. These tickets do not turn the process into a multi-tenant sandbox or protect files from a compromised process running as the same OS user. Production authentication, IAM, TLS and protection against hostile local processes are outside this work.

Browser-to-loopback reachability depends on the browser and its policy. Verify deterministic server-side request handling separately from actual browser reachability, and record which conditions were tested. Keep fixes small, preserve ordinary local scripts and console workflows, and retain the standard-library-only server.

## Tickets and priority

| Ticket | Priority | Local development outcome |
| --- | --- | --- |
| [01 — MySQL literal safety](01-mysql-literal-safety.md) | P1 | Driver parameters preserve values and query meaning; covers both MySQL injection findings. |
| [02 — SQL filesystem restrictions](02-sql-filesystem-isolation.md) | P2 | SQLite-only operations cannot accidentally access sibling project files through the SQL services. |
| [03 — Console browser protection](03-console-browser-request-protection.md) | P1 | Foreign webpages cannot perform administrative mutations. |
| [04 — Nacos history escaping](04-nacos-history-group-escaping.md) | P2 | Configuration group names display faithfully without executing markup. |
| [05 — Safe console S3 downloads](05-console-s3-safe-downloads.md) | P1 | Opening stored HTML or SVG does not grant console privileges. |
| [06 — Redis HTTP rejection](06-redis-reject-http.md) | P1 | HTTP traffic cannot execute Redis commands from its body. |
| [07 — S3 payload integrity](07-s3-payload-integrity.md) | P2 | Local signature tests reject concrete payload-digest mismatches. |
| [08 — Bounded Kafka decoding](08-kafka-bounded-decoding.md) | P2 | Compressed Produce input cannot allocate unlimited decoded data. |

All tickets can start independently; their numbers are stable identifiers, not a required execution order. For an initial pass, prioritize 01, 03, 05 and 06. Ticket 07 is lower-urgency protocol compatibility work within P2. Ticket 04 remains a small, worthwhile rendering fix under the trusted-local-writer assumption; reassess its urgency if configuration writers are untrusted.
