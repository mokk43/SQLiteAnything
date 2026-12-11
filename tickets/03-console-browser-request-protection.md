# [P1] Block foreign-page console mutations

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Validate browser origins before dispatching console requests”.

## What to build

An operator can continue managing projects and services from the console, while a hostile webpage cannot use the browser to invoke administrative mutations on the loopback server. Apply the simplest effective centralized request policy before administrative dispatch, covering ordinary forms, simple cross-origin fetch requests and existing upload flows.

Validate request Host and browser Origin against the configured local console addresses rather than reflecting an arbitrary Host into a trusted origin. Define behavior for absent, null and malformed Origin headers while keeping ordinary trusted local scripts usable. Select and verify an adequate CSRF defense; strict origin validation plus appropriate request/header and CORS restrictions may suffice. Add a CSRF token only if the chosen request policy needs one; token sessions, rotation and lifecycle management are not mandatory deliverables.

The scope is protecting a developer who browses unrelated websites while the tool runs. Browser-to-loopback reachability is browser-dependent. This work does not add console login, production authentication or protection against hostile local processes.

## Acceptance criteria

- [x] Reproduce the server-side handling of a foreign-origin ordinary form POST to stop-all and a text/plain JSON mutation; after the fix, both are rejected before changing service state, persisted configuration or project data.
- [x] Mutation requests reject an untrusted browser Origin even if other request fields look valid. Absent, null and malformed Origin cases have an explicit tested policy that keeps local scripts usable without allowing a browser-submittable request to bypass the protection.
- [x] Origin comparison includes scheme, host and port. A foreign Host or lookalike hostname cannot become trusted through reflection; supported localhost aliases and configured bind/port behavior are documented.
- [x] JSON endpoints require an appropriate JSON media type. Supported multipart/binary upload routes remain usable through the protected console workflow.
- [x] All console mutations use the common guard, including administrative actions and middleware APIs; any state-changing GET route is removed or protected consistently. Cross-origin preflight or CORS handling cannot authorize mutations or expose a required token to an untrusted page.
- [x] Normal console startup, service controls, project changes, edits, uploads and downloads work. Update the shared UI request helper only as needed by the chosen policy, and document a tested invocation for trusted local scripts. No login flow or token lifecycle subsystem is required.
- [x] Add centralized request-policy tests and end-to-end rejection tests that assert no state or configuration changes. Record browser verification of hostile form submission and legitimate console actions, distinguishing browser reachability from server-side rejection; if browser policy blocks loopback access first, report that limitation rather than claiming a browser exploit was reproduced.

## Blocked by

None — can start immediately.

## Implementation status

Done; final review passed (pending commit).

- **Policy:** `server/console/guard.py` runs in `ConsoleHandler.serve_loop` before routing, for every request (static pages and every `/api/*` route, including middleware and demo APIs). No CSRF token: strict Host + Origin validation, JSON-only media type on writes and no CORS headers.
  - Host must be `localhost`, `127.0.0.1`, `[::1]` or the specific `server.bind` address, and its port must equal the listening port. A wildcard bind trusts only the loopback aliases. Host is never reflected. Missing, duplicate or malformed values get 403 `UntrustedHost`.
  - If an Origin is present on any method, it must equal `http://` + the validated Host (scheme, host and port compared). `null`, empty, `https://` and malformed values get 403 `UntrustedOrigin`. An absent Origin is treated as a local script.
  - On writes, `Sec-Fetch-Site` must be `same-origin` or `none` if present (403 `CrossSiteRequest`). A write with a body or a declared type must use a single `application/json` (415 `UnsupportedMediaType`). JSON-reading routes require it even with an empty body (`base.read_json`).
  - The raw `PUT /api/s3/buckets/{b}/objects` upload is exempt from the media-type check only.
- **Related hardening:**
  - HTML responses send `Content-Security-Policy: frame-ancestors 'none'`.
  - Redis key viewing over GET (`overview`, `keys`, `key`) is read-only: no lazy-expiry deletes and `PRAGMA query_only`.
  - No state-changing GET route remains.
- **Docs:** `ui/README.md` has a 浏览器请求防护 section covering the rules, supported aliases, bind and port behaviour, the IPv4-only listener, limits, and the tested curl and Python script invocations. `README.md` and `docs/config.md` link to it.
- **Tests:**
  - `tests/console/test_request_guard.py`: the policy matrix.
  - `tests/console/test_request_protection.py`: real-connection attacks are rejected with service, project, config and database state unchanged, and legitimate console, script and upload/download use still works.
  - Additions in `tests/console/test_api.py` and `tests/console/test_middleware_apis.py`.
  - Before the fix, the foreign form POST to stop-all and the `text/plain` project creation both returned 200 and changed state.
- **Browser verification (Chromium):**
  - A hostile page on `http://localhost:18999` targeted the console on `127.0.0.1`. Against the base tree, the form POST to stop-all, a `text/plain` form and a no-cors `fetch` all succeeded. Against the fixed tree, all three returned 403, logged server-side, with no state change.
  - Service toggles, project creation, S3 upload and download (SHA-256 matched) and the shared `api.js` helper worked from the console.
  - A public `https://` page could not reach loopback: Chrome's Local Network Access prompt blocked the request before it was sent. So browser reachability from public sites was not reproduced; server-side rejection is shown independently.
- **Known limits (documented):**
  - A write with neither `Origin` nor `Sec-Fetch-Site` is treated as a script.
  - LAN access with a wildcard bind and port-forwarded or proxied access get 403.
  - Hostile local processes are out of scope.
