# [P1] Block foreign-page console mutations

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Validate browser origins before dispatching console requests”.

## What to build

An operator can continue managing projects and services from the console, while a hostile webpage cannot use the browser to invoke administrative mutations on the loopback server. Apply the simplest effective centralized request policy before administrative dispatch, covering ordinary forms, simple cross-origin fetch requests and existing upload flows.

Validate request Host and browser Origin against the configured local console addresses rather than reflecting an arbitrary Host into a trusted origin. Define behavior for absent, null and malformed Origin headers while keeping ordinary trusted local scripts usable. Select and verify an adequate CSRF defense; strict origin validation plus appropriate request/header and CORS restrictions may suffice. Add a CSRF token only if the chosen request policy needs one; token sessions, rotation and lifecycle management are not mandatory deliverables.

The scope is protecting a developer who browses unrelated websites while the tool runs. Browser-to-loopback reachability is browser-dependent. This work does not add console login, production authentication or protection against hostile local processes.

## Acceptance criteria

- [ ] Reproduce the server-side handling of a foreign-origin ordinary form POST to stop-all and a text/plain JSON mutation; after the fix, both are rejected before changing service state, persisted configuration or project data.
- [ ] Mutation requests reject an untrusted browser Origin even if other request fields look valid. Absent, null and malformed Origin cases have an explicit tested policy that keeps local scripts usable without allowing a browser-submittable request to bypass the protection.
- [ ] Origin comparison includes scheme, host and port. A foreign Host or lookalike hostname cannot become trusted through reflection; supported localhost aliases and configured bind/port behavior are documented.
- [ ] JSON endpoints require an appropriate JSON media type. Supported multipart/binary upload routes remain usable through the protected console workflow.
- [ ] All console mutations use the common guard, including administrative actions and middleware APIs; any state-changing GET route is removed or protected consistently. Cross-origin preflight or CORS handling cannot authorize mutations or expose a required token to an untrusted page.
- [ ] Normal console startup, service controls, project changes, edits, uploads and downloads work. Update the shared UI request helper only as needed by the chosen policy, and document a tested invocation for trusted local scripts. No login flow or token lifecycle subsystem is required.
- [ ] Add centralized request-policy tests and end-to-end rejection tests that assert no state or configuration changes. Record browser verification of hostile form submission and legitimate console actions, distinguishing browser reachability from server-side rejection; if browser policy blocks loopback access first, report that limitation rather than claiming a browser exploit was reproduced.

## Blocked by

None — can start immediately.
