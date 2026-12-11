# [P2] Render Nacos history group names as text

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Escape the Nacos group name in the history modal”.

## What to build

An operator can inspect configuration history for any supported Nacos group without executing markup stored by a Nacos API client. Escape the group at the HTML rendering boundary using the console's established escaping convention. Preserve the original group value for API requests and display it faithfully as text.

Under the trusted-local-writer assumption this is P2: a small rendering fix that also handles shared fixtures, imported configurations and application-provided values safely. Keep the fix local to the affected rendering boundary; reassess urgency if untrusted configuration writers become a supported use case.

## Acceptance criteria

- [ ] Publish a configuration through the Nacos API with a group containing HTML and an event-handler-shaped payload, then open its history through the console.
- [ ] The complete group name appears as literal text; no injected element, event handler, script or unexpected console API request is created by rendering it.
- [ ] Group names containing ampersands, quotes, angle brackets and Unicode still select the correct configuration and history detail. Normal history selection and content preview remain functional.
- [ ] Add a focused rendering regression that verifies the resulting DOM or executable rendering behavior rather than only searching the source for an escape call.
- [ ] Record browser verification of the malicious-group case and an ordinary history view; existing relevant Nacos/console checks pass.

## Blocked by

None — can start immediately.
