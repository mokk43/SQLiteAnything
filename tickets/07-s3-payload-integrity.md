# [P2] Verify signed S3 payload digests before storing objects

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Compare signed S3 payload hashes with the received body”.

## What to build

An authenticated S3 request with a concrete x-amz-content-sha256 digest must authenticate the actual received payload. A still-valid signed PUT with substituted bytes must fail before object mutation, while correctly signed requests and explicitly supported unsigned modes remain compatible.

Treat this as lower-urgency P2 protocol compatibility work: local signature tests should not pass when a concrete payload digest disagrees with the body. The local-client threat model does not justify adding IAM, production credential management or a broader authorization system.

Validate declared concrete digests against the received body before routing to mutating operations. Define accepted digest syntax and reject malformed digests or unsupported symbolic/streaming modes rather than silently treating them as unsigned.

## Acceptance criteria

- [ ] Create a valid header-signed PUT, retain its signed headers and substitute a different body. Verification fails with an S3-compatible error, and no new object or overwritten object data/metadata is committed.
- [ ] Correct concrete digests succeed for empty and nonempty payloads; malformed length, non-hex characters and a valid but mismatched digest fail consistently.
- [ ] Integrity enforcement is shared by every applicable signed-body mutation, not limited to one PUT handler. Any supported presigned request carrying a concrete authenticated digest follows the same integrity rule.
- [ ] Explicitly supported UNSIGNED-PAYLOAD, presigned URLs and configured anonymous behavior retain their documented semantics. Unsupported symbolic/streaming digest declarations are rejected explicitly.
- [ ] Existing signature, clock-skew, access-key, header-canonicalization and body-without-declared-digest checks remain intact.
- [ ] Add verifier regressions and HTTP endpoint tests that inspect resulting object state after rejection; relevant SigV4/S3 checks and a supported boto3 signed-upload workflow pass.
- [ ] Document concrete payload validation and the supported unsigned modes.

## Blocked by

None — can start immediately.
