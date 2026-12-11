# [P2] Bound Kafka Produce decompression before allocating decoded batches

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Bound Kafka decompression before materializing record batches”.

## What to build

A small gzip-compressed Produce batch must not allocate arbitrarily large decoded output in the process shared by all middleware. Enforce a finite decoded-byte budget during incremental decompression and before materializing records, then return a Kafka protocol error for oversized data without appending the offending batch.

This is P2 reliability protection for trusted clients too: accidentally large or highly compressible test data can interrupt every middleware in the shared process. A straightforward bounded decoder is sufficient; a general resource-governance system is outside scope.

Wire the budget from the effective Kafka service limits into every reachable batch-decoding path. Define how the decoded limit relates to max_message_bytes, preserve the existing wire-size checks, and bound cumulative decoded retention when a request contains multiple batches. Prefer the existing configuration and add a new setting only if existing limit semantics cannot express a safe budget; document and validate any additional setting.

## Acceptance criteria

- [ ] A valid-CRC, highly compressible gzip Produce batch that crosses a deliberately small test budget fails during bounded decoding, before complete output allocation or record materialization. The test does not allocate a gigabyte-scale payload.
- [ ] Below-limit and exact-limit batches succeed; limit-plus-one fails deterministically with a documented Kafka error. The rejected batch creates no records and consumes no log offsets.
- [ ] Malformed, truncated and otherwise unsupported compressed input returns the expected protocol error. Decompressor flush/tail handling cannot bypass the cap.
- [ ] Multiple batches cannot evade the total retained-decoded-data budget. Compressed and uncompressed paths have explicit finite limits, and no reachable decoder silently uses an unlimited default.
- [ ] Tests demonstrate bounded output using a decoder/budget observation or a safely constrained subprocess; checking a size only after full decompression does not satisfy the regression.
- [ ] A subsequent valid Produce/Fetch operation succeeds after rejection. Supported gzip/uncompressed clients, headers, CRC validation, multi-partition requests and acks=0 retain their expected behavior.
- [ ] Focused record/Produce tests and relevant Kafka checks pass; document limit semantics, configuration and returned errors while keeping the server standard-library-only.

## Blocked by

None — can start immediately.
