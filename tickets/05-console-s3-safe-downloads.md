# [P1] Download stored S3 objects safely from the console

> Source spec/ADR: Whole-project security review of HEAD 221720b, finding “Isolate stored objects from the privileged console origin”.

## What to build

An S3 writer must not gain console privileges by sending an operator a console object URL. Make console raw-object responses attachment downloads by default, including requests that omit or disable the existing download flag. Apply a no-sniff response policy and keep object listing, metadata inspection and downloads useful.

HTML and SVG are legitimate local development objects, so this remains P1 even with trusted local applications. Stored document content must not inherit the console's administrative capabilities. Use the attachment response policy without adding a separate hosting service or a general content-inspection system.

If an existing preview relies on inline active documents, replace it with a safe download interaction. Preserve native S3 object retrieval behavior on the separate S3 service endpoint; this ticket secures the privileged console delivery boundary.

## Acceptance criteria

- [ ] Upload HTML and SVG containing script or event handlers through the S3 API, then follow their console object URLs without a download flag. Both are delivered as attachments and cannot execute with console privileges.
- [ ] Omitted flags, download=0, alternate truthy/falsy flag forms and attacker-controlled Content-Type metadata cannot restore inline active-document delivery.
- [ ] GET and HEAD return consistent protective headers, including attachment disposition and no-sniff. Filenames remain safe and useful for Unicode names and keys containing quotes or delimiters.
- [ ] Downloaded bytes, ETag, content length and object metadata remain correct. Listing, existing download controls and documented object workflows remain usable.
- [ ] The independent S3 service continues returning the stored bytes and supported metadata according to its existing API behavior.
- [ ] Add console HTTP regressions and record a browser navigation check showing the stored document cannot make a privileged console request. Relevant console and S3 checks pass; document the console download behavior.

## Blocked by

None — can start immediately.
