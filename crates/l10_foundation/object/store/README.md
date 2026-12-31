# Object storage transfers

`ObjectStore` retains its file-backed upload API. Call
`ObjectStore::streaming_upload()` before starting a streaming producer. A backend
that returns `None` needs the existing file path; streaming never silently falls
back to an unbounded buffer or temporary file.

The streaming capability adds no service rollout or configuration by itself.
Callers opt in and remain responsible for artifact identity, source ownership,
job retries, post-upload verification and publication.

## Streaming upload contract

Supply these independently:

- One `UploadBufferBudget` owned by the service and cloned across all concurrent
  uploads and store instances. Do not construct a fresh budget per artifact.
- Validated `StreamingUploadOptions`: part size, per-object part concurrency and
  an upper bound on encoded bytes. Parts are 5–256 whole MiB with concurrency
  1–64. The declared maximum must fit in 10,000 parts. An encoded size that cannot
  be bounded needs the file-backed path.
- `UploadSource`: an async reader, the producer's completion future and a
  transfer-scoped child cancellation token. Select capability and validate limits
  before admitting/starting a producer.

The reader supplies the exact object bytes. The producer runs independently;
its completion future joins that work and reports encoder finalization or panic
as an error. EOF alone never allows object completion. A blocking encoder must
run off Tokio workers, with bounded source buffering, and must own its admission
permit and immutable source references until it actually exits.

The uploader reserves memory before allocating each part. Full allocation size
remains charged for short tails. Hashing runs on the blocking pool. Immutable
part bytes carry their budget permit through every SDK body clone and retry;
there is no second full-part body copy. Uploads continue progressing while a
reader or allocation waits, including when the shared budget fits only one part.

The budget bounds part payload allocations, not total process RSS. Account
separately for source pipes, codecs, HTTP/TLS buffers, bounded part metadata,
other transfer directions and allocator overhead. Service admission must also
bound the number of producers. For example, evaluating 64 MiB parts with a
shared 1 GiB budget permits at most 16 simultaneously retained full part buffers;
this is a sizing example, not a production default.

Sources that reach EOF before filling the first part use a checksum-protected
single PUT after producer success, including empty sources. Larger sources use
multipart upload. Every body has Content-MD5 over its exact retained bytes; SDK
retries replay those bytes. A budgeted next part can fill while requests are in
flight, without increasing the configured HTTP request concurrency.
Oversized output fails rather than publishing a valid-looking truncated prefix.

## Failure, ownership and rollback

| Event | Outcome and cleanup owner |
|---|---|
| EOF and producer success | Await all parts, order the completion manifest, complete the object and return actual wire length. The caller still verifies and publishes its artifact. |
| Read/finalization failure, size violation, exhausted request retry | Drop pending part/read futures, cancel and close the source, attempt multipart abort, and join the producer before returning the original error. No completion request follows producer failure. |
| Cooperative cancellation | Same cleanup path; preserve producer-owned guards through actual producer exit. |
| Upload future dropped or caller timeout | Reader closure and token cancellation are synchronous. The existing abort guard schedules best-effort cleanup; producer exit cannot be awaited from Drop. Its task must retain source/admission ownership. |
| Blocking allocation/hash outlives cancellation | Its buffer permit remains charged until the worker and every body owner release the allocation. |
| Process death, ambiguous create response, failed abort | Bucket lifecycle cleanup must reclaim abandoned multipart uploads. No in-process guard is crash-safe. |
| Ambiguous completion | Return failure without deleting the destination. The caller owns verification and a new whole-upload attempt under its existing overwrite/identity policy. |
| Whole-upload retry | Create a fresh producer and upload attempt. Do not reuse part offsets or assume regenerated codec output is identical. |

The SDK supplies request-class timeouts and finite retries. The caller supplies
an end-to-end job deadline for budget waits, producer work and cleanup. The
producer must cooperate with cancellation and reader closure. A broken producer
can otherwise prevent ordinary failure cleanup from finishing.

Before enabling a service caller, verify incomplete-multipart lifecycle cleanup
on its bucket/backend. Retain the file-backed selection for rollout and rollback.
This API adds no persisted state, protobuf fields or database migration.

## What errors and logs say of a failed call

An answer of the store to a failed request has a status, an error code, a
request id and a message. This crate repeats the status, a listed error code
and the request id, and not the message:

```text
object-store access denied: status 403, code AccessDenied, request id 0A1B2C3D4E5F6071
```

- The HTTP status, the error code and the `x-amz-request-id` of the answer are
  in the `ObjectStoreError` and in the log line of the failure. The message,
  the rest of the body and the other headers are in neither. Two errors of a
  refused request are exceptions: `NotFound` names only the key, and
  `ObjectChanged` only the key and the entity tag. The log line of the refusal
  has all three.
- A code is shown only when it is on the fixed list in `src/metrics.rs`. Any
  other code reads `other` with its length, as in
  `status 400, code other (20 bytes), request id 0A1B2C3D4E5F6071`. The code
  itself is in no error, log line or metric tag. A code that the list misses
  is added there by name.
- A request id is shown when it is 1 to 128 characters of ASCII letters,
  digits, `.`, `_` and `-`. A request id with another form reads `not-shown`.
  A code or a request id that the answer did not have reads `none`.
- A call that failed with no answer (a refused connection, a timeout, a body
  that was cut) says its cause: up to 8 short texts of plain words. A text of
  the cause with another form, such as one that holds a URL, reads
  `(not shown)`.
- The `error_code` tag of `object_store.s3.error` takes its value from the same
  list, so a code that the store makes up adds no time series.
- A log line names the endpoint as its host and port. A multipart upload id and
  an entity tag from the store are logged only in the form of such a value;
  requests still carry them as the store gave them.
- What the crate decides on an error code (a missing object, a refused
  credential, a failed condition, a throttled request) reads the code as the
  store sent it.

`StoreFailure::of` reads the same three values from an SDK error for a caller
that reports a failed S3 call of its own.

A request id, a multipart upload id and an entity tag are checked by form
only. The check does not know the credentials of the call, so a short secret
of letters and digits that a store puts in one of them is repeated. These
rules cover the errors and log lines of this crate, not the log lines of the
AWS SDK or of the HTTP client.

## Validation

`cargo test -p pplx-space-object-store` runs the real AWS SDK against local HTTP
fixtures. Streaming tests reconstruct bodies independently, enforce Content-MD5,
exercise retry replay and out-of-order acknowledgments, reject failed producer
finalization and oversized output, and verify shared-budget progress and cleanup.
These tests establish the client contract, not real-provider durability or
service-level performance; those require the caller's integration validation.
