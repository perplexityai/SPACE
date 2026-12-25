# Snapshot byte storage

`pplx-space-snapshot-storage` owns reusable operations over durable snapshot
bytes. It is separate from `pplx-space-snapshot-store`, which owns the
PostgreSQL catalog.

The current operation deletes every object under one parsed snapshot prefix.
An empty prefix is idempotent success. A prefix that is not the directory of
one snapshot attempt in the `suspend_snapshots` tree, or a directory below
one, is refused before any object is listed: the directory of a sandbox holds
all of its attempts, and the bucket may hold objects of other kinds. See
`is_inside_snapshot_tree` in `pplx-space-artifact-model`. Backend
implementations must surface
partial deletion as failure so callers never finalize catalog metadata while
bytes remain.

Vendor integrations are optional features. The S3 implementation is behind
the `s3` feature so catalog-only and substrate-neutral crates do not inherit
the AWS SDK.
