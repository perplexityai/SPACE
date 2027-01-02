# Local execution

The trusted application owns the in-memory registry. Resolve the authenticated
session and its effective policy before creating a sandbox. Do not accept
`Context` or a replacement revision from workload code. No daemon is required.

From the repository root on macOS, run:

```sh
cargo run -p pplx-space-execution-local --example local_lifecycle
cargo run -p pplx-space-execution-local --example local_policy
cargo test -p pplx-space-execution-local session_volume_is_mediated_and_revocable
```

[Lifecycle](examples/local_lifecycle.rs) runs two commands across a stop and
restart. [Policy](examples/local_policy.rs) exercises a temporary read-only
directory, a protected file, an executable allowlist and two loopback listeners.
The S3 test uses a synthetic endpoint. None require cloud credentials.

The host supplies one effective policy. This crate does not merge organization,
template and sandbox rules. A new revision stops the previous process group
before admitting commands under the replacement profile. It does not modify
an already running command in place.

Use canonical host paths for directory grants and select them with
`attach_volume(name, directory)`. New commands see additions. Detaching a
directory or changing policy retires running commands. A replacement policy
requires new selections. Explicitly stop and delete before shutting down Tokio.

For S3, add an `S3Grant::new(volume_spec, resolver)` to the trusted context.
The resolver receives the session and revision on each read and must return
temporary credentials scoped to that bucket and prefix. Select the spec by
name with `attach_s3` and pass its ID and a relative key to `read_object`.
The host receives up to 1 MiB, not a mounted path. Use `write_file` to stage
small inputs (64 KiB maximum) only if policy permits retaining a copy.
Detaching prevents future reads, not access to already copied bytes.
Empty prefixes, writes and BYOK references are refused. The prefix must end
in a slash. Key components allow ASCII letters, digits, dots, hyphens and
underscores, excluding dot and dot-dot components.

Networking defaults off. A gateway grant permits TCP to a loopback port,
not a destination allowlist. The host must reserve that port, enforce policy
and withdraw the grant before releasing the listener. Approving an interpreter
allows scripts within its profile. This is process isolation, not a VM.
