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
directory, a protected file, an executable allowlist and network policy replacement.
The S3 test uses a synthetic endpoint. None require cloud credentials.

The host supplies effective program and directory grants. A new revision stops the previous process group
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

Networking defaults off. For one fixed IPv4 TCP service, the host can supply
`TcpRoute::new(destination, policy)`. The shared projection applies selected
egress profiles to the sandbox replacement or inherited template. Supply
only authorized profiles, never the full catalog. The destination must pass
both the projection and the organization policy, which defaults to deny.
Missing permission prevents startup. A denied replacement leaves the sandbox
stopped until a valid revision is supplied and the caller starts it again.

Commands connect to the Unix socket named by `SPACE_EGRESS_SOCKET`. The
embedded relay handles one connection at a time for up to 60 seconds each.
It does not grant direct IP sockets, resolve names, or interpret application
traffic. Select a trusted service, not a forward proxy. Domain rules, TLS
interception, exemptions, credential rules and forwarding are unsupported.
The host and other unconfined processes running as its user must be trusted.
Approving an interpreter allows scripts within its profile. This is process
isolation, not a VM or an SSH or privilege-elevation service.
