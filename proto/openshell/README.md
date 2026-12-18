# OpenShell compute driver schemas

SPACE vendors the protobuf sources for the external `ComputeDriver` API, not
generated Rust code or the OpenShell runtime. [v0_1_13/](v0_1_13/) is a
byte-for-byte copy of the required files from [NVIDIA/OpenShell v0.1.13](https://github.com/NVIDIA/OpenShell/tree/18fae6bd0f145b6dcff94069478f2f5163e4f3de/proto).
Do not edit these files locally. Keep SPACE-specific behavior in the
[driver](../../crates/l40_api/openshell/driver/).

## Why vendor the schemas?

The driver needs the wire contract, not the rest of
[`openshell-core`](https://github.com/NVIDIA/OpenShell/tree/18fae6bd0f145b6dcff94069478f2f5163e4f3de/crates/openshell-core).
Depending on that crate through Git would bring in unrelated dependencies.
[Buf-generated crates](https://github.com/perplexityai/SPACE/pull/3404) also
worked, but require another registry and a separate release step. Keeping the
schemas in Git lets reviewers see protocol changes directly and lets Cargo
and Bazel use the same inputs without downloading schemas during the build.

The [protocol crate's build script](../../crates/l20_domain/openshell/protocol/build.rs)
compiles one entry point. Its OpenShell imports are shown below; the protobuf
toolchain supplies the `google/protobuf/` imports.

```text
compute_driver.proto
├── extension.proto
├── options.proto
└── sandbox.proto
    └── datamodel.proto
        └── options.proto
```

## Verify the pinned copy

Vendoring makes updates manual. From the repository root, run this check
with the GitHub CLI and Bash. It compares each file with the pinned commit
and stops on a failed download or a byte difference. It does not check for
newer releases.

```bash
(
  set -eo pipefail
  rev=18fae6bd0f145b6dcff94069478f2f5163e4f3de
  for name in compute_driver extension options sandbox datamodel; do
    gh api -H 'Accept: application/vnd.github.raw+json' \
      "repos/NVIDIA/OpenShell/contents/proto/$name.proto?ref=$rev" |
      cmp "proto/openshell/v0_1_13/$name.proto" -
  done
)
```

## Upgrade the pin

1. Resolve the target Gateway release to a commit. Start at its
   `proto/compute_driver.proto` and follow imports again; the file set can
   change. Copy the required upstream files unchanged into a versioned
   directory, preserving license headers. Review the diff against the old pin.
2. Update the path in `build.rs`, the `OPENSHELL_RELEASE_VERSION` constant and
   module declarations in [lib.rs](../../crates/l20_domain/openshell/protocol/src/lib.rs),
   and the links, import tree and verification command here. Run the check.
3. Pin the same Gateway release in the deployment chart: `gateway.image.tag`
   and `gateway.image.digest` in
   [values.yaml](../../infra/space/openshell/chart/values.yaml) and
   `appVersion` in its `Chart.yaml`
   ([how to read the digest](../../infra/space/openshell/README.md#gateway-pin)).
   `scripts/tests/test_openshell_gateway_chart.py` fails while the chart and
   the bindings name different releases.
4. Review RPC and capability changes, run
   `cargo test -p pplx-space-openshell-protocol -p pplx-space-openshell-driver`,
   and verify the handshake against the target Gateway. Matching bytes alone
   do not prove compatibility.

Revisit vendoring if NVIDIA publishes a standalone Rust protocol crate or
if maintaining the copy becomes more work than consuming a released package.
