# Bazel Kind Systemtests

Bazel-native Kind cluster fixtures and smoke test targets built on
`hermeticbuild/rules_systemtest`.

For the full architecture guide — including `--config=kind` and
`--config=kind-test-hooks`, `kind-load-image.py`, `space-seed-publish` OCI
packaging, `container-structure-test` / `verify_kind_artifacts.py`, CI
workflows, and troubleshooting — see [Bazel Kind tests](../../docs/bazel-kind-tests.md).

## Quick reference

- `//bazel/systemtest:kind_direct_smoke_test`: Direct substrate routine smoke
  suite (5 shards via `SPACE_SMOKE_SHARD=1/5..5/5`).
- `//bazel/systemtest:kind_smoke_shard_{1..14}_test`: 14-shard Kubernetes +
  Firecracker smoke matrix (`telemetry_mode="otel"`,
  `storage_credentials="exchange"`).
- `//bazel/systemtest:kind_firewall_rules_<scenario>_test`: Per-scenario
  firewall-rules Kind tests (`telemetry_mode="off"`).

Run a shard locally on a Linux x86_64 host with KVM and Kind prerequisites
installed:

```bash
SPACE_REPO_ROOT="$PWD" \
SPACE_SMOKE_SHARD="1/5" \
  bazel test --config=kind-direct --test_output=streamed \
  //bazel/systemtest:kind_direct_smoke_test
```
