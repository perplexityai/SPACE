# Sandbox Template Builder

> **Hermetic Bazel seed rootfs**: For the unprivileged, reproducible Bazel seed rootfs build (`//bazel/seed:rootfs`), its two-stage build/finalization architecture, `rules_distroless` apt lockfile pinning, and determinism invariants, see [`bazel/seed/README.md`](../../../bazel/seed/README.md).

`seed` and `code-runtime` are SPACE system templates. Build and publish them
through the Admin API using the `space-admin-cli` operator CLI. The deployed API embeds
`recipes/seed.toml` and `recipes/code-runtime.toml`; callers select the template,
not a local recipe file. `seed` builds from scratch; `code-runtime` builds on a
published seed release.

## Build and publish system templates

Seed formatting creates an empty ext4 filesystem, then loop-mounts it and
populates it through the kernel using GNU tar. The copy preserves numeric
ownership, modes, hard links, sparse files, ACLs and extended attributes
(including file capabilities). The image must unmount successfully before
read-only fsck validation, minimum-size compaction and headroom expansion;
each stage requires fsck exit status zero rather than repairing errors.
After a clean read-only check, `tune2fs -T now` records that check before
resizing: read-only fsck alone leaves the timestamp older than the kernel
mount and can make `resize2fs` refuse the image. Population rejects remaining
mounts in the source tree. The privileged builder creates missing loop-device
nodes when its container's `/dev` predates the kernel's free loop index.

Kernel population keeps long symlinks block-backed, avoiding the inline-symlink
fsck and resize failures in [e2fsprogs #295](https://github.com/tytso/e2fsprogs/issues/295).
The population test checks metadata preservation and symlink/xattr integrity
through shrink and expansion, with `inline_data` enabled and disabled.
On a disposable Linux environment with root loop-mount access, GNU tar,
e2fsprogs, `attr`, `acl` and `libcap2-bin`, run:

```bash
bash templates/firecracker/seed/tests/test-ext4-population.sh
```

Install the CLI from the same source version as the deployment:

```bash
cargo install --path crates/l50_app/admin/cli --locked
```

Set `SPACE_API_URL` to the deployment's API origin, without `/admin/api/v1`,
then log in as an administrator of the cluster's managing organization:

```bash
export SPACE_API_URL=https://api.example.com
SPACE_API_TOKEN="$(space-admin-cli login --print-token)" && export SPACE_API_TOKEN
```

`space-admin-cli login` reads `SPACE_API_URL`, prompts for your email and hidden password,
and verifies admin access. `--print-token` returns only the token on stdout.
The shell captures it in `SPACE_API_TOKEN` for the build commands below; no
session file is saved. Continue only after login succeeds, and keep shell tracing
(`set -x`) disabled when handling tokens.

The deployment owns endpoint discovery, network access, and credentials; keep
those values in private caller configuration. Direct API access needs no
Kubernetes commands. If the admin service is not directly reachable, follow the
[operator CLI port-forward instructions](../../../crates/l50_app/admin/cli/README.md#kubernetes-access-via-kubectl-port-forward)
first. For separate auth and admin endpoints, pass `--auth-url URL` to
`space-admin-cli login`; see the [login examples](../../../crates/l50_app/admin/cli/README.md#logging-in).

The builder must already have the guest binaries, containerd, configured
artifact storage and cluster credentials, the pinned guest kernel, and the
cluster's sandbox SSH key. API and builder versions must be compatible. Local
recipe edits take effect only after deploying the updated API; local guest
binary edits require updating the builder.

To publish the system-template chain and intentionally move each `latest` tag:

```bash
SEED_HASH=$(space-admin-cli template build seed --publish-tag latest | jq -er '.content_hash') &&
space-admin-cli template build code-runtime --base "seed@$SEED_HASH" --publish-tag latest
```

Run the second command only if the first succeeds. Each command waits for its
build and publication to finish and prints JSON containing `job_id`, `state`,
and `content_hash`. `code-runtime` uses that exact seed, even if another build
moves `seed:latest` meanwhile. Without `--base`, it uses `seed:latest`, resolved
to an exact digest by the API before dispatch.

Omit `--publish-tag latest` to publish only the immutable digest release. Tags
are assigned after successful publication; promotion of the two templates is
not atomic. Between the two tag moves, or after one fails, `seed`'s `latest`
can name the new release while `code-runtime`'s still names the old one; that
pair is consistent, because each `code-runtime` release was built on a pinned
seed digest. If the derived build fails, the already-published seed remains.
Existing sandboxes retain their template release. New requests using `latest`
resolve the promoted release; previously pinned warm pools remain pinned.

For long-running builds or disconnected terminals:

```bash
space-admin-cli template build seed --async
space-admin-cli template status seed JOB_UUID
```

Stopping the CLI or reaching its two-hour wait limit does not cancel the job.
Use the printed status command to inspect it. `failed` and `publish_failed`
exit nonzero; an accepted job alone does not prove a usable release. A server
without the system-build endpoint must be upgraded; the CLI does not fall back
to local builds or pod execution.

The HTTP entry point is `POST /admin/api/v1/system-templates/{template}/builds`
with a JSON object containing optional `base`, `force`, and `publish_tags`.
Only `seed` and `code-runtime` are accepted. `base` is only valid for
`code-runtime` and must reference `seed`. Poll the existing
`GET /admin/api/v1/templates/{template}/builds/{job_id}` endpoint.
The generic recipe-build API remains available for custom templates.

Builders upload artifacts and register releases through the normal publication
path. Workers resolve releases and pull through template-manager; publication
does not eagerly populate every worker cache. Verify sandbox creation on the
target deployment, including kernel availability and SSH trust, before relying
on a new lineage. Keep the previous digest for rollback through the existing
admin release-tag API.

## Template digest compatibility

Template rootfs identities use `sha256:<64 lowercase hex>` or
`blake3:<64 lowercase hex>`. Both cover the complete expanded rootfs, including
zero-filled regions. Consumers select the verifier from the release identity and
check decoded bytes before publishing the rootfs into the cache. Compressed-file
checksums, base-snapshot identities and runtime binary checksums remain SHA-256.

Deploy dual-algorithm readers across the API, workers, builders and operator
clients before deploying BLAKE3 producers. New registrations default to BLAKE3.
No PostgreSQL or SQLite migration is needed; the existing protobuf strings carry
the algorithm prefix.

For an emergency return to SHA-256 production, set
`SPACE_TEMPLATE_HASH_ALGORITHM=sha256` on **template-manager** processes that
register builds, including builders, and restart them. The setting is read once
at service startup; invalid values fail startup. Set it in the deployment's
persistent environment configuration so later deployments retain the override.
Remove it or set `SPACE_TEMPLATE_HASH_ALGORITHM=blake3` to restore the default.

The override affects new registrations. Imports, pulls, cache recovery and
refreshes continue to verify the algorithm recorded in each existing identity.
A registration already in progress can finish using its original setting.
Existing BLAKE3 releases remain readable; the override neither rewrites them nor
makes them compatible with SHA-only binaries.

Merge and deploy the reader release everywhere, including builders, before
merging the producer-default change. Keep that deployed reader release as the
rollback target. Deploying both changes together provides no reader-only
rollback release.

The Kind template-manager chart exposes this setting as `hashAlgorithm`.
Install the equivalent deployment value before enabling BLAKE3 production so
an emergency change survives the next deployment.

Existing SHA-256 releases keep their identities. A BLAKE3 digest for the same
bytes is a distinct release and cache entry. Rebuilding identical content can
therefore trigger another download and materialization on each consuming node,
with both entries retained until normal garbage collection. Monitor template
materialization bytes, cache occupancy and restore latency during the rollout.
Once BLAKE3 releases are published,
keep dual-algorithm readers deployed: an older SHA-only binary cannot consume
those releases or safely reconcile their cache directories.

The standalone `scripts/space-upload-template.sh` uploader still produces
SHA-256 identities independently of this setting. Migrate that producer, retained
releases and their consumers before considering retirement of SHA-256 readers.

## Build environment exports

An `env_refs = ["PACKAGE_TOKEN"]` step requests the guest variable
`PACKAGE_TOKEN`. The build-manager operator must provide its value as
`SPACE_BUILD_EXPORT_PACKAGE_TOKEN` in the **daemon's** environment. Setting
`PACKAGE_TOKEN` alone, on the daemon or the submitting client, does not authorize
export. There is no fallback to ordinary daemon variables such as
`SPACE_INTERNAL_TOKEN`; keep that token configured for service authentication.

References must match `[A-Za-z_][A-Za-z0-9_]*` and fit in 128 bytes. Values must
be UTF-8 without NUL bytes and fit in 8 KiB; empty values are allowed. The shared
environment limits apply: at most 256 unique exports and 64 KiB of combined
name/value bytes per build, and the same count/byte bounds on each step's
effective environment, including accumulated literal `env` values. Invalid
input and missing exports fail with a one-based step index and field, without
including values.

Job execution resolves unique names once and retains those values before
materializing blobs, registering template state, or starting a VM. Each export
overrides the same guest name from prior `env` steps for that step only.
References are checked even on steps that do not consume them.

For example, an operator can configure `SPACE_BUILD_EXPORT_PACKAGE_TOKEN`
through the daemon's secret configuration, then submit:

```toml
[[steps]]
type = "run"
env_refs = ["PACKAGE_TOKEN"]
command = 'test -n "$PACKAGE_TOKEN"'
```

Only designate values that every authorized recipe author may read or persist
in the resulting template. Exported values travel over SSH stdin, outside host
process arguments, and are not added to the persisted recipe. Guest commands
can still print them or pass them to guest processes; avoid shell tracing and
secret-bearing command output. The builder disables ambient OpenSSH configuration
(`-F none`), so host `SendEnv` policies cannot bypass export authorization.
Seed guests retain `AcceptEnv *` for the interactive SSH CLI's explicit
`SetEnv` workflow. Builders need no seed rebuild for this isolation.

Steps without environment values use the selected account's login shell as
before. Populated environments start `env NAME=... bash -c ...` through SSH
stdin, preserving Bash startup variables, aliases and shell options; the step
command receives empty stdin. Literal recipe `env` values remain recipe data,
including any client-side TOML interpolation; use `env_refs` for daemon exports.

On a disposable Linux host with OpenSSH server installed, run
`sudo scripts/tests/smoke-build-environment-ssh.sh /path/to/pplx_space_build_mgr-<hash>`
after `cargo test -p pplx-space-build-mgr --all-features --no-run`. The runner
uses private mount, PID and network namespaces, synthetic keys and values, and
checks real SSH transport, host argv, ambient `SendEnv`, and explicit `SetEnv`.

The maintained `seed`, `code-runtime`, and `oci-python-smoke` recipes need no
exports. Custom recipes that previously relied on bare daemon variables must
keep their guest names and provision the corresponding `SPACE_BUILD_EXPORT_`
variables on every builder before upgrade. Restart builders to apply environment
changes. Rolling back restores the unrestricted lookup, so prefer correcting
export configuration over reverting the boundary.

## Local seed construction

The Docker launcher below is for local rootfs development. Kind/Tilt uses its
own [automated seed bootstrap](../../../infra/space/kind/README.md#seed-template)
to make the first seed available. Neither replaces the system-template release
procedure above.

## Guest Networking

Every sandbox guest uses a fixed link-local IP (`169.254.0.21/30`, gateway `169.254.0.22`).
This IP is the same for all sandboxes — per-sandbox identity comes from namespace-level
NAT (SNAT to unique vpeer IP `10.12.x.x`).

The IP is set two ways (belt and suspenders):
- **Kernel boot args**: `ip=169.254.0.21::169.254.0.22:255.255.255.252:instance:eth0:off`
- **systemd-networkd**: `/etc/systemd/network/10-eth.network` in the rootfs (fallback)

This design enables fork, migrate, and checkpoint/restore without changing guest network config.

## Guest Clocksource

SPACE launches x86_64 Firecracker guests with `clocksource=kvm-clock` in the kernel boot args.
The seed rootfs does not compile or contain that guest kernel. For the
CrowdStrike-compatible BPF/tracing kernel build, see
[`../kernel/README.md`](../kernel/README.md).

Firecracker's snapshot-load `clock_realtime` flag advances guest wall clock on x86_64 through
`kvm-clock`; if the guest snapshots while using `tsc`, VMClock still reports the restore event
but realtime remains behind by the suspend interval.

On non-x86_64 hosts, Firecracker 1.15 rejects `clock_realtime`, so SPACE uses VMClock only as
the restore signal and then asks the guest daemon to sync realtime through the existing resume
notification path.

## Building the Seed

The seed builder downloads an Ubuntu Minimal Cloud squashfs, verifies it,
chroots into it, installs minimal packages, and packs it into an ext4 image.
The filesystem uses `inline_data` to keep small directories and files in their
inodes, with a 4 MiB journal and 1% reserved blocks. Existing templates need a
rebuild to adopt this layout.
The Docker and node-local containerd launchers use the same rootfs builder.

### Download verification

The maintained seed recipe selects Ubuntu 26.04 `release-20260908`, with
`amd64` or `arm64` selected from the builder architecture. Before extraction,
the builder authenticates that release's `SHA256SUMS` with `gpgv` and the
cloud-image keyring supplied by Ubuntu's `ubuntu-keyring` package and the pinned
signer fingerprint `D2EB44626FDDC30B513D5BB71A5D6C4C7DB87C81`, then checks
the image digest. Both builder launchers pin the same Ubuntu 26.04 image digest.
This follows [Ubuntu's verification procedure](https://ubuntu.com/docs/public-images/public-images-how-to/verify-image-checksum/).

Cached images go through the same check against the currently selected release.
A stale or corrupt cache entry triggers a fresh download. The replacement must
match the authenticated checksum before it replaces the cache entry or reaches
extraction. A missing checksum, invalid signature, or mismatched download stops
the build. Checksum metadata must remain reachable even when the image is cached.

The maintained code-runtime recipe pins Node.js 20.20.2, GitHub CLI 2.101.0,
and uv 0.13.4 (also used by the CI image), with SHA-256 values for both
architectures checked before extraction. uv is installed from its release
archive without executing a remote installer. `scripts/build-code-runtime.py`
reads these installation commands from the recipe. The digest sources are:

- [Node.js release checksums](https://nodejs.org/dist/v20.20.2/SHASUMS256.txt)
- [GitHub CLI release checksums](https://github.com/cli/cli/releases/download/v2.101.0/gh_2.101.0_checksums.txt)
- uv [aarch64 checksum](https://github.com/astral-sh/uv/releases/download/0.13.4/uv-aarch64-unknown-linux-gnu.tar.gz.sha256) and [x86_64 checksum](https://github.com/astral-sh/uv/releases/download/0.13.4/uv-x86_64-unknown-linux-gnu.tar.gz.sha256)

The recipe's Python packages are listed in `recipes/code-runtime/pyproject.toml`
and pinned, with every transitive dependency, to wheel hashes in
`recipes/code-runtime/uv.lock`. uv installs exactly that set, and an artifact
outside it fails the build, as does a lock that is out of date with
`pyproject.toml`. The lock takes only releases at least a week old. After
editing the package list, run `uv lock` in that directory; `uv lock --upgrade`
moves every package to its newest eligible release.

Before installing, uv checks the locked versions against
[OSV](https://osv.dev/) malware advisories. A match stops the build and names
the package and version; nothing is installed. Replace that version in a pull
request:

- If a newer release at least a week old exists, run
  `uv lock --upgrade-package <name>`.
- Otherwise exclude the flagged version by adding
  `constraint-dependencies = ["<name>!=<version>"]` under `[tool.uv]` in
  `pyproject.toml`, then run `uv lock`. uv selects the newest remaining
  eligible release.
- To take a release less than a week old, set its package-specific delay to zero
  with `exclude-newer-package = { <name> = "0 days" }`.

Confirm the new lock passes without installing anything, using the recipe's uv
version, then rebuild. Do not bypass the check with `UV_MALWARE_CHECK=0`.

```bash
cd templates/firecracker/recipes/code-runtime
UV_PREVIEW_FEATURES=malware-check UV_MALWARE_CHECK=1 \
  uv sync --dry-run --locked --no-build --no-install-project
```

On x86_64 the recipe's APT packages come from the dated
[Ubuntu archive snapshot](https://snapshot.ubuntu.com/) in its `APT_SNAPSHOT`,
and the build fails if any package would download from outside it. Ubuntu
publishes no snapshot of the ports archive, so other architectures install APT
packages from the live mirror.

When updating a tool, review the upstream release and update its version and
both digest pins together. When updating Ubuntu, choose a dated release with
both squashfs architectures and signed checksum metadata. Other Ubuntu release
selections use the same upstream signature verification; template and OCI
origins are unchanged.

Run `bash scripts/tests/test-seed-download-verification.sh` on Linux with
`curl`, `gnupg`, and `squashfs-tools` installed. It signs a small local squashfs
fixture and checks that corrupt inputs fail before extraction.

### Local Docker build

```bash
cd templates/firecracker/seed

# Build only
./build.sh --id seed

# Build and deploy to node
./build.sh --id seed --deploy

# Deploy existing build without rebuilding
./build.sh --id seed --deploy-only

# Deploy to a different host
./build.sh --id seed --deploy --host my-other-node

# Overwrite existing build
./build.sh --id seed --force --deploy
```

## Guest authentication

The guest `user` account has a locked password. SSH access uses keys, and SSH
password authentication is disabled. Sandbox commands and passwordless `sudo`
continue to work. The seed builder does not accept a password or password hash.

The seed must trust the SSH key used by its target builders. Pass the matching
public key to `build.sh --pubkey /path/to/sandbox_ed25519.pub`; a seed with a
stale key can boot successfully while SSH-based recipe builds fail.

Existing images and sandboxes retain their previous password state. Rebuild the
seed and its derived templates to remove the old built-in password.

## Direct builder development

Recipes are TOML files in `recipes/` that define steps to run inside a booted VM.
`space-buildmgr` submits the recipe to build-manager, which boots the base template in Firecracker, SSHs in, and executes each step.

```bash
# Code-runtime template (Python, Node.js, dev tools) — builds on seed
space-buildmgr build --recipe recipes/code-runtime.toml --id code-runtime
```

### Available Recipes

| Recipe | Base | Description |
|--------|------|-------------|
| `recipes/code-runtime.toml` | seed | Python 3.12, Node.js 20, gh CLI, uv, git, dev tools |

## Options

| Flag | Description |
|------|-------------|
| `--id <id>` | Template identifier (default: "seed") |
| `--deploy` | SCP result to node after build |
| `--deploy-only` | Skip build, just deploy existing output to node |
| `--host <ssh-host>` | SSH host for deploy (default: `utm-space-dev`) |
| `--force` | Overwrite existing output |

## Output

Build output is in `output/{id}/`:

```
output/{id}/
  rootfs.ext4       ext4 rootfs image
  metadata.json     build metadata, including runtime, state-format, and kernel identities
```

Seed builds default to Firecracker `1.15.1` with state format `9.0.0`.
`SPACE_SEED_RUNTIME_VERSION` and `SPACE_SEED_STATE_FORMAT_VERSION` can override
those values when building against a different installed runtime. Node builds
also record the selected guest kernel's version label and SHA-256 digest.
On nodes with multiple installed kernels, `default` is used for new builds and
`legacy-default` remains pinned for artifacts whose legacy metadata did not
record an exact kernel identity.

On the node after deploy:

```
/space/cache/firecracker/templates/{id}/
  {algorithm}:{content-hash}/
    rootfs.ext4
    metadata.json   build provenance and runtime compatibility identity
    manifest.json   content manifest with mirrored runtime identity
```

## Spaced Version Rollout

Each seed build's `metadata.json` is stamped with the `spaced_version` of the guest
binaries it packages, and the `spaced_compatibility_family` derived from it. For
SemVer, `1.x.y` belongs to family `1`, `0.x.y` to `0.x`, and `0.0.y` to `0.0.y`.

`space-sbxmgr-svc` admits guests whose version is in `SUPPORTED_SPACED_GUEST_VERSIONS`
(`crates/l20_domain/spaced/protocol/src/compatibility.rs`) and whose family agrees with that
version. The host's and the guest's compatibility families do not have to match. The
[guest compatibility](../../../docs/versioning.md#guest-compatibility-in-08) section of
the versioning policy is the full rule.

Native application startup is documented in [native template startup](../../../docs/native-template-runtime.md).
