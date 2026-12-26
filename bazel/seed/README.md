# Hermetic Firecracker Seed Rootfs (`//bazel/seed`)

This package builds the SPACE Firecracker guest seed rootfs (`//bazel/seed:rootfs`) as a pure-Bazel, unprivileged, reproducible action. It requires no root privileges, no kernel loop-mounts, no Docker daemon, and no live network access at build time.

## Downstream Consumption

Other Bzlmod modules can build `@space//bazel/seed:rootfs`, `:base_rootfs`, `:rootfs_tar`, `:base_rootfs_tar`, `:seed_manifest` and the e2fsprogs aliases. The `rules_distroless` apt proxy for `seed_resolute_apt` is a non-dev dependency, and `//bazel:downstream_load_guard_test` keeps `//bazel/seed` free of dev-only loads. The OCI image (`//bazel/seed/image`) and the tests (`//bazel/seed/tests`) stay root-only. SPACE's `rules_distroless` `archive_override` applies only when SPACE is the root module, so consumers must copy that override into their own `MODULE.bazel`. It pins the `perplexityai/rules_distroless` commit that exports the resolved package set `:dpkg_database` reads.

`:rootfs`, `:rootfs_tar` and `:seed_manifest` also compile the guest Rust binaries. SPACE registers its toolchains as dev dependencies, and Bazel honors `inject_repo` only in the root module, so the consumer must provide both. `:base_rootfs`, `:base_rootfs_tar` and the e2fsprogs aliases do not need this:

```starlark
bazel_dep(name = "rules_rs", version = "0.1.0")
bazel_dep(name = "aws-lc", version = "5.1.0.bcr.2")
bazel_dep(name = "llvm", version = "0.8.26")

rust = use_extension("@rules_rs//rs/toolchains:module_extension.bzl", "toolchains")
rust.toolchain(
    name = "rs",
    edition = "2024",
    version = "1.100.0",
)
use_repo(rust, "rs")

register_toolchains(
    "@rs//...",
    "@llvm//toolchain:all",
)

# rules_rs requires a root module that uses this extension to declare its own
# Cargo workspace with crate.from_cargo(...).
crate = use_extension("@rules_rs//rs:extensions.bzl", "crate")
inject_repo(crate, "aws-lc")
```

Keep these versions in step with SPACE's `MODULE.bazel`. Without `llvm`, the build falls back to the consumer's own C++ toolchain.

SPACE's `.bazelrc` does not apply to consumers either, so a plain build compiles unoptimized guest binaries with workspace features. For a deployable image, pass the release settings explicitly (or set them in the consumer's `.bazelrc`):

```bash
bazel build -c opt --@space//bazel/core:release_features=true @space//bazel/seed:rootfs
```

To add layers before packing a filesystem, use the tarballs instead of the ext4 images: `:base_rootfs_tar` holds the `:base_rootfs` tree and `:rootfs_tar` holds the `:rootfs` tree. Both keep numeric ownership, setuid/setgid bits, hard links and `/dev/vsock`, and give every member the same fixed mtime. Unpacking them with ownership and the device node requires root; `mke2fs -d` built with libarchive can read a tarball unprivileged.

## Two-Stage Seed Architecture

Seed creation is split into a cacheable build-time stage and an unprivileged runtime finalization stage so the base ext4 image contains zero per-cluster secrets and can be built once and shared across environments.

### Stage 1: Build Time (Hermetic, Secret-Free)

`bazel build //bazel/seed:rootfs` produces `bazel-bin/bazel/seed/rootfs.ext4` (build `//bazel/seed:seed_manifest` to produce the matching `rootfs.ext4.sha256` digest file and `seed-manifest.json`):

1. Extracts `@seed_resolute_apt//:flat` (Ubuntu 26.04 `resolute` packages from `rules_distroless`) with `usrmerge` normalization (`/bin`, `/sbin`, `/lib`, `/lib64` normalized under `/usr/*`).
   It then writes `/var/lib/dpkg` from `:dpkg_database`, which registers every unpacked package, including transitive dependencies, with its file list, checksums, conffiles, maintainer scripts and trigger interests, so APT and dpkg in the guest can install, upgrade and remove packages against the seed.
2. Installs the Bazel-built guest binaries (`//crates/l50_app/spaced/guest/cli:spaced` and `//crates/l50_app/spaced/guest/svc:spaced-svc`), CA certificate bundle (`:seed_cacerts`), and synthesized Debian `postinst` / SPACE systemd configuration (`/etc/passwd`, `/etc/group`, `/etc/shadow`, `/etc/gshadow`, PAM, OpenSSH, `space.target`, `spaced.service`).
3. Populates the ext4 filesystem unprivileged via upstream BCR `e2fsprogs@1.47.4.bcr.1` (`mke2fs -d`, `debugfs -w`, `e2fsck -fn`, `tune2fs -T`, `resize2fs -M`, +100 MiB headroom resize, and final `e2fsck -fn`).

### Stage 2: Runtime Finalization (Per-Cluster, Unprivileged)

Cluster-specific files and metadata are added at runtime, without root or loop mounts:

- **Kind systemtests (`infra/space/kind/scripts/build-seed.sh`)**: When `SPACE_KIND_PREBUILT_SEED_ROOTFS` is set (wired automatically by `//bazel/systemtest/plugin`), copies the prebuilt `rootfs.ext4`, removes SSH keys and adds the [operators' login](../../docs/operator-ssh.md) via `debugfs -w`, verifies with `e2fsck -fn`, and writes `metadata.json` and `manifest.json`.
- **Build Manager (`crates/l40_api/build/mgr/engine/scripts/build-seed.sh`)**: When `SPACE_SEED_PREBUILT_ROOTFS` and `SPACE_SEED_PREBUILT_ROOTFS_SHA256` are set, verifies the base image SHA-256, removes SSH keys, injects the operators' login when it has a CA, the optional MITM root CA certificate (with OpenSSL hash symlinks in `/etc/ssl/certs`), and `/etc/space/build-git-sha` (injected only when at least one configured SHA source file is nonempty; otherwise omitted without failing the build) via `debugfs -w`, runs `e2fsck -fn`, and emits schema v2 `metadata.json`.

## Standalone Bazel-Only Immutable Seed OCI Flow (Zero Stage 2)

For deployments that eliminate Stage 2 `debugfs` mutation altogether, `//bazel/seed` packages the secret-free ext4 rootfs into a standalone, base-less (`FROM scratch`) OCI artifact bundle without touching the legacy `build-seed.sh`, Docker, or Makefile pipelines:

- `bazel build //bazel/seed:rootfs` builds the reproducible ext4 image (`bazel-bin/bazel/seed/rootfs.ext4`).
- `bazel build //bazel/seed/image:seed_rootfs_image` packages `/rootfs.ext4` (gzip-compressed in `:seed_rootfs_layer`), `/rootfs.ext4.sha256`, and a deterministic, timestamp-free `/seed-manifest.json` (`{"schema_version": 1, "immutable": true, "arch": "amd64", "rootfs_file": "rootfs.ext4", "rootfs_sha256": "<64-char hex>"}`, uncompressed in `:seed_manifest_layer`) into a base-less `oci_image` (`:seed_rootfs_layer` + `:seed_manifest_layer` -> `:seed_rootfs_image`).
- `bazel test //bazel/seed/tests:seed_rootfs_image_test` verifies the OCI image layout, labels, permissions, checksum format, and manifest schema hermetically without Docker (also wired into `//bazel:main_ci_artifact_tests`).
- `bazel run //bazel/seed/image:seed_rootfs_image_push -- --repository <registry>/<repo> --tag <tag>` pushes the OCI artifact directly to a container registry via `rules_oci`.

To consume the immutable seed rootfs in `build-manager` with zero Stage 2 `debugfs` mutation:

1. Extract `rootfs.ext4` (and verify against `rootfs.ext4.sha256` / `seed-manifest.json`) from `//bazel/seed/image:seed_rootfs_image` or `:rootfs`.
2. Run `build-manager` with `SPACE_SEED_PREBUILT_IMMUTABLE=1` and (when live MITM CA injection is desired) `SPACE_BUILDER_INJECT_MITM_CA=1`, setting `SPACE_SEED_PREBUILT_ROOTFS` to the immutable image path and `SPACE_SEED_PREBUILT_ROOTFS_SHA256` to its 64-character lowercase hexadecimal SHA-256 digest (not an image path, checksum-file path, or checksum-file contents). When `SPACE_BUILDER_INJECT_MITM_CA=1` is enabled, a PEM CA bundle must be mounted at `/space/etc/space-mitm/root-ca.pem` (overrideable via `SPACE_SEED_MITM_ROOT_CA_MOUNT`); missing bundles fail `ConfigureGuest` with a configuration error.
3. These prebuilt-seed settings apply to `FromScratch` builds: submit a `FromScratch` build, register its resulting template, and then select that registered template as the base for subsequent `FromTemplate` builds.
4. In this mode, immutable `FromScratch` staging performs no `debugfs` writes; read-only admission (`inspect_immutable_prebuilt_seed`) still requires `debugfs` to be installed or selected through `SPACE_SEED_DEBUGFS`. On a subsequent `FromTemplate` build using that registered template as its base, `build-manager` boots the immutable seed directly over the `spaced` vsock transport and, when `SPACE_BUILDER_INJECT_MITM_CA=1` is set, injects the MITM root CA live into the running guest during `ConfigureGuest`.

## How `apt.install` Is Hermetic

The guest Ubuntu package graph is fully pinned and verified by Bazel:

- **Frozen archive snapshot**: `MODULE.bazel` defines the `seed_resolute_apt` `apt.install` dependency set against a dated snapshot (`https://snapshot.ubuntu.com/ubuntu/20260908T000000Z`) covering `resolute`, `resolute-updates`, and `resolute-security` (`amd64`). The snapshot date tracks the minimal cloud image date in `templates/firecracker/recipes/seed.toml`; move both together.
- **Transitive pinning through the indices**: `MODULE.bazel.lock` pins every `Packages` index by SHA-256 digest, and each index pins its `.deb` packages by exact version, URL, byte size, and SHA-256 digest. `rules_distroless` resolves direct and transitive packages from those indices, so the same lockfile and `rules_distroless` commit always select the same packages. The lockfile does not list the resolved packages: a change to the `rules_distroless` pin can change them without changing an index digest. Bazel verifies the digests under `--lockfile_mode=error` and caches fetched `.deb` repos in `--repo_contents_cache`.
- **Updating or adding packages**: Edit the `packages` list (or snapshot URI) under `seed_resolute_apt` in `MODULE.bazel`, then refresh `MODULE.bazel.lock` (for example with `bazel mod deps --lockfile_mode=update` or `bazel build //bazel/seed:rootfs --lockfile_mode=update`) and run `bazel test //bazel/seed/...`.

## Why Legacy `rootfs-builder.sh` Required Privileged Loop-Mounts

The legacy seed builder (`templates/firecracker/seed/rootfs-builder.sh`) was originally written as a Docker / containerd (`ctr`) wrapper to download an Ubuntu cloud squashfs, `chroot` into it to run `apt-get`, and pack the resulting tree into an ext4 filesystem.

That path required privileged kernel loop-mounts (`mount -o loop`) and GNU `tar` copy-in because older host `e2fsprogs` versions hit inline-symlink corruption bugs under `mke2fs -d` when `inline_data` was enabled ([tytso/e2fsprogs#295](https://github.com/tytso/e2fsprogs/issues/295)).

`//bazel/seed:rootfs` removes both constraints: packages are assembled declaratively by Bazel from pinned `.deb` archives, and ext4 creation, ownership/mode fixups, device node creation (`/dev/vsock`), shrinking, resizing, and checking run completely unprivileged using upstream BCR `e2fsprogs@1.47.4.bcr.1` (`@e2fsprogs//:{mkfs.ext4,debugfs,e2fsck,resize2fs,dumpe2fs,tune2fs}`).

## Determinism and Hermeticity Invariants

Building byte-identical ext4 images across hosts and RBE workers required enforcing several invariants in `build_seed_rootfs.py`:

- **Checked-in `e2fsprogs` config files**: `bazel/seed/mke2fs.conf` and `bazel/seed/e2fsck.conf` are passed explicitly via `MKE2FS_CONFIG` and `E2FSCK_CONFIG` so host `/etc/mke2fs.conf` or `/etc/e2fsck.conf` defaults never leak into filesystem feature flags or check behavior.
- **Fixed UTC timestamps and superblock seeds**:
  - `mke2fs` receives fixed `-U` (UUID) and `-E hash_seed=...` values.
  - All `e2fsprogs` invocations run with `E2FSPROGS_FAKE_TIME=1700000000`, `SOURCE_DATE_EPOCH=1700000000`, `TZ=UTC`, and `LC_ALL=C`.
  - After read-only `e2fsck -fn`, `tune2fs -T <YYYYMMDDHHMMSS>` sets `s_lastcheck` to the same fixed UTC timestamp rather than `now`, preventing wall-clock and host-timezone drift before `resize2fs`.
- **`libss` / `debugfs` quoting rules**: `debugfs` parses commands with `libss`, where backslashes inside double quotes are treated literally and only `""` escapes a double quote. Command arguments in `debugfs` scripts must follow `libss` quoting rather than POSIX shell escaping.

### Known Limitations

- The seed's packages are unpacked without dpkg, so their maintainer scripts never run. `:dpkg_database` records them as configured, and the rootfs builder synthesizes the users, groups, alternatives and units those scripts would have created.
