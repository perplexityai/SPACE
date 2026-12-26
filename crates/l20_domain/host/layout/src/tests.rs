use super::paths;
use std::path::{Path, PathBuf};

#[test]
fn svc_binary_allowlists_derive_from_the_bin_dir_constants() {
    // The allowlists and the named bin-dir constants expand from one macro;
    // this pins that a future edit to either keeps them in agreement — a
    // diverged entry would deny every credmgr RPC from that peer under
    // enforce.
    for (allowlist, names) in [
        (paths::SPACE_SBXMGR_UID_BINARIES, &["space-sbxmgr-svc"][..]),
        (paths::SPACE_VOLMGR_SVC_BINARIES, &["space-volmgr-svc"][..]),
        (
            paths::SPACE_TMPLMGR_SVC_BINARIES,
            &["space-tmplmgr-svc"][..],
        ),
    ] {
        let expected: Vec<String> = names
            .iter()
            .flat_map(|name| {
                [
                    format!("{}/{name}", paths::SPACE_HELM_BIN_DIR),
                    format!("{}/{name}", paths::SPACE_SYSTEMD_BIN_DIR),
                ]
            })
            .collect();
        assert_eq!(
            allowlist
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn systemd_apps_dir_is_a_sibling_of_the_bin_dir() {
    // The named invariant: digest targets and the symlink dir share a parent
    // (the /space volume), so it survives a coordinated rename but fires if
    // /space/apps moves under a different root.
    assert_eq!(
        std::path::Path::new(paths::SPACE_SYSTEMD_APPS_DIR).parent(),
        std::path::Path::new(paths::SPACE_SYSTEMD_BIN_DIR).parent(),
    );
    // The literals themselves are pinned separately: the digest-form matcher
    // compares against these exact strings in the supported systemd layout.
    assert_eq!(paths::SPACE_SYSTEMD_BIN_DIR, "/space/bin");
    assert_eq!(paths::SPACE_SYSTEMD_APPS_DIR, "/space/apps");
}

#[test]
fn paths_preserve_space_layout() {
    assert_eq!(
        crate::paths::SANDBOX_MANAGER_SOCKET,
        "/space/run/sandbox-manager/sandbox-manager.sock"
    );
    assert_eq!(
        crate::paths::sandbox_run_dir("sbx-1"),
        "/space/run/firecracker/sandboxes/sbx-1"
    );
    assert_eq!(
        crate::paths::sandbox_rootfs_path("sbx-1"),
        "/space/cache/firecracker/sandboxes/sbx-1/instance/rootfs.ext4"
    );
    assert_eq!(
        crate::paths::sandbox_metadata_path("sbx-1"),
        "/space/cache/firecracker/sandboxes/sbx-1/metadata.json"
    );
}

#[test]
fn paths_canonicalize_sandbox_uuids() {
    // SandboxSelector::parse strips dashes from UUIDs; CLI commands
    // then send the compact form to sbx-mgr over gRPC. Every per-sandbox
    // path helper must canonicalize so that the path lands at the same
    // location on disk regardless of the wire form the id arrived in.
    let hyphenated = "019e31ec-5633-7111-b27c-1b6ac5cb170a";
    let compact = "019e31ec56337111b27c1b6ac5cb170a";
    let expected_run = "/space/run/firecracker/sandboxes/019e31ec-5633-7111-b27c-1b6ac5cb170a";
    let expected_cache = "/space/cache/firecracker/sandboxes/019e31ec-5633-7111-b27c-1b6ac5cb170a";

    assert_eq!(crate::paths::sandbox_run_dir(hyphenated), expected_run);
    assert_eq!(crate::paths::sandbox_run_dir(compact), expected_run);

    assert_eq!(crate::paths::sandbox_cache_dir(hyphenated), expected_cache);
    assert_eq!(crate::paths::sandbox_cache_dir(compact), expected_cache);

    assert_eq!(
        crate::paths::sandbox_instance_dir(compact),
        format!("{expected_cache}/instance"),
    );
    assert_eq!(
        crate::paths::sandbox_rootfs_path(compact),
        format!("{expected_cache}/instance/rootfs.ext4"),
    );
    assert_eq!(
        crate::paths::sandbox_snapshots_dir(compact),
        format!("{expected_cache}/snapshots"),
    );
    assert_eq!(
        crate::paths::sandbox_snapshot_dir(compact, "sn"),
        format!("{expected_cache}/snapshots/sn"),
    );
    assert_eq!(
        crate::paths::sandbox_snapshot_dir_in("/root", compact, "sn"),
        format!("/root/{hyphenated}/snapshots/sn"),
    );
    assert_eq!(
        crate::paths::spaced_host_socket(compact),
        format!("{expected_run}/spaced-host.sock"),
    );
    assert_eq!(
        crate::paths::net_gateway_control_socket(compact),
        format!("{expected_run}/netgtw-control.sock"),
    );
}

#[test]
fn identities_are_generated_from_node_contract() {
    assert_eq!(
        crate::identities::group_names::SPACE_NODECLIENTS,
        "space-nodeclients"
    );
}

/// Whether `path` is `tree` or lies in it. Whole components are compared, so
/// a sibling whose name only starts like the tree's name is outside it.
fn lies_in(path: impl AsRef<Path>, tree: impl AsRef<Path>) -> bool {
    path.as_ref().starts_with(tree)
}

#[test]
fn volume_roots_lie_directly_under_the_volume_tree_in_the_cache() {
    let tree = Path::new(paths::VOLUME_CACHE_DIR);
    assert_eq!(tree.parent(), Some(Path::new(paths::SPACE_CACHE_DIR)));
    assert_eq!(Path::new(paths::VOLUME_FILE_DIR).parent(), Some(tree));
    assert_eq!(Path::new(paths::VOLUME_LAYER_DIR).parent(), Some(tree));
    // A file volume and a layered volume of one name never share an entry.
    assert_ne!(paths::VOLUME_FILE_DIR, paths::VOLUME_LAYER_DIR);
}

#[test]
fn no_other_cache_tree_is_in_or_holds_the_volume_tree() {
    // The owner of a tree may remove anything in it. The volume tree keeps
    // its own rule only while no other tree is it, lies in it or holds it.
    for other in [
        paths::FIRECRACKER_CACHE_DIR,
        paths::FIRECRACKER_CACHE_PREFIX,
        paths::SANDBOX_CACHE_DIR,
        paths::FIRECRACKER_JAIL_DIR,
        paths::TEMPLATE_DIR,
        paths::RUNTIME_MANAGER_STAGING_DIR,
        paths::VOLUME_MANAGER_STAGING_DIR,
        paths::FIRECRACKER_ASSET_DIR,
        paths::FIRECRACKER_KERNEL_ASSET_DIR,
        paths::DEFAULT_KERNEL,
    ] {
        assert!(
            !lies_in(other, paths::VOLUME_CACHE_DIR),
            "{other} lies in the volume tree"
        );
        assert!(
            !lies_in(paths::VOLUME_CACHE_DIR, other),
            "{other} holds the volume tree"
        );
    }
}

#[test]
fn a_name_that_only_starts_like_the_volume_tree_is_outside_it() {
    // The tests above and below rest on this compare. A string prefix would
    // put a sibling such as `volumes-x` in the tree.
    let sibling = format!("{}-x", paths::VOLUME_CACHE_DIR);
    assert!(lies_in(paths::VOLUME_CACHE_DIR, paths::VOLUME_CACHE_DIR));
    assert!(lies_in(paths::VOLUME_LAYER_DIR, paths::VOLUME_CACHE_DIR));
    assert!(!lies_in(&sibling, paths::VOLUME_CACHE_DIR));
    assert!(!lies_in(
        format!("{sibling}/layers"),
        paths::VOLUME_CACHE_DIR
    ));
}

#[test]
fn no_sandbox_path_lies_in_the_volume_tree() {
    // A sandbox's cleanup, eviction and reaping remove what these functions
    // name. None may name the volume tree, a path in it or a path that
    // holds it, in either spelling of the id.
    for id in [
        "019e31ec-5633-7111-b27c-1b6ac5cb170a",
        "019e31ec56337111b27c1b6ac5cb170a",
    ] {
        let sandbox_paths: [PathBuf; 17] = [
            paths::sandbox_run_dir(id).into(),
            paths::sandbox_cache_dir(id).into(),
            paths::sandbox_restore_staging_dir(id, "scope").into(),
            paths::sandbox_instance_dir(id).into(),
            paths::sandbox_metadata_path(id).into(),
            paths::sandbox_rootfs_path(id).into(),
            paths::sandbox_snapshots_dir(id).into(),
            paths::sandbox_snapshot_dir(id, "sn").into(),
            paths::sandbox_snapshot_metadata_path(id, "sn").into(),
            paths::spaced_host_socket(id).into(),
            paths::net_gateway_control_socket(id).into(),
            paths::isolated_net_gateway_run_dir(id).into(),
            paths::isolated_net_gateway_control_socket(id).into(),
            paths::ssh_relay_run_dir(id).into(),
            paths::ssh_relay_socket(id, "instance"),
            paths::ssh_route(id),
            paths::jail_root(id),
        ];
        for path in sandbox_paths {
            assert!(
                !lies_in(&path, paths::VOLUME_CACHE_DIR),
                "{} lies in the volume tree",
                path.display()
            );
            assert!(
                !lies_in(paths::VOLUME_CACHE_DIR, &path),
                "{} holds the volume tree",
                path.display()
            );
        }
    }
}
