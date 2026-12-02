//! The coordinator against nftables in disposable network namespaces. Needs
//! root, iproute2 and nftables; listed in the nextest privileged group.

use super::*;
use crate::netns_tests::{TestNamespace, contained};

/// Each slot's namespace entry, redirected to the test one at its index.
pub(crate) struct Redirected(pub(crate) Vec<String>);

impl SlotHost for Redirected {
    fn namespace_path(&self, slot: &SlotInfo) -> PathBuf {
        format!("/run/netns/{}", self.0[slot.slot as usize]).into()
    }
}

pub(crate) fn list(namespace: &TestNamespace, args: &[&str]) -> Value {
    let netns = File::open(format!("/run/netns/{}", namespace.name())).unwrap();
    let budget = crate::host_command::PROBE_BUDGET;
    let output = contained(|| crate::firewall::rules::nft(&netns, args, b"", budget)).unwrap();
    assert!(output.status.success(), "nft {args:?}: {output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

/// The owned table in `namespace`, without the handles nft assigns.
pub(crate) fn owned_table(namespace: &TestNamespace) -> Vec<Value> {
    let table = ["-j", "list", "table", "ip", "space_firewall_rules"];
    let mut listed = list(namespace, &table)["nftables"].as_array().unwrap()[1..].to_vec();
    for object in &mut listed {
        for body in object.as_object_mut().unwrap().values_mut() {
            body.as_object_mut().unwrap().remove("handle");
        }
    }
    listed
}

// Catches an apply that misses the slot's namespace or touches a sibling one.
#[test]
fn applies_the_accepted_revision_only_to_the_slot_namespace() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let target = TestNamespace::create();
    let sibling = TestNamespace::create();
    let sibling_before = list(&sibling, &["-j", "list", "ruleset"]);
    let (pool, _jobs) = pool(1);
    let (_dir, store) = store(Some(12));
    set_slot(&pool, 0, SlotState::Leased, 1);
    let host = Arc::new(Redirected(vec![target.name().to_string()]));
    let request = SlotFirewallRequest {
        node_id: NODE,
        generation: 12,
        slot_id: 0,
        expected: None,
    };
    // A blocking thread the runtime starts inherits this contained namespace.
    let report = contained(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(pool.apply_firewall_rules_with(
                &store,
                request,
                host,
                Arc::new(crate::firewall::rules::nft),
            ))
            .unwrap()
    });
    let attempt = attempted(report);
    assert!(attempt.verified(), "{attempt:?}");
    let entry = format!("/run/netns/{}", target.name());
    assert_eq!(
        Some(attempt.namespace),
        identity(std::fs::metadata(entry)).ok()
    );

    assert_eq!(owned_table(&target), installed(12));
    assert_eq!(list(&sibling, &["-j", "list", "ruleset"]), sibling_before);
}

/// Unmounts and removes a namespace entry the test made, even after a failure.
struct Entry(PathBuf);

impl Drop for Entry {
    fn drop(&mut self) {
        let _ = nix::mount::umount2(&self.0, nix::mount::MntFlags::MNT_DETACH);
        let _ = std::fs::remove_file(&self.0);
    }
}

// Catches, with a sandbox namespace directory set, a sandbox namespace made,
// entered, filtered, read or removed anywhere else, a pod namespace looked for
// in that directory, or a census that does not count it as node-manager's.
#[test]
fn a_set_sandbox_netns_dir_holds_the_slot_from_setup_to_teardown() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    crate::net::set_sandbox_netns_dir_for_test(dir.path().to_str().unwrap());
    // CNI's namespace, in /run/netns, with the default route setup reads.
    let pod = TestNamespace::create();
    for args in [
        &["link", "add", "eth0", "type", "dummy"][..],
        &["addr", "add", "192.0.2.2/24", "dev", "eth0"],
        &["link", "set", "eth0", "up"],
        &["route", "add", "default", "via", "192.0.2.1"],
    ] {
        crate::netns_tests::ip(&[&["-n", pod.name()][..], args].concat());
    }
    let (pool, _jobs) = pool(1);
    let (_store_dir, store) = store(Some(12));
    set_slot(&pool, 0, SlotState::Leased, 1);
    let info = pool.all_records().unwrap().remove(0).info;
    let (ns, net) = (info.ns_name(), crate::net::NetId::from_slot_info(&info));
    let entry = Entry(dir.path().join(&ns));
    let shared = Path::new(pplx_space_netns::RUN_NETNS).join(&ns);
    let shared_before = shared.exists();
    let request = SlotFirewallRequest {
        node_id: NODE,
        generation: 12,
        slot_id: 0,
        expected: None,
    };
    // A blocking thread the runtime starts inherits this contained namespace.
    contained(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        crate::net::setup_network(&ns, &net, Some(pod.name())).unwrap();
        assert!(entry.0.exists());
        assert_eq!(shared.exists(), shared_before);
        // Startup containment finds the slot's TAP where setup put it.
        assert!(crate::slot_pool::startup_containment::contain_namespace(&ns).unwrap());
        let report = runtime
            .block_on(pool.apply_firewall_rules(&store, request))
            .unwrap();
        assert!(
            matches!(&report, SlotFirewallReport::Attempted(attempt) if attempt.verified()),
            "{report:?}"
        );
        let observed = runtime
            .block_on(pool.observe_firewall_rules(&store, NODE, 12))
            .unwrap();
        assert!(observed.census.complete(), "{:?}", observed.census);
        crate::net::teardown_network(&ns, &net, Some(pod.name())).unwrap();
    });
    assert!(!entry.0.exists());
}
