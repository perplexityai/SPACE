use super::*;
use pplx_space_sbx_mgr_client::proto::SandboxInfo;

fn info(sandbox_id: SandboxId, generation: i64, pod_uid: &str, pod_ip: &str) -> SandboxInfo {
    SandboxInfo {
        sandbox_id: sandbox_id.to_string(),
        execution_generation: Some(generation),
        pod_uid: Some(pod_uid.to_owned()),
        external_address: Some(pod_ip.to_owned()),
        ..Default::default()
    }
}

#[test]
fn only_the_observed_executions_address_is_taken() {
    let sandbox_id = SandboxId::new();
    let other_sandbox = SandboxId::new();
    let reported = vec![
        info(other_sandbox, 1, "pod-a", "10.0.0.1"),
        info(sandbox_id, 1, "pod-old", "10.0.0.2"),
        info(sandbox_id, 1, "pod-a", "10.0.0.3"),
    ];
    let taken = |reported, generation, pod_uid| {
        node_reported_address(reported, sandbox_id, generation, pod_uid)
    };

    assert_eq!(
        taken(reported.clone(), 1, "pod-a"),
        Some(PodIp::parse("10.0.0.3").unwrap())
    );
    assert_eq!(taken(reported.clone(), 1, "pod-new"), None);
    assert_eq!(taken(reported, 2, "pod-a"), None);
    assert_eq!(
        taken(vec![info(sandbox_id, 1, "pod-a", "not-an-ip")], 1, "pod-a"),
        None
    );
}

/// The readiness probe accepts only a node serving the target execution
/// at the probed address. For a kubelet-published address, fields an older
/// node omits are not compared; a node-reported one needs them all.
#[test]
fn a_probe_accepts_only_the_target_served_at_its_address() {
    let sandbox_id = SandboxId::new();
    let probed = PodIp::parse("10.0.0.3").unwrap();
    let target = PodProxyWaitTarget {
        pod_name: "pod",
        pod_uid: Some("pod-a"),
        generation: 1,
    };
    let degraded = SandboxInfo {
        sandbox_id: sandbox_id.to_string(),
        ..Default::default()
    };
    for source in [PodIpSource::Published, PodIpSource::NodeReported] {
        let serves =
            |info: SandboxInfo| serves_target(vec![info], sandbox_id, &target, probed, source);
        assert!(serves(info(sandbox_id, 1, "pod-a", "10.0.0.3")));
        // A recreated runtime sandbox's node reports its new allocation.
        assert!(!serves(info(sandbox_id, 1, "pod-a", "10.0.0.4")));
        assert!(!serves(info(sandbox_id, 1, "pod-b", "10.0.0.3")));
        assert!(!serves(info(sandbox_id, 2, "pod-a", "10.0.0.3")));
        assert!(!serves(info(SandboxId::new(), 1, "pod-a", "10.0.0.3")));
        assert!(!serves_target(
            Vec::new(),
            sandbox_id,
            &target,
            probed,
            source
        ));
        assert_eq!(serves(degraded.clone()), source == PodIpSource::Published);
    }
}

/// A teardown acts on a runtime its worker names by identity, skips it
/// only when the worker reports another execution, and does not read
/// missing fields or a moved address as either.
#[test]
fn a_runtime_answer_skips_only_a_worker_that_reports_another_runtime() {
    let sandbox_id = SandboxId::new();
    let probed = PodIp::parse("10.0.0.3").unwrap();
    let target = PodProxyWaitTarget {
        pod_name: "pod",
        pod_uid: Some("pod-a"),
        generation: 1,
    };
    let answer = |info: SandboxInfo| runtime_answer(vec![info], sandbox_id, &target, probed);
    assert_eq!(
        answer(info(sandbox_id, 1, "pod-a", "10.0.0.3")),
        RuntimeAnswer::Serves
    );
    // A restarted sandbox manager no longer reports the address.
    let restarted = SandboxInfo {
        external_address: None,
        ..info(sandbox_id, 1, "pod-a", "10.0.0.3")
    };
    assert_eq!(answer(restarted), RuntimeAnswer::Serves);
    for elsewhere in [
        info(sandbox_id, 1, "pod-b", "10.0.0.3"),
        info(sandbox_id, 2, "pod-a", "10.0.0.3"),
        info(SandboxId::new(), 1, "pod-a", "10.0.0.3"),
    ] {
        assert_eq!(answer(elsewhere), RuntimeAnswer::Elsewhere);
    }
    // The target's execution at another address is still a runtime to
    // clean up, so the teardown waits for an address it can confirm.
    let moved = info(sandbox_id, 1, "pod-a", "10.0.0.4");
    let unidentified_moved = SandboxInfo {
        pod_uid: None,
        ..info(sandbox_id, 1, "pod-a", "10.0.0.4")
    };
    let degraded = SandboxInfo {
        sandbox_id: sandbox_id.to_string(),
        ..Default::default()
    };
    for unconfirmed in [moved, unidentified_moved, degraded] {
        assert_eq!(answer(unconfirmed), RuntimeAnswer::Unconfirmed);
    }
}
