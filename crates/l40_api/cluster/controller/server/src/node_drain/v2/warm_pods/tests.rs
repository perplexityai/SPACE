//! Which warm-pool pods hold a drain call.

use super::*;

/// A live pod of `slot_id` reserving `sandbox_id`.
fn pod(sandbox_id: SandboxId, slot_id: Uuid) -> WarmPod {
    WarmPod {
        name: format!("space-sbx-{}", sandbox_id.as_uuid().simple()),
        sandbox_id: Some(sandbox_id),
        slot_id: Some(slot_id),
        terminal: false,
        terminating: false,
    }
}

fn slot(
    sandbox_id: SandboxId,
    slot_id: Uuid,
    state: PoolSlotState,
    claim_id: Option<Uuid>,
) -> PoolReservationEvidence {
    PoolReservationEvidence {
        slot_id,
        reserved_sandbox_id: sandbox_id,
        state,
        k8s_node_name: Some("worker-a.synthetic.internal".to_owned()),
        claim_id,
    }
}

/// One case per way a pod can read: what holds the call is a pod the
/// reconciler is deleting or will delete, or one that can't be told apart;
/// a terminal pod, a claimed one and a live one nothing evicts don't.
#[test]
fn a_pod_holds_the_call_only_while_the_reconciler_evicts_it() {
    use PoolSlotState::{Bound, Claimed, CleanupPending, Ready, Warming};
    let claim = Some(Uuid::now_v7());
    let live = |pod| pod;
    let ending = |pod| WarmPod {
        terminating: true,
        ..pod
    };
    let exited = |pod| WarmPod {
        terminal: true,
        ..pod
    };
    let no_sandbox = |pod| WarmPod {
        sandbox_id: None,
        ..pod
    };
    let no_slot = |pod| WarmPod {
        slot_id: None,
        ..pod
    };
    let no_ids_exited = |pod| WarmPod {
        sandbox_id: None,
        slot_id: None,
        terminal: true,
        ..pod
    };
    // (case, pod, has a sandboxes row, its slot row, holds)
    type Case = (
        &'static str,
        fn(WarmPod) -> WarmPod,
        bool,
        Option<(PoolSlotState, Option<Uuid>)>,
        bool,
    );
    #[rustfmt::skip]
    let cases: [Case; 13] = [
        ("warming slot", live, false, Some((Warming, None)), true),
        ("ready slot", live, false, Some((Ready, None)), true),
        ("fenced for delete", live, false, Some((Claimed, None)), true),
        ("terminating, slot row reaped", ending, false, None, true),
        ("claimed before its bind", live, false, Some((Claimed, claim)), false),
        ("bound: a user's sandbox", live, true, Some((Bound, claim)), false),
        ("an open slot whose sandbox has a row", live, true, Some((Ready, None)), false),
        ("cleanup pending", live, false, Some((CleanupPending, claim)), false),
        ("live, no slot row and no sandbox row", live, false, None, false),
        ("terminal", exited, false, Some((Ready, None)), false),
        ("no readable sandbox id", no_sandbox, false, None, true),
        ("no readable slot id", no_slot, false, None, true),
        ("no readable ids, terminal", no_ids_exited, false, None, false),
    ];
    for (case, shape, has_row, slot_row, holds_call) in cases {
        let (sandbox_id, slot_id) = (SandboxId::new(), Uuid::now_v7());
        let with_rows: BTreeSet<_> = has_row.then_some(sandbox_id).into_iter().collect();
        let slots: Vec<_> = slot_row
            .map(|(state, claim)| slot(sandbox_id, slot_id, state, claim))
            .into_iter()
            .collect();
        let held = holds(&shape(pod(sandbox_id, slot_id)), &with_rows, &slots);
        assert_eq!(held, holds_call, "{case}");
    }
}

/// An open slot row holds only the pod of that slot: a pod that carries
/// another slot's id, or a slot reserving another sandbox, doesn't match.
#[test]
fn only_the_pods_own_slot_row_counts() {
    let (sandbox_id, slot_id) = (SandboxId::new(), Uuid::now_v7());
    let live = pod(sandbox_id, slot_id);
    let none = BTreeSet::new();
    let other_slot = slot(sandbox_id, Uuid::now_v7(), PoolSlotState::Ready, None);
    let other_sandbox = slot(SandboxId::new(), slot_id, PoolSlotState::Ready, None);
    assert!(!holds(&live, &none, &[other_slot, other_sandbox]));
}

/// The status counts every holding pod and names the first few.
#[test]
fn the_status_counts_the_pods_and_names_a_few() {
    assert_eq!(waiting_status(&[]), None);
    let pods: Vec<_> = (0..5)
        .map(|_| pod(SandboxId::new(), Uuid::now_v7()))
        .chain([WarmPod {
            sandbox_id: None,
            ..pod(SandboxId::new(), Uuid::now_v7())
        }])
        .collect();
    let status = waiting_status(&pods).expect("a status");
    assert!(
        status.contains("evict 6 unclaimed warm-pool slots"),
        "{status}"
    );
    for named in &pods[..NAMED] {
        assert!(
            status.contains(&named.sandbox_id.unwrap().to_string()),
            "{status}"
        );
    }
    assert!(
        !status.contains(&pods[NAMED].sandbox_id.unwrap().to_string()),
        "{status}"
    );
    assert!(status.ends_with("and 3 more"), "{status}");

    let unreadable = waiting_status(&pods[NAMED + 2..]).expect("a status");
    assert!(
        unreadable.contains(&format!("pod {}", pods[NAMED + 2].name)),
        "{unreadable}"
    );
}
