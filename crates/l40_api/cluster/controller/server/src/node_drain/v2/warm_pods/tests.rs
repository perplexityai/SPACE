//! Which warm-pool pods hold a drain call.

use super::*;

fn pod(sandbox_id: Option<SandboxId>, terminal: bool) -> WarmPod {
    WarmPod {
        name: "space-sbx-synthetic-g1".to_owned(),
        sandbox_id,
        terminal,
    }
}

/// A non-terminal pod holds unless its sandbox has a row; one whose id
/// can't be read holds; a terminal pod never does, and its id isn't read.
#[test]
fn a_pod_holds_the_call_while_live_and_rowless() {
    let (with_row, rowless) = (SandboxId::new(), SandboxId::new());
    let rows = BTreeSet::from([with_row]);
    // (case, sandbox id, terminal, holds)
    #[rustfmt::skip]
    let cases = [
        ("live, no row", Some(rowless), false, true),
        ("live, with a row: a claimed slot", Some(with_row), false, false),
        ("live, no readable sandbox id", None, false, true),
        ("terminal, no row", Some(rowless), true, false),
        ("terminal, no readable sandbox id", None, true, false),
    ];
    for (case, sandbox_id, terminal, holds_call) in cases {
        assert_eq!(
            holds(&pod(sandbox_id, terminal), &rows),
            holds_call,
            "{case}"
        );
    }
    let pods = [
        pod(Some(rowless), true),
        pod(Some(with_row), false),
        pod(None, false),
    ];
    assert_eq!(sandbox_ids(&pods), [with_row]);
}

/// The status counts every holding pod and names the first few, a pod
/// with no readable id by its name.
#[test]
fn the_status_counts_the_pods_and_names_a_few() {
    let mut pods: Vec<_> = (0..4).map(|_| pod(Some(SandboxId::new()), false)).collect();
    pods.insert(1, pod(None, false));
    let named = [pods[0].sandbox_id.unwrap(), pods[2].sandbox_id.unwrap()];
    assert_eq!(
        waiting_status(&pods).as_deref(),
        Some(
            format!(
                "waiting for 5 warm-pool pods with no sandbox row to leave the cordoned node \
                 before calling DrainNode: {}, pod space-sbx-synthetic-g1 (no readable sandbox \
                 id), {}, and 2 more",
                named[0], named[1]
            )
            .as_str()
        )
    );
}
