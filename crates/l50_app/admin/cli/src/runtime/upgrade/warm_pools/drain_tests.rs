use std::time::Duration;

use pplx_space_execution_spec::EnvironmentReference;
use serde_json::json;
use uuid::Uuid;

use super::{
    DrainGateSpec, PoolOrigin, PreservedTwinMap, RetireWarmPoolsReport, classify_pool_origins,
    count_open_retired_slots, evaluate_drain_gate, wait_for_drain_gate_with,
};
use crate::{
    admin_client::{CliError, WarmPoolConfigResponse},
    runtime::tests::{E0, E1},
    runtime::upgrade::{
        ClusterIdentity, UpgradeState,
        support::{
            CampaignRollbackState, PreCampaignBaseline, UpgradeDeadline, WireTemplateRelease,
            pool_shape_key,
        },
        warm_pools_tests::{
            CLUSTER_ID, H_CODE, H_NEW, H_POST, P_AUTO, P_CUR, P_POST, P_SRC, P_TWIN, R_CUR, R_POST,
            R_SRC, R_TAG, R_TWIN, auto_pool, manual_pool, parses, release_json, uuid,
        },
    },
};

#[tokio::test]
async fn retire_warm_pools_cli_pool_origin_drain_gate_and_snapshot_invariants() {
    assert!(parses(&format!("retire-warm-pools --to {E1}")));
    assert!(parses(&format!(
        "retire-warm-pools --to {E1} --from {E0} --allow-twinless-disable --skip-drain-gate --dry-run --json"
    )));
    assert!(!parses("retire-warm-pools"));

    let (e0, e1): (EnvironmentReference, EnvironmentReference) =
        (E0.parse().unwrap(), E1.parse().unwrap());
    let cluster = ClusterIdentity {
        id: uuid(CLUSTER_ID),
        name: "prod-1".into(),
    };
    let mut state = UpgradeState::new(&cluster);
    state.target_environment = Some(e1);
    state.campaign = CampaignRollbackState {
        source_environments: vec![e0],
        baseline: Some(PreCampaignBaseline {
            exclusively_on_sources: false,
            non_target_releases: Some(1),
            release_ids: vec![uuid(R_SRC), uuid(R_POST)],
            pool_ids: vec![uuid(P_SRC), uuid(P_POST)],
            build_keys: vec![
                format!("code@{}", H_CODE.trim_start_matches("sha256:")),
                format!("code@{}", H_POST.trim_start_matches("sha256:")),
            ],
        }),
        twin_release_ids: vec![uuid(R_TWIN)],
    };
    state.created_warm_pool_ids = vec![uuid(P_TWIN)];

    let releases: Vec<WireTemplateRelease> = serde_json::from_value(json!([
        release_json(R_SRC, H_CODE, &["latest"]),
        release_json(R_TWIN, H_CODE, &[]),
        release_json(R_TAG, H_CODE, &["canary"]),
        release_json(R_POST, H_POST, &["latest"]),
    ]))
    .unwrap();
    let pools: Vec<WarmPoolConfigResponse> = serde_json::from_value(json!([
        manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
        manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)),
        manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2)),
    ]))
    .unwrap();

    let no_base = UpgradeState::new(&cluster);
    let classify = |ps: &[WarmPoolConfigResponse],
                    st: &UpgradeState,
                    counts: (u64, u64, u64),
                    flags: (bool, bool)| {
        classify_pool_origins(ps, &releases, st, &[e0], counts, flags)
    };
    let is_unv = |o: PoolOrigin| matches!(o, PoolOrigin::Unverified(_));

    let origins = classify(&pools, &state, (1, 0, 1), (true, true));
    assert_eq!(origins[&uuid(P_SRC)], PoolOrigin::PreUpgradeSource);
    assert_eq!(origins[&uuid(P_TWIN)], PoolOrigin::TargetTwin);
    assert_eq!(origins[&uuid(P_POST)], PoolOrigin::PostCutoverBuild);

    // An untagged post-baseline twin without recorded twin IDs stays TargetTwin on retry even
    // after source_in_use drops to 0.
    let mut unrecorded_twin_state = state.clone();
    unrecorded_twin_state.campaign.twin_release_ids.clear();
    unrecorded_twin_state.created_warm_pool_ids.clear();
    let initial_unrec = classify(&pools, &unrecorded_twin_state, (1, 0, 1), (true, true));
    let retry_unrec = classify(&pools, &unrecorded_twin_state, (0, 0, 1), (true, true));
    assert_eq!(initial_unrec[&uuid(P_TWIN)], PoolOrigin::TargetTwin);
    assert_eq!(retry_unrec[&uuid(P_TWIN)], PoolOrigin::TargetTwin);

    let u_post = classify(&pools, &state, (1, 0, 1), (true, false))[&uuid(P_POST)];
    let u_other = classify(&pools, &state, (1, 1, 1), (true, true))[&uuid(P_SRC)];
    let unconf = classify(&pools, &state, (2, 0, 2), (true, true));
    assert!(is_unv(u_post) && is_unv(u_other));
    assert!(is_unv(unconf[&uuid(P_TWIN)]) && is_unv(unconf[&uuid(P_SRC)]));

    let pb: Vec<WarmPoolConfigResponse> = serde_json::from_value(json!([
        manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
        manual_pool(P_CUR, R_CUR, H_NEW, true, (2, 0, 2)),
    ]))
    .unwrap();
    let pb_ok = classify(&pb, &state, (1, 0, 1), (true, true))[&uuid(P_CUR)];
    assert_eq!(pb_ok, PoolOrigin::PostCutoverBuild);
    let pb_bad = classify(&pb, &state, (2, 0, 1), (true, true))[&uuid(P_CUR)];
    assert!(is_unv(pb_bad));

    // Drain gate fails closed on unclassified autoscaler pools, re-enabled retired manual pools,
    // and mutated twin shape/capacity.
    let gate_for = |ps, orig, st, tw, ret| {
        DrainGateSpec::new((ps, &releases, orig), st, &[e0], (tw, ret), (0, 1), true)
    };
    let has_issue = |ps: &[WarmPoolConfigResponse], g: &DrainGateSpec, needle: &str| {
        evaluate_drain_gate(ps, g, 0)
            .iter()
            .any(|m| m.contains(needle))
    };
    let auto_only: Vec<WarmPoolConfigResponse> =
        serde_json::from_value(json!([auto_pool(P_AUTO, R_SRC, true)])).unwrap();
    let auto_orig = classify(&auto_only, &no_base, (1, 0, 1), (true, true));
    let auto_gate = gate_for(
        &auto_only,
        &auto_orig,
        &no_base,
        PreservedTwinMap::new(),
        vec![],
    );
    assert!(has_issue(&auto_only, &auto_gate, "cannot be verified"));

    let s0 = (Some(uuid(R_TWIN)), pool_shape_key(&pools[0]));
    let preserved = PreservedTwinMap::from([(uuid(P_TWIN), vec![s0.clone()])]);
    let m_gate = gate_for(&pools, &origins, &state, preserved, vec![uuid(P_SRC)]);
    assert!(has_issue(&pools, &m_gate, "retired source manual"));

    let mut reshaped = pools.clone();
    reshaped[0].enabled = false;
    reshaped[1].disk_mib = Some(20480);
    reshaped[2].enabled = false;
    let ext_gate = gate_for(&pools, &origins, &state, PreservedTwinMap::new(), vec![]);
    assert_eq!(count_open_retired_slots(&reshaped, &m_gate), 4);
    assert_eq!(count_open_retired_slots(&reshaped, &ext_gate), 4);
    reshaped[0].ready_slots = 0;
    assert_eq!(count_open_retired_slots(&reshaped, &m_gate), 0);
    assert!(has_issue(&reshaped, &m_gate, "shape changed during drain"));

    let s1 = (Some(uuid(R_TWIN)), pool_shape_key(&reshaped[1]));
    let shared_tw = PreservedTwinMap::from([(uuid(P_TWIN), vec![s0, s1])]);
    let sh_gate = gate_for(&pools, &origins, &state, shared_tw, vec![uuid(P_SRC)]);
    assert!(has_issue(&reshaped, &sh_gate, "shape changed during drain"));
    reshaped[1].disk_mib = pools[0].disk_mib;
    reshaped[1].target_ready_slots = 0;
    assert!(has_issue(&reshaped, &m_gate, "lost readiness"));

    // Guard-snapshot entries keep their sizing immutable; pending retirement entries refresh on
    // retry until retirement is confirmed; unobserved releases fail closed.
    let mut unobs_row: WarmPoolConfigResponse =
        serde_json::from_value(manual_pool(P_TWIN, R_CUR, H_CODE, true, (4, 0, 4))).unwrap();
    unobs_row.template_release_id = Uuid::from_u128(0xdeadbeef);
    let unobs_state = UpgradeState {
        campaign: CampaignRollbackState {
            source_environments: vec![e0],
            baseline: state.campaign.baseline.clone(),
            twin_release_ids: vec![],
        },
        ..UpgradeState::new(&cluster)
    };
    let unobs_orig = classify(&[unobs_row], &unobs_state, (1, 0, 1), (true, true));
    assert_ne!(unobs_orig[&uuid(P_TWIN)], PoolOrigin::TargetTwin);

    // Unverified disabled manual pool with open slots counts toward open_retired_slots.
    let unv_disabled: Vec<WarmPoolConfigResponse> =
        serde_json::from_value(json!([manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 3))]))
            .unwrap();
    let unv_orig = classify(&unv_disabled, &no_base, (1, 0, 1), (true, true));
    let unv_gate = gate_for(
        &unv_disabled,
        &unv_orig,
        &no_base,
        PreservedTwinMap::new(),
        vec![],
    );
    assert_eq!(count_open_retired_slots(&unv_disabled, &unv_gate), 3);
}

#[tokio::test(start_paused = true)]
async fn drain_gate_expiry_uses_observed_disabled_twin_under_virtual_time() {
    let drained_src: WarmPoolConfigResponse =
        serde_json::from_value(manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0))).unwrap();
    let disabled_twin: WarmPoolConfigResponse =
        serde_json::from_value(manual_pool(P_TWIN, R_TWIN, H_CODE, false, (0, 0, 0))).unwrap();
    let pools = vec![drained_src.clone(), disabled_twin.clone()];
    let rel_json = json!([
        release_json(R_SRC, H_CODE, &["latest"]),
        release_json(R_TWIN, H_CODE, &[])
    ]);
    let releases: Vec<WireTemplateRelease> = serde_json::from_value(rel_json).unwrap();
    let origins = [
        (uuid(P_SRC), PoolOrigin::PreUpgradeSource),
        (uuid(P_TWIN), PoolOrigin::TargetTwin),
    ]
    .into_iter()
    .collect();
    let preserved = PreservedTwinMap::from([(
        uuid(P_TWIN),
        vec![(Some(uuid(R_TWIN)), pool_shape_key(&disabled_twin))],
    )]);
    let cid = ClusterIdentity {
        id: uuid(CLUSTER_ID),
        name: "prod-1".into(),
    };
    let state = UpgradeState::new(&cid);
    let gate = DrainGateSpec::new(
        (&pools, &releases, &origins),
        &state,
        &[E0.parse().unwrap()],
        (preserved, vec![uuid(P_SRC)]),
        (0, 1),
        true,
    );
    let mut report = RetireWarmPoolsReport::empty_for_test(E1.parse().unwrap());
    let dl = UpgradeDeadline::new(Duration::from_millis(50)).unwrap();
    let mut observations = 0usize;
    let start = tokio::time::Instant::now();
    let err = wait_for_drain_gate_with(
        &mut report,
        &gate,
        Duration::from_millis(20),
        dl,
        false,
        || {
            observations += 1;
            let rows = vec![drained_src.clone(), disabled_twin.clone()];
            async move { Ok(rows) }
        },
    )
    .await
    .unwrap_err();
    assert!(start.elapsed() >= Duration::from_millis(50) && observations >= 1);
    let CliError::Upgrade { output, summary } = err else {
        panic!("unexpected error: {err:?}");
    };
    assert!(
        summary.contains("warm-pool drain gate did not converge"),
        "{summary}"
    );
    assert!(output.contains("lost readiness"), "{output}");

    // A first drain-list fetch that times out must clear the planning slot count (`Some(0)`).
    let dl2 = UpgradeDeadline::new(Duration::from_millis(50)).unwrap();
    let terr = wait_for_drain_gate_with(
        &mut report,
        &gate,
        Duration::from_millis(20),
        dl2,
        true,
        std::future::pending::<Result<Vec<WarmPoolConfigResponse>, CliError>>,
    )
    .await
    .unwrap_err();
    let CliError::Upgrade { output, summary } = terr else {
        panic!("unexpected error: {terr:?}");
    };
    assert!(summary.contains("timed out"), "{summary}");
    let body: serde_json::Value = serde_json::from_str(&output).unwrap();
    assert!(body.get("open_retired_slots").is_none(), "{output}");
    let f = super::is_definitive_pre_retire_refusal;
    assert!(f(&CliError::Transport(super::PRE_WRITE_TIMEOUT.into())));
    assert!(!f(&CliError::Transport("in-flight".into())));
}
