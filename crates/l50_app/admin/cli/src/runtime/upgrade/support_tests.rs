use serde_json::json;
use uuid::Uuid;

use super::{
    records::FencedPoolShape,
    support::{
        CampaignRollbackState, SavedWarmPoolConfig, canonical_digest, mark_warm_pools_retired,
        pool_shape_key, record_saved_warm_pools, saved_pool_shape_key, to_saved_config,
    },
};
use crate::admin_client::WarmPoolConfigResponse;

const P_SRC: &str = "66666666-6666-6666-6666-666666666666";
const P_POST: &str = "88888888-8888-8888-8888-888888888888";
const P_TWIN: &str = "77777777-7777-7777-7777-777777777777";
const R_SRC: &str = "44444444-4444-4444-4444-444444444444";
const H_CODE: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn uuid(s: &str) -> Uuid {
    Uuid::parse_str(s).unwrap()
}

fn manual_row(id: &str, slots: u32, enabled: bool) -> WarmPoolConfigResponse {
    serde_json::from_value(json!({
        "id": id,
        "template_release_id": R_SRC,
        "template_name": "code",
        "content_hash": H_CODE,
        "vcpu": 2,
        "memory_mib": 2048,
        "disk_mib": 10240,
        "target_ready_slots": slots,
        "refill_per_tick": 2,
        "max_warming_slots": 4,
        "namespace": "",
        "enabled": enabled,
        "encryptable": false,
        "managed_by": "manual",
        "ready_slots": slots,
        "warming_slots": 0,
        "claimed_slots": 0,
        "created_at": "2026-12-15T00:00:00Z",
        "updated_at": "2026-12-15T00:00:00Z"
    }))
    .unwrap()
}

#[test]
fn saved_pool_shape_and_retirement_helpers_preserve_snapshot_and_legacy_encryptable() {
    assert_eq!(canonical_digest("SHA256:AbCd "), "abcd");

    // Empty namespace normalizes identically across live `pool_shape_key` and `saved_pool_shape_key`.
    let raw = manual_row(P_SRC, 4, true);
    let saved = SavedWarmPoolConfig::try_from(raw.clone()).unwrap();
    assert_eq!(pool_shape_key(&raw), saved_pool_shape_key(&saved));

    // Existing guard snapshot keeps sizing immutable while setting retirement_attempted and
    // recording retired_shape (including post-snapshot encryptable changes).
    let mut saved_list = vec![saved];
    let mut enc_row = manual_row(P_SRC, 6, true);
    enc_row.encryptable = true;
    assert!(record_saved_warm_pools(
        &mut saved_list,
        [to_saved_config(&enc_row, Some(uuid(P_TWIN))).unwrap()],
    ));
    assert_eq!(saved_list[0].target_ready_slots, 4);
    assert!(!saved_list[0].pending_retirement);
    assert!(saved_list[0].retirement_attempted);
    assert_eq!(saved_list[0].replacement_twin_pool_id, Some(uuid(P_TWIN)));
    assert!(saved_pool_shape_key(&saved_list[0]).6);

    // Legacy retired_shape without `encryptable` falls back to `saved.encryptable`.
    let mut legacy = SavedWarmPoolConfig::try_from(enc_row).unwrap();
    legacy.retired_shape = Some(FencedPoolShape {
        template_release_id: legacy.template_release_id,
        template_name: legacy.template_name.clone(),
        vcpu: legacy.vcpu,
        memory_mib: legacy.memory_mib,
        disk_mib: Some(20480),
        namespace: None,
        encryptable: None,
    });
    assert!(saved_pool_shape_key(&legacy).6);

    // CLI-created pending rows refresh until mark_warm_pools_retired clears both attempt flags.
    assert!(record_saved_warm_pools(
        &mut saved_list,
        [to_saved_config(&manual_row(P_POST, 3, true), None).unwrap()],
    ));
    assert!(saved_list[1].pending_retirement);
    assert!(mark_warm_pools_retired(&mut saved_list, &[uuid(P_POST)]));
    assert!(
        saved_list[1].retired
            && !saved_list[1].pending_retirement
            && !saved_list[1].retirement_attempted
    );

    // CampaignRollbackState tracks unique source environments.
    let mut camp = CampaignRollbackState::default();
    assert!(camp.is_empty());
    let e0 = "sha256:0000000000000000000000000000000000000000000000000000000000000001"
        .parse()
        .unwrap();
    assert!(camp.record_sources([e0, e0]));
    assert_eq!(camp.source_environments, vec![e0]);
    assert!(!camp.record_sources([e0]));
}
