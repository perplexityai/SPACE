use serde_json::{Value, json};
use uuid::Uuid;

mod unit;

use crate::runtime::tests::{E0, E1};

const E2: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
const E3: &str = "sha256:3333333333333333333333333333333333333333333333333333333333333333";
const E4: &str = "sha256:4444444444444444444444444444444444444444444444444444444444444444";
const CLUSTER_ID: &str = "01900000-0000-7000-8000-00000000c1a0";
const H_CODE: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const H_POST: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const R_SRC: &str = "01900000-0000-7000-8000-000000000101";
const R_TWIN: &str = "01900000-0000-7000-8000-000000000202";
const R_TAG: &str = "01900000-0000-7000-8000-000000000303";
const R_POST: &str = "01900000-0000-7000-8000-000000000404";
const P_SRC: &str = "01900000-0000-7000-8000-000000000501";
const P_TWIN: &str = "01900000-0000-7000-8000-000000000502";
const P_POST: &str = "01900000-0000-7000-8000-000000000503";
const P_AUTO: &str = "01900000-0000-7000-8000-000000000504";
const CAMP_1: &str = "01900000-0000-7000-8000-000000000901";
const CAMP_2: &str = "01900000-0000-7000-8000-000000000902";

fn uuid(raw: &str) -> Uuid {
    Uuid::parse_str(raw).unwrap()
}

fn release_json(id: &str, hash: &str, tags: &[&str]) -> Value {
    rel_at(id, hash, tags, "2026-12-07T00:00:00Z")
}

fn rel_at(id: &str, hash: &str, tags: &[&str], created_at: &str) -> Value {
    json!({
        "id": id,
        "template_name": "code-runtime",
        "content_hash": hash,
        "tags": tags,
        "created_at": created_at,
    })
}

fn pop_bucket(count: u64) -> Value {
    json!({
        "sandboxes": 0,
        "sandboxes_by_lifecycle": {},
        "template_releases": count,
        "template_releases_in_use": count,
    })
}

fn pop_env(env: &str, state: &str, is_default: bool, count: u64) -> Value {
    json!({
        "environment_ref": env,
        "state": state,
        "is_default": is_default,
        "sandboxes": 0,
        "sandboxes_by_lifecycle": {},
        "sandboxes_not_runnable": 0,
        "template_releases": count,
        "template_releases_in_use": count,
    })
}

fn pool_json(
    id: &str,
    rel_id: &str,
    hash: &str,
    enabled: bool,
    owner: &str,
    slots: (u32, u32, u32),
) -> Value {
    json!({
        "id": id,
        "template_release_id": rel_id,
        "template_name": "code-runtime",
        "content_hash": hash,
        "vcpu": 2,
        "memory_mib": 2048,
        "disk_mib": 10240,
        "target_ready_slots": slots.0,
        "refill_per_tick": 2,
        "max_warming_slots": 4,
        "namespace": "space",
        "enabled": enabled,
        "encryptable": false,
        "managed_by": owner,
        "warming_slots": slots.1,
        "ready_slots": slots.2,
        "claimed_slots": 0,
        "created_at": "2026-12-07T00:00:00Z",
        "updated_at": "2026-12-07T00:00:00Z",
    })
}

fn manual_pool(id: &str, rel_id: &str, hash: &str, enabled: bool, slots: (u32, u32, u32)) -> Value {
    pool_json(id, rel_id, hash, enabled, "manual", slots)
}
