//! Each read returns what the production writers stored for its key, and
//! nothing of another node's, facet's or element's rows.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{insert_ready_worker_node, try_pg_test_db};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;
use serde_json::json;

use super::{facet_conditions, facet_status};
use crate::conditions::{clear_apply_failed, record_apply_failed};
use crate::observed_status::{touch, upsert_sandbox_network_policies};

const FACET: &str = "network-policy";
const OTHER_FACET: &str = "sandbox-inventory";

/// The `rows` input `upsert_sandbox_network_policies` takes for one sandbox
/// with no `sandboxes` row: an egress-deny policy at `generation`.
fn policy_rows(sandbox_id: SandboxId, generation: i64) -> serde_json::Value {
    json!([{
        "sandbox_id": sandbox_id.to_string(),
        "observed_network_policy_json": {"egress_default_action": "deny", "generation": generation},
        "observed_network_policy_generation": generation,
        "observed_network_policy_source": "sandbox",
        "observed_network_policy_authority": "cluster",
    }])
}

#[tokio::test(flavor = "current_thread")]
async fn facet_status_returns_the_row_the_writers_stored() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let other_node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_ready_worker_node(&db.pool, other_node_id).await?;
    let sandbox_id = SandboxId::new();
    let element = format!("sandbox:{sandbox_id}");

    assert_eq!(
        facet_status(&db.pool, node_id, FACET, &element).await?,
        None
    );

    upsert_sandbox_network_policies(&db.pool, node_id, &policy_rows(sandbox_id, 4), FACET).await?;
    upsert_sandbox_network_policies(&db.pool, other_node_id, &policy_rows(sandbox_id, 9), FACET)
        .await?;
    let written = facet_status(&db.pool, node_id, FACET, &element)
        .await?
        .ok_or("no row after the upsert")?;
    assert_eq!(
        written.observed_payload,
        Some(json!({"egress_default_action": "deny", "generation": 4}))
    );
    assert_eq!(written.observed_generation, Some(4));
    assert_eq!(written.observed_at, written.updated_at);
    assert_eq!(
        facet_status(&db.pool, node_id, OTHER_FACET, &element).await?,
        None
    );

    // A later touch moves only `updated_at`, so the two columns differ.
    touch(&db.pool, node_id, FACET, Some(&element)).await?;
    let touched = facet_status(&db.pool, node_id, FACET, &element)
        .await?
        .ok_or("no row after the touch")?;
    assert_eq!(touched.observed_payload, written.observed_payload);
    assert_eq!(touched.observed_generation, Some(4));
    assert_eq!(touched.observed_at, written.observed_at);
    assert!(touched.updated_at > written.updated_at);

    // A touched key with no observation reads back SQL NULL as `None`.
    let empty_element = format!("sandbox:{}", SandboxId::new());
    touch(&db.pool, node_id, FACET, Some(&empty_element)).await?;
    let empty = facet_status(&db.pool, node_id, FACET, &empty_element)
        .await?
        .ok_or("no row after touching an empty key")?;
    assert_eq!(empty.observed_payload, None);
    assert_eq!(empty.observed_generation, None);
    assert_eq!(
        facet_status(&db.pool, other_node_id, FACET, &empty_element).await?,
        None
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn facet_conditions_returns_the_conditions_the_writers_stored() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let other_node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_ready_worker_node(&db.pool, other_node_id).await?;
    let element = format!("sandbox:{}", SandboxId::new());
    let clean_element = format!("sandbox:{}", SandboxId::new());
    for (node, element) in [
        (node_id, &element),
        (node_id, &clean_element),
        (other_node_id, &element),
    ] {
        touch(&db.pool, node, FACET, Some(element)).await?;
    }

    touch(&db.pool, node_id, OTHER_FACET, Some(&element)).await?;
    record_apply_failed(
        &db.pool,
        node_id,
        OTHER_FACET,
        Some(&element),
        "other facet",
    )
    .await?;
    record_apply_failed(&db.pool, node_id, FACET, Some(&element), "apply failed").await?;
    let conditions = facet_conditions(&db.pool, node_id, FACET, &element).await?;
    let [condition] = conditions.as_slice() else {
        return Err(format!("expected one condition, got {conditions:?}").into());
    };
    assert_eq!(condition.condition_type, "ApplyFailed");
    assert_eq!(condition.condition_status, "True");
    assert_eq!(condition.reason.as_deref(), Some("ReconcileFailed"));
    assert_eq!(condition.message.as_deref(), Some("apply failed"));
    assert_eq!(condition.last_transition_at, condition.updated_at);
    // A repeat failure keeps the transition time and moves only `updated_at`.
    record_apply_failed(
        &db.pool,
        node_id,
        FACET,
        Some(&element),
        "apply failed again",
    )
    .await?;
    let repeated = facet_conditions(&db.pool, node_id, FACET, &element).await?;
    let [repeat] = repeated.as_slice() else {
        return Err(format!("expected one condition, got {repeated:?}").into());
    };
    assert_eq!(repeat.message.as_deref(), Some("apply failed again"));
    assert_eq!(repeat.last_transition_at, condition.last_transition_at);
    assert!(repeat.updated_at > condition.updated_at);
    assert!(
        facet_conditions(&db.pool, node_id, FACET, &clean_element)
            .await?
            .is_empty()
    );
    assert!(
        facet_conditions(&db.pool, other_node_id, FACET, &element)
            .await?
            .is_empty()
    );

    clear_apply_failed(&db.pool, node_id, FACET, Some(&element)).await?;
    assert!(
        facet_conditions(&db.pool, node_id, FACET, &element)
            .await?
            .is_empty()
    );
    Ok(())
}
