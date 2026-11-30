//! Canary pinning, reopened-from-skipped unstarted releases, and selected-order
//! candidate rules across `sandboxes` and `templates` campaigns.

use super::kinds::{pending_releases, templates};
use super::*;

#[tokio::test(flavor = "current_thread")]
async fn canary_pins_started_work_without_pinning_reopened_unstarted_releases() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let store_db = Db::from(db.pool.clone());
    let placed_node = NodeId::new();
    insert_ready_worker_node(&db.pool, placed_node).await?;
    upsert_snapshot(&db.pool, placed_node, SnapshotSeed::default()).await?;

    // In `canary` on `sandboxes` and `templates` campaigns, calling
    // `mark_run_started` before returning `ItemOutcome::Release` (refunding
    // `attempts` back to `0`) pins that item as the active canary subject
    // instead of rotating to an untouched subject.
    let partial_sbx_canary = insert_campaign(
        &db.pool,
        CampaignSeed {
            from: environment(8),
            to: environment(9),
            phase: CampaignPhase::Canary,
            per_node: 2,
            per_cluster: 2,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let partial_sbx_pair = pending_on(&db, partial_sbx_canary, Some(placed_node), 2).await?;
    let mut sbx_canary_cursor = None;
    let first_sbx_canary = lease_items_after(
        &store_db,
        partial_sbx_canary,
        &mut sbx_canary_cursor,
        LEASE,
        4,
    )
    .await?;
    assert_eq!(first_sbx_canary.len(), 1);
    assert_eq!(first_sbx_canary[0].subject_id, partial_sbx_pair[0]);
    assert!(mark_run_started(&db.pool, &first_sbx_canary[0]).await?);
    assert!(
        finish_item(
            &db.pool,
            &first_sbx_canary[0],
            &ItemOutcome::Release(ItemError::new("stopped upgrade temporarily held")),
        )
        .await?
    );
    let second_sbx_canary = lease_items_after(
        &store_db,
        partial_sbx_canary,
        &mut sbx_canary_cursor,
        LEASE,
        4,
    )
    .await?;
    assert_eq!(second_sbx_canary.len(), 1);
    assert_eq!(
        second_sbx_canary[0].subject_id, partial_sbx_pair[0],
        "sandboxes canary item that committed a stop before releasing must stay pinned ahead of untouched items"
    );
    // Even if the post-stop step fails (`ItemOutcome::Failed` or lease expiry)
    // and `:resume` (`retry_failed = true`) resets `attempts = 0` while
    // `sbx_canary_cursor` still points at `partial_sbx_pair[0]`, the partial
    // move marker survives so `canary` doesn't rotate to `partial_sbx_pair[1]`,
    // including across a subsequent `Release` without a second `mark_run_started`.
    assert!(
        finish_item(
            &db.pool,
            &second_sbx_canary[0],
            &ItemOutcome::Failed(ItemError::new("upgrade_stopped failed after stop")),
        )
        .await?
    );
    pause_campaign(&store_db, partial_sbx_canary, &PhaseChange::default()).await?;
    resume_campaign(&store_db, partial_sbx_canary, &PhaseChange::default(), true).await?;
    let after_failed_resume = lease_items_after(
        &store_db,
        partial_sbx_canary,
        &mut sbx_canary_cursor,
        LEASE,
        4,
    )
    .await?;
    assert_eq!(after_failed_resume.len(), 1);
    assert_eq!(
        after_failed_resume[0].subject_id, partial_sbx_pair[0],
        "partial-move canary pin must survive Failed + resume(retry_failed = true)"
    );
    assert!(
        finish_item(
            &db.pool,
            &after_failed_resume[0],
            &ItemOutcome::Release(ItemError::new("stopped sandbox still held")),
        )
        .await?
    );
    let expired_sbx_canary = lease_items_after(
        &store_db,
        partial_sbx_canary,
        &mut sbx_canary_cursor,
        LEASE,
        4,
    )
    .await?;
    assert_eq!(expired_sbx_canary.len(), 1);
    assert_eq!(expired_sbx_canary[0].subject_id, partial_sbx_pair[0]);
    lapse_leases(&db.pool, partial_sbx_canary).await?;
    let redriven = redrive_expired(&db.pool, partial_sbx_canary, 1).await?;
    assert_eq!(redriven.failed, 1);
    pause_campaign(&store_db, partial_sbx_canary, &PhaseChange::default()).await?;
    resume_campaign(&store_db, partial_sbx_canary, &PhaseChange::default(), true).await?;
    let after_redrive_resume = lease_items_after(
        &store_db,
        partial_sbx_canary,
        &mut sbx_canary_cursor,
        LEASE,
        4,
    )
    .await?;
    assert_eq!(after_redrive_resume.len(), 1);
    assert_eq!(
        after_redrive_resume[0].subject_id, partial_sbx_pair[0],
        "partial-move canary pin must survive redrive_expired + resume(retry_failed = true)"
    );
    assert!(finish_item(&db.pool, &after_redrive_resume[0], &ItemOutcome::Done).await?);

    // A `sandboxes` item that previously finished `Skipped` (`attempts = 1`)
    // and was reopened to `pending` by `insert_pending` hasn't started any work
    // on the reopened run, whether `last_error` is still `NULL` or a subsequent
    // reopened lease returned `ItemOutcome::Release("not ready")` (refunding
    // `attempts` back to `1`): if its node goes unreachable, it must not pin
    // `canary` ahead of an untouched item on a reachable node or starve
    // untouched selected items, whereas a genuine `ItemOutcome::Retry` on that
    // reopened item does pin `canary`.
    let offline_node = NodeId::new();
    insert_ready_worker_node(&db.pool, offline_node).await?;
    upsert_snapshot(&db.pool, offline_node, SnapshotSeed::default()).await?;
    let reopened_canary = insert_campaign(
        &db.pool,
        CampaignSeed {
            from: environment(9),
            to: environment(10),
            phase: CampaignPhase::Canary,
            per_node: 1,
            per_cluster: 4,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let reopened_offline = pending_on(&db, reopened_canary, Some(offline_node), 1).await?[0];
    let untouched_online = pending_on(&db, reopened_canary, Some(placed_node), 1).await?[0];
    let mut reopened_cursor = None;
    let first_skip = lease_items_after(&store_db, reopened_canary, &mut reopened_cursor, LEASE, 4)
        .await?
        .pop()
        .expect("reopened_offline leased first");
    assert_eq!(first_skip.subject_id, reopened_offline);
    assert!(
        finish_item(
            &db.pool,
            &first_skip,
            &ItemOutcome::Skipped(ItemError::new("running at first scan")),
        )
        .await?
    );
    insert_pending(
        &store_db,
        reopened_canary,
        SubjectKind::Sandbox,
        &[reopened_offline],
        MAX_ATTEMPTS,
    )
    .await?;
    // Lease the reopened item and release it before starting (`attempts`
    // refunded to `1`, `last_error` carrying the unstarted marker).
    let reopened_release =
        lease_selected_items(&store_db, reopened_canary, &[reopened_offline], LEASE, 1)
            .await?
            .pop()
            .expect("reopened_offline leased for unstarted release");
    assert!(
        finish_item(
            &db.pool,
            &reopened_release,
            &ItemOutcome::Release(ItemError::new("not ready")),
        )
        .await?
    );
    upsert_snapshot(
        &db.pool,
        offline_node,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    let leased_while_offline =
        lease_items_after(&store_db, reopened_canary, &mut reopened_cursor, LEASE, 4).await?;
    assert_eq!(leased_while_offline.len(), 1);
    assert_eq!(
        leased_while_offline[0].subject_id, untouched_online,
        "reopened-from-skipped item after Release('not ready') on unreachable node must not pin canary"
    );
    assert!(
        finish_item(
            &db.pool,
            &leased_while_offline[0],
            &ItemOutcome::Release(ItemError::new("release online")),
        )
        .await?
    );
    upsert_snapshot(&db.pool, offline_node, SnapshotSeed::default()).await?;
    let selected_pair = lease_selected_items(
        &store_db,
        reopened_canary,
        &[untouched_online, reopened_offline],
        LEASE,
        1,
    )
    .await?;
    assert_eq!(selected_pair.len(), 1);
    assert_eq!(
        selected_pair[0].subject_id, untouched_online,
        "reopened-from-skipped item after unstarted Release must not outrank earlier selected item"
    );
    assert!(
        finish_item(
            &db.pool,
            &selected_pair[0],
            &ItemOutcome::Release(ItemError::new("release untouched")),
        )
        .await?
    );
    // Once `reopened_offline` experiences a genuine `Retry`, its error is stored
    // cleanly without the unstarted prefix and it pins `canary` even if its node
    // later goes unreachable.
    let reopened_retry =
        lease_selected_items(&store_db, reopened_canary, &[reopened_offline], LEASE, 1)
            .await?
            .pop()
            .expect("reopened_offline leased for retry");
    assert!(
        finish_item(
            &db.pool,
            &reopened_retry,
            &ItemOutcome::Retry(ItemError::new("transient upgrade rpc failure")),
        )
        .await?
    );
    let retried_error: Option<String> = sqlx::query_scalar(sql!(
        "SELECT last_error FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(reopened_canary)
    .bind(reopened_offline)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        retried_error.as_deref(),
        Some("transient upgrade rpc failure")
    );
    upsert_snapshot(
        &db.pool,
        offline_node,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    let pinned_while_offline =
        lease_items_after(&store_db, reopened_canary, &mut reopened_cursor, LEASE, 4).await?;
    assert!(
        pinned_while_offline.is_empty(),
        "genuine Retry on reopened item must pin canary rather than rotating to untouched_online"
    );

    // Same guarantee for `templates` (`nodeless`): a reopened-from-skipped
    // template release that returns `Release("not ready")` must let the canary
    // cursor advance to `tpl_untouched` and must not starve `lease_selected_items`,
    // whereas a genuine `Retry` pins `canary` back onto `tpl_reopened`.
    let reopened_tpl_canary = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            from: environment(11),
            to: environment(12),
            phase: CampaignPhase::Canary,
            per_cluster: 4,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    let mut tpl_pair = pending_releases(&db, reopened_tpl_canary, 2).await?;
    tpl_pair.sort_unstable();
    let [tpl_reopened, tpl_untouched] = [tpl_pair[0], tpl_pair[1]];
    let mut tpl_cursor = None;
    let first_tpl = lease_items_after(&store_db, reopened_tpl_canary, &mut tpl_cursor, LEASE, 4)
        .await?
        .pop()
        .expect("tpl_reopened leased first");
    assert_eq!(first_tpl.subject_id, tpl_reopened);
    assert!(
        finish_item(
            &db.pool,
            &first_tpl,
            &ItemOutcome::Skipped(ItemError::new("skipped first")),
        )
        .await?
    );
    insert_pending(
        &store_db,
        reopened_tpl_canary,
        SubjectKind::TemplateRelease,
        &[tpl_reopened],
        MAX_ATTEMPTS,
    )
    .await?;
    let released_tpl =
        lease_selected_items(&store_db, reopened_tpl_canary, &[tpl_reopened], LEASE, 1)
            .await?
            .pop()
            .expect("tpl_reopened leased for unstarted release");
    assert!(
        finish_item(
            &db.pool,
            &released_tpl,
            &ItemOutcome::Release(ItemError::new("not ready")),
        )
        .await?
    );
    tpl_cursor = Some(tpl_reopened);
    let advanced_tpl =
        lease_items_after(&store_db, reopened_tpl_canary, &mut tpl_cursor, LEASE, 4).await?;
    assert_eq!(advanced_tpl.len(), 1);
    assert_eq!(
        advanced_tpl[0].subject_id, tpl_untouched,
        "reopened templates item after Release('not ready') must let canary cursor advance to untouched release"
    );
    assert!(
        finish_item(
            &db.pool,
            &advanced_tpl[0],
            &ItemOutcome::Release(ItemError::new("release untouched template")),
        )
        .await?
    );
    let selected_tpl =
        lease_selected_items(&store_db, reopened_tpl_canary, &[tpl_untouched], LEASE, 1).await?;
    assert_eq!(selected_tpl.len(), 1);
    assert_eq!(selected_tpl[0].subject_id, tpl_untouched);
    assert!(
        finish_item(
            &db.pool,
            &selected_tpl[0],
            &ItemOutcome::Release(ItemError::new("release selected template")),
        )
        .await?
    );
    let retried_tpl =
        lease_selected_items(&store_db, reopened_tpl_canary, &[tpl_reopened], LEASE, 1)
            .await?
            .pop()
            .expect("tpl_reopened leased for genuine retry");
    assert!(
        finish_item(
            &db.pool,
            &retried_tpl,
            &ItemOutcome::Retry(ItemError::new("builder busy")),
        )
        .await?
    );
    tpl_cursor = Some(tpl_reopened);
    let pinned_tpl =
        lease_items_after(&store_db, reopened_tpl_canary, &mut tpl_cursor, LEASE, 4).await?;
    assert_eq!(pinned_tpl.len(), 1);
    assert_eq!(
        pinned_tpl[0].subject_id, tpl_reopened,
        "genuine Retry on reopened templates item must pin canary back onto tpl_reopened"
    );
    assert!(finish_item(&db.pool, &pinned_tpl[0], &ItemOutcome::Done).await?);

    // Nodeless `lease_selected_items` must also order by `selected` position
    // before `LIMIT scan_limit` truncates and honor first-occurrence order when
    // `selected` repeats a subject ID.
    let nodeless_selected = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            phase: CampaignPhase::Rolling,
            per_cluster: 2,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    let mut releases = pending_releases(&db, nodeless_selected, 3).await?;
    releases.sort_unstable();
    let [r0, r1, r2] = [releases[0], releases[1], releases[2]];
    let selected_first =
        lease_selected_items(&store_db, nodeless_selected, &[r2, r0, r1, r2], LEASE, 1).await?;
    assert_eq!(
        selected_first
            .iter()
            .map(|i| i.subject_id)
            .collect::<Vec<_>>(),
        vec![r2],
        "nodeless lease_selected_items must apply selected order before LIMIT scan_limit"
    );
    assert!(
        finish_item(
            &db.pool,
            &selected_first[0],
            &ItemOutcome::Release(ItemError::new("release r2")),
        )
        .await?
    );
    let selected_dup =
        lease_selected_items(&store_db, nodeless_selected, &[r2, r2, r0, r1], LEASE, 2).await?;
    assert_eq!(
        selected_dup
            .iter()
            .map(|i| i.subject_id)
            .collect::<Vec<_>>(),
        vec![r2, r0],
        "duplicate subject IDs in selected must deduplicate before LIMIT scan_limit"
    );
    Ok(())
}
