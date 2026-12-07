//! `FetchFirewallRules` through the real auth layer and a TokenReview double.
//! The store's tests cover which parts are present and how they decode.

use super::*;
use crate::proto::{
    FetchFirewallRulesRequest, FetchFirewallRulesResponse, FirewallRulesAssignment,
    FirewallRulesPendingRound, cluster_api_client::ClusterApiClient,
};
use pplx_space_cluster_trigger_queue::enqueue_triggers_tx;
use pplx_space_firewall_rules_model::Enrollment;
use pplx_space_firewall_rules_store::test_support::{
    node_row_versions, rollout, save_targets, set_phase,
};
use pplx_space_firewall_rules_store::{
    Issuance, LeasedTarget, Opening, Requeue, RolloutId, Wakeup, issue_first_assignment,
    lease_targets, open_round, read_rollout, requeue,
};
use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_rpc_auth::test_support::{
    TokenReviewStatus, pod_bound_service_account_status, projected_token, service_account_status,
};
use pplx_space_state_reconciliation::ReconcileReason;
use tonic::transport::Channel;

mod report;

const AUDIENCE: &str = "space-cluster-api";
const NODE_CTL: &str = "system:serviceaccount:space:space-node-ctl";

/// Two rules out of name order, the first with two comparisons, in canonical
/// form, which jsonb's own text isn't.
const ORDERED: &str = concat!(
    r#"[{"id":"web","all_of":["#,
    r#"{"left":{"payload":{"protocol":"tcp","field":"sport"}},"op":"==","right":1024},"#,
    r#"{"left":{"payload":{"protocol":"tcp","field":"dport"}},"op":"==","right":80}]},"#,
    r#"{"id":"dns","all_of":["#,
    r#"{"left":{"payload":{"protocol":"udp","field":"dport"}},"op":"==","right":53}]}]"#,
);
const SSH: &str = r#"[{"id":"ssh","all_of":[{"left":{"payload":{"protocol":"tcp","field":"dport"}},"op":"==","right":22}]}]"#;

/// Serve `service`, reviewing each token as its status. With `grant`,
/// node-ctl holds the fetch authority through its setting.
async fn serve(
    service: ClusterApiService,
    reviews: Vec<(String, TokenReviewStatus)>,
    grant: bool,
) -> TestResult<ReviewedClusterApi> {
    serve_granting(service, reviews, grant, false).await
}

/// [`serve`], with node-ctl holding the fetch and report authorities as asked.
async fn serve_granting(
    service: ClusterApiService,
    reviews: Vec<(String, TokenReviewStatus)>,
    fetch: bool,
    report: bool,
) -> TestResult<ReviewedClusterApi> {
    serve_reviewed(
        service,
        "space-node-ctl,space-template-manager",
        fetch.then_some("space-node-ctl"),
        report.then_some("space-node-ctl"),
        move |spec| {
            reviews
                .iter()
                .find(|(token, _)| Some(token) == spec.token.as_ref())
                .map(|(_, status)| status.clone())
                .unwrap()
        },
    )
    .await
}

/// Every PERMISSION_DENIED reason looks the same to the caller.
fn denied<T>() -> Result<T, (Code, String)> {
    Err((
        Code::PermissionDenied,
        "the caller may not fetch firewall rules".to_owned(),
    ))
}

/// Fetch with `bearer`, or with no authorization header.
async fn fetch(
    client: &mut ClusterApiClient<Channel>,
    bearer: Option<&str>,
) -> TestResult<Result<FetchFirewallRulesResponse, (Code, String)>> {
    let mut request = Request::new(FetchFirewallRulesRequest {});
    if let Some(bearer) = bearer {
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {bearer}").parse()?);
    }
    Ok(client
        .fetch_firewall_rules(request)
        .await
        .map(tonic::Response::into_inner)
        .map_err(|status| (status.code(), status.message().to_owned())))
}

/// node-ctl's token, pod-bound to `name` and `uid`.
fn node_ctl_on(name: &str, uid: &str) -> TokenReviewStatus {
    pod_bound_service_account_status(AUDIENCE, NODE_CTL, name, uid)
}

/// A Kubernetes registration with its inventory name and UID.
async fn register(
    pool: &sqlx::PgPool,
    role: &str,
    state: &str,
    address: &str,
    name: &str,
    uid: &str,
) -> TestResult<NodeId> {
    register_as(pool, NodeId::new(), role, state, address, name, uid).await
}

/// [`register`] under `node`.
async fn register_as(
    pool: &sqlx::PgPool,
    node: NodeId,
    role: &str,
    state: &str,
    address: &str,
    name: &str,
    uid: &str,
) -> TestResult<NodeId> {
    let mut tx = pool.begin().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id: node,
            name,
            uid,
            role: pplx_space_node_model::NodeRole::parse(role)?,
            address: Some(address),
            state,
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    registered
        .then_some(())
        .ok_or("the registration wrote nothing")?;
    Ok(node)
}

async fn insert_revision(pool: &sqlx::PgPool, rules: &str) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_revisions (id, ruleset_format_version, ruleset)
         VALUES ($1, 1, $2::jsonb)"
    ))
    .bind(id)
    .bind(rules)
    .execute(pool)
    .await?;
    Ok(id)
}

/// Give `node` an assignment to `revision` and a pending round, asking about
/// the generation `round` names, returning the response that carries them.
async fn give_work(
    pool: &sqlx::PgPool,
    node: NodeId,
    generation: u64,
    (revision, rules): (Uuid, &str),
    round: (u64, u64),
) -> TestResult<FetchFirewallRulesResponse> {
    let issued_at = time::OffsetDateTime::from_unix_timestamp_nanos(
        1_790_000_000_000_000_000 + i128::from(round.0) * 1_000_123_000,
    )?;
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_node_assignments (node_id, assignment_generation, revision_id)
         VALUES ($1, $2, $3)"
    ))
    .bind(node)
    .bind(i64::try_from(generation)?)
    .bind(revision)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_node_observations (
             node_id, manager_epoch, pending_round, pending_round_issued_at,
             pending_assignment_generation
         )
         VALUES ($1, 1, $2, $3, $4)"
    ))
    .bind(node)
    .bind(i64::try_from(round.0)?)
    .bind(issued_at)
    .bind(i64::try_from(round.1)?)
    .execute(pool)
    .await?;
    Ok(response(
        node,
        generation,
        (revision, rules),
        round,
        issued_at,
    ))
}

fn response(
    node: NodeId,
    generation: u64,
    (revision, rules): (Uuid, &str),
    (round, round_generation): (u64, u64),
    issued_at: time::OffsetDateTime,
) -> FetchFirewallRulesResponse {
    FetchFirewallRulesResponse {
        node_id: node.to_string(),
        assignment: Some(FirewallRulesAssignment {
            generation,
            revision_id: revision.to_string(),
            revision: format!(r#"{{"schema_version":1,"rules":{rules}}}"#),
        }),
        pending_round: Some(FirewallRulesPendingRound {
            round,
            issued_at: Some(std::time::SystemTime::from(issued_at).into()),
            assignment_generation: Some(round_generation),
        }),
    }
}

/// Only node-ctl, bound by reviewed name and UID to exactly one live worker,
/// learns that worker's instructions, and never by its address: the server's
/// peer address is worker B's. The service reads the enrollment switch on at
/// startup; the builder, the deleted worker and the rest are refused before
/// enrollment counts, as a cluster node is, by the worker-only lookup. A's
/// round asks about generation 0, not its assignment's. A revision that
/// doesn't decode is an error, not no work.
#[tokio::test(flavor = "current_thread")]
async fn fetch_serves_only_node_ctl_on_its_own_enrolled_worker() -> TestResult {
    let Some((fixture, service)) = from_env(Some("true")).await? else {
        return Ok(());
    };
    let pool = fixture.db.pool.clone();
    let pool = &pool;
    let ordered = insert_revision(pool, ORDERED).await?;
    let ssh = insert_revision(pool, SSH).await?;

    let a = register(pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    let b = register(pool, "worker", "ready", "127.0.0.1", "worker-b", "uid-b").await?;
    register(pool, "builder", "ready", "192.0.2.12", "builder-x", "uid-x").await?;
    let deleted = register(pool, "worker", "deleted", "192.0.2.13", "worker-d", "uid-d").await?;
    register(pool, "worker", "ready", "192.0.2.14", "worker-t", "uid-t").await?;
    register(pool, "worker", "ready", "192.0.2.15", "worker-t", "uid-t2").await?;
    let unsynced = register(pool, "worker", "ready", "192.0.2.16", "worker-n", "uid-n").await?;
    sqlx::query(sql!(
        "UPDATE node_k8s SET k8s_node_uid = NULL WHERE node_id = $1"
    ))
    .bind(unsynced)
    .execute(pool)
    .await?;
    give_work(pool, b, 9, (ssh, SSH), (70, 9)).await?;

    let mut malformed = node_ctl_on("worker-a", "uid-a");
    malformed
        .user
        .as_mut()
        .and_then(|user| user.extra.as_mut())
        .unwrap()
        .insert(
            "authentication.kubernetes.io/node-uid".into(),
            vec!["uid-a".into(), "uid-a".into()],
        );
    // `Ok` is A's own instructions. Each token is minted once: its expiry
    // makes a second one differ.
    let other_workload = "system:serviceaccount:space:space-template-manager";
    let reviewed = [
        ("node-ctl-a", node_ctl_on("worker-a", "uid-a"), Ok(())),
        (
            "other-workload-a",
            pod_bound_service_account_status(AUDIENCE, other_workload, "worker-a", "uid-a"),
            denied(),
        ),
        ("stale-uid", node_ctl_on("worker-a", "stale-uid"), denied()),
        ("unsynced", node_ctl_on("worker-n", "uid-n"), denied()),
        (
            "no-claims",
            service_account_status(AUDIENCE, NODE_CTL),
            denied(),
        ),
        ("malformed", malformed, denied()),
        ("builder", node_ctl_on("builder-x", "uid-x"), denied()),
        ("deleted", node_ctl_on("worker-d", "uid-d"), denied()),
        ("ambiguous", node_ctl_on("worker-t", "uid-t"), denied()),
    ]
    .map(|(label, status, expected)| (projected_token(label), status, expected));
    let node_ctl_a = reviewed[0].0.clone();
    let reviews = reviewed
        .iter()
        .map(|(token, status, _)| (token.clone(), status.clone()))
        .collect();
    let mut harness = serve(service, reviews, true).await?;
    let client = &mut harness.client;

    // A has no instructions yet; B, at the peer address, already has work.
    assert_eq!(
        fetch(client, Some(&node_ctl_a)).await?,
        Ok(FetchFirewallRulesResponse {
            node_id: a.to_string(),
            assignment: None,
            pending_round: None,
        })
    );
    let a_work = give_work(pool, a, 4, (ordered, ORDERED), (7, 0)).await?;

    let unreviewed = [
        (Some(REVIEWED_STATIC_TOKEN.to_owned()), denied()),
        (
            None,
            Err((
                Code::Unauthenticated,
                "missing authorization header".to_owned(),
            )),
        ),
    ];
    for (bearer, expected) in reviewed
        .into_iter()
        .map(|(token, _, expected)| (Some(token), expected))
        .chain(unreviewed)
    {
        let expected = expected.map(|()| a_work.clone());
        assert_eq!(
            fetch(client, bearer.as_deref()).await?,
            expected,
            "{bearer:?}"
        );
    }

    // Fetching again changes nothing: the round isn't consumed and no row is
    // touched.
    let before = node_row_versions(pool, a).await?.ok_or("A has no work")?;
    assert_eq!(fetch(client, Some(&node_ctl_a)).await?, Ok(a_work));
    assert_eq!(node_row_versions(pool, a).await?, Some(before));
    // A denied fetch didn't revive the deleted registration.
    let state = pplx_space_node_registration_store::direct::admin_node::<
        serde_json::Value,
        serde_json::Value,
    >(pool, deleted)
    .await?
    .ok_or("no nodes row")?
    .state
    .ok_or("no state")?;
    assert_eq!(state, "deleted");

    // Same authorized caller; an unreadable revision is an RPC error, not no work.
    let bad = insert_revision(pool, r#"[{"id":"r","all_of":[],"extra":1}]"#).await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_node_assignments SET revision_id = $2 WHERE node_id = $1"
    ))
    .bind(a)
    .bind(bad)
    .execute(pool)
    .await?;
    assert_eq!(
        fetch(client, Some(&node_ctl_a))
            .await?
            .map_err(|(code, _)| code),
        Err(Code::Internal)
    );
    Ok(())
}

/// The node's real wakeup, as the controller queues it.
struct Wake;

impl Wakeup for Wake {
    async fn wake<C>(&mut self, tx: &mut C, node: NodeId) -> Result<u64, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        enqueue_triggers_tx(tx, [node], ReconcileReason::FirewallRulesChanged).await
    }
}

/// Lease `rollout`'s one target and issue it, returning the lease and the
/// generation issued.
async fn issue_one(
    conn: &mut sqlx::PgConnection,
    rollout: RolloutId,
) -> TestResult<(LeasedTarget, u64)> {
    let lease = std::time::Duration::from_secs(600);
    let target = lease_targets(&mut *conn, rollout, 1, lease, 1)
        .await?
        .remove(0);
    let first_check_in = std::time::Duration::from_secs(90);
    match issue_first_assignment(&mut *conn, &target, first_check_in, &mut Wake).await? {
        Issuance::Issued(stamp) => Ok((target, stamp.assignment_generation)),
        other => panic!("{target:?} wasn't issued: {other:?}"),
    }
}

/// The stack end to end: the round the opener committed comes back to its
/// worker's canonical ID as it was asked, generation and original issue time
/// included, after a later rollout moved the assignment on. Catches a Fetch
/// that takes the round's generation from the assignment or maps either part
/// from the wrong field.
#[tokio::test(flavor = "current_thread")]
async fn fetch_returns_the_round_its_writer_opened() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let mut service = fixture.service;
    let pool = fixture.db.pool.clone();
    let pool = &pool;
    let a = register(pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    upsert_snapshot(pool, a, SnapshotSeed::default()).await?;
    service.firewall_enrollment = Enrollment::EveryWorker;
    let mut conn = pool.acquire().await?;

    let first = rollout(pool, "rolling").await?;
    save_targets(pool, first, &[a]).await?;
    let (target, asked) = issue_one(&mut conn, first).await?;
    let Opening::Opened(question) = open_round(&mut conn, &target, 1, &mut Wake).await? else {
        panic!("no round was opened");
    };
    assert_eq!(question.assignment_generation, asked);
    let release = Requeue::Release { error: None };
    assert!(requeue(&mut *conn, &target, &release).await?);
    set_phase(pool, first, "completed").await?;
    let next = rollout(pool, "rolling").await?;
    save_targets(pool, next, &[a]).await?;
    let (_, current) = issue_one(&mut conn, next).await?;
    assert_ne!(current, asked);
    let revision = read_rollout(pool, next)
        .await?
        .ok_or("no such rollout")?
        .to_revision_id;

    let token = projected_token("node-ctl-a");
    let reviews = vec![(token.clone(), node_ctl_on("worker-a", "uid-a"))];
    let mut harness = serve(service, reviews, true).await?;
    assert_eq!(
        fetch(&mut harness.client, Some(&token)).await?,
        Ok(FetchFirewallRulesResponse {
            node_id: a.to_string(),
            assignment: Some(FirewallRulesAssignment {
                generation: current,
                revision_id: revision.to_string(),
                revision: r#"{"schema_version":1,"rules":[]}"#.to_owned(),
            }),
            pending_round: Some(FirewallRulesPendingRound {
                round: question.round,
                issued_at: Some(std::time::SystemTime::from(question.issued_at).into()),
                assignment_generation: Some(asked),
            }),
        })
    );
    Ok(())
}

/// Catches a Fetch that doesn't save a worker with no assignment on the
/// adopted default, or answers from the read that found none.
#[tokio::test(flavor = "current_thread")]
async fn a_first_fetch_saves_the_default_and_returns_it() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let mut service = fixture.service;
    let pool = fixture.db.pool.clone();
    let pool = &pool;
    let a = register(pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    service.firewall_enrollment = Enrollment::EveryWorker;
    let default = insert_revision(pool, SSH).await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_control SET enrollment_default_revision_id = $1"
    ))
    .bind(default)
    .execute(pool)
    .await?;
    let token = projected_token("node-ctl-a");
    let reviews = vec![(token.clone(), node_ctl_on("worker-a", "uid-a"))];
    let mut harness = serve(service, reviews, true).await?;
    assert_eq!(
        fetch(&mut harness.client, Some(&token)).await?,
        Ok(FetchFirewallRulesResponse {
            node_id: a.to_string(),
            assignment: Some(FirewallRulesAssignment {
                generation: 1,
                revision_id: default.to_string(),
                revision: format!(r#"{{"schema_version":1,"rules":{SSH}}}"#),
            }),
            pending_round: None,
        })
    );
    Ok(())
}

/// Catches a Fetch that leaves a worker on a default replaced while its
/// registration was deleted, which completion doesn't move, or answers from
/// the read that found it stale: re-registered under the same node ID, it's
/// moved to the adopted default one generation up.
#[tokio::test(flavor = "current_thread")]
async fn a_returning_worker_fetches_the_default_adopted_while_it_was_gone() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let mut service = fixture.service;
    let pool = fixture.db.pool.clone();
    let pool = &pool;
    let a = register(pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    service.firewall_enrollment = Enrollment::EveryWorker;
    let adopt = async |revision: Uuid| -> TestResult {
        sqlx::query(sql!(
            "UPDATE firewall_rules_control SET enrollment_default_revision_id = $1"
        ))
        .bind(revision)
        .execute(pool)
        .await?;
        Ok(())
    };
    let assigned = |generation, revision: Uuid, rules: &str| {
        Ok(FetchFirewallRulesResponse {
            node_id: a.to_string(),
            assignment: Some(FirewallRulesAssignment {
                generation,
                revision_id: revision.to_string(),
                revision: format!(r#"{{"schema_version":1,"rules":{rules}}}"#),
            }),
            pending_round: None,
        })
    };
    let previous = insert_revision(pool, "[]").await?;
    adopt(previous).await?;
    let token = projected_token("node-ctl-a");
    let reviews = vec![(token.clone(), node_ctl_on("worker-a", "uid-a"))];
    let mut harness = serve(service, reviews, true).await?;
    assert_eq!(
        fetch(&mut harness.client, Some(&token)).await?,
        assigned(1, previous, "[]")
    );

    // Gone while the next default is adopted, as a completion that moves
    // only live workers leaves it.
    sqlx::query(sql!("DELETE FROM nodes WHERE id = $1"))
        .bind(a)
        .execute(pool)
        .await?;
    assert_eq!(fetch(&mut harness.client, Some(&token)).await?, denied());
    let adopted = insert_revision(pool, SSH).await?;
    adopt(adopted).await?;

    register_as(
        pool,
        a,
        "worker",
        "ready",
        "192.0.2.10",
        "worker-a",
        "uid-a",
    )
    .await?;
    assert_eq!(
        fetch(&mut harness.client, Some(&token)).await?,
        assigned(2, adopted, SSH)
    );
    Ok(())
}

/// With the switch unset, an otherwise valid caller holding the authority is
/// refused as before the switch existed; with it on, so is one without the
/// authority, since enrollment alone must not open Fetch.
#[tokio::test(flavor = "current_thread")]
async fn fetch_is_closed_without_enrollment_or_the_authority() -> TestResult {
    let Some((fixture, service)) = from_env(None).await? else {
        return Ok(());
    };
    let pool = fixture.db.pool.clone();
    let a = register(&pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    let token = projected_token("node-ctl-a");
    let reviews = vec![(token.clone(), node_ctl_on("worker-a", "uid-a"))];
    let mut enrolled = service.clone();
    enrolled.firewall_enrollment = Enrollment::EveryWorker;
    let mut ungranted = serve(enrolled, reviews.clone(), false).await?;
    assert_eq!(fetch(&mut ungranted.client, Some(&token)).await?, denied());
    let mut harness = serve(service, reviews, true).await?;
    assert_eq!(
        fetch(&mut harness.client, Some(&token)).await?,
        Err((
            Code::FailedPrecondition,
            format!(
                "firewall rules aren't enabled for node {a}: no enrollment predicate is approved"
            ),
        ))
    );
    Ok(())
}

/// In a child process with the enrollment switch set to `switch`, a fixture
/// and a service that read their settings at startup; `None` in the parent.
async fn from_env(switch: Option<&str>) -> TestResult<Option<(ClusterFixture, ClusterApiService)>> {
    if !pplx_space_test_env::enter_test_process(&[(
        Enrollment::ENV,
        switch.map(std::ffi::OsStr::new),
    )]) {
        return Ok(None);
    }
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(None);
    };
    let service = ClusterApiService::from_env_with_security_state(
        Db::from(fixture.db.pool.clone()),
        Some(test_route_ed25519_authority()),
        std::sync::Arc::new(test_ecw_credential_keyring()),
    )
    .await?;
    Ok(Some((fixture, service)))
}

/// A Fetch overlapping a commit that moves the worker to the next assignment
/// and a round bound to its generation returns exactly the old pair: its
/// first read fixes the snapshot before the commit. The writer locks the
/// observations, the assignments, then the registrations, so each read in
/// turn waits for the commit. Reading either part, or the binding the last
/// commit deletes, in a later snapshot returns something else.
#[tokio::test(flavor = "current_thread")]
async fn fetch_returns_assignment_and_round_from_one_snapshot() -> TestResult {
    let Some(fixture) = cluster_fixture_with_max_connections(4).await? else {
        return Ok(());
    };
    let mut service = fixture.service;
    let pool = fixture.db.pool.clone();
    let pool = &pool;
    let a = register(pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    service.firewall_enrollment = Enrollment::EveryWorker;
    let revisions = [
        (insert_revision(pool, ORDERED).await?, ORDERED),
        (insert_revision(pool, SSH).await?, SSH),
    ];
    let mut old = give_work(pool, a, 1, revisions[0], (7, 1)).await?;
    let token = projected_token("node-ctl-a");
    let reviews = vec![(token.clone(), node_ctl_on("worker-a", "uid-a"))];
    let mut harness = serve(service, reviews, true).await?;

    for (step, revision) in [revisions[1], revisions[0], revisions[1]]
        .iter()
        .enumerate()
    {
        let delete = step == 2;
        let generation = u64::try_from(step)? + 2;
        let round = 8 + u64::try_from(step)?;
        let issued_at = time::OffsetDateTime::from_unix_timestamp_nanos(
            1_800_000_000_000_000_000 + i128::from(round) * 1_000_456_000,
        )?;
        let new = response(a, generation, *revision, (round, generation), issued_at);

        let mut writer = pool.begin().await?;
        sqlx::query(match step {
            0 => sql!("LOCK TABLE firewall_rules_node_observations IN ACCESS EXCLUSIVE MODE"),
            1 => sql!("LOCK TABLE firewall_rules_node_assignments IN ACCESS EXCLUSIVE MODE"),
            _ => sql!("LOCK TABLE nodes IN ACCESS EXCLUSIVE MODE"),
        })
        .execute(&mut *writer)
        .await?;
        let (mut client, bearer) = (harness.client.clone(), token.clone());
        let overlapping =
            tokio::spawn(async move { fetch(&mut client, Some(&bearer)).await.unwrap() });
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while sqlx::query_scalar::<_, i64>(sql!(
            "SELECT count(*) FROM pg_stat_activity
             WHERE datname = current_database() AND wait_event_type = 'Lock'"
        ))
        .fetch_one(pool)
        .await?
            == 0
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "Fetch never blocked"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        sqlx::query(sql!(
            "UPDATE firewall_rules_node_assignments
             SET revision_id = $2, assignment_generation = $3
             WHERE node_id = $1"
        ))
        .bind(a)
        .bind(revision.0)
        .bind(i64::try_from(generation)?)
        .execute(&mut *writer)
        .await?;
        sqlx::query(sql!(
            "UPDATE firewall_rules_node_observations
             SET pending_round = $2, pending_round_issued_at = $3,
                 pending_assignment_generation = $4
             WHERE node_id = $1"
        ))
        .bind(a)
        .bind(i64::try_from(round)?)
        .bind(issued_at)
        .bind(i64::try_from(generation)?)
        .execute(&mut *writer)
        .await?;
        if delete {
            pplx_space_node_registration_store::register_k8s_node(
                &mut *writer,
                pplx_space_node_registration_store::K8sNodeRegistration {
                    node_id: a,
                    name: "worker-a",
                    uid: "uid-a",
                    role: pplx_space_node_model::NodeRole::Worker,
                    address: None,
                    state: "deleted",
                    manage_state: true,
                    instance_id: None,
                },
                |_| {},
            )
            .await?
            .then_some(())
            .ok_or("the registration wasn't deleted")?;
        }
        writer.commit().await?;

        assert_eq!(overlapping.await?, Ok(old.clone()), "step {step}");
        let after = if delete { denied() } else { Ok(new.clone()) };
        assert_eq!(fetch(&mut harness.client, Some(&token)).await?, after);
        old = new;
    }
    Ok(())
}
