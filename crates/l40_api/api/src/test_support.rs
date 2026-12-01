use pplx_space_bearer_token::{
    SPACE_INTERNAL_CONTROL_TOKEN_ENV, SPACE_INTERNAL_TOKEN_ENV,
    SPACE_NODE_API_INTERNAL_TOKEN_PATH_ENV, SPACE_NODE_API_TOKEN_PATH_ENV,
};
use sqlx::PgPool;

use crate::cluster_admission::ClusterSandboxAdmissionConfig;
use crate::controllers::substrate::{Substrate, direct::DirectSubstrate};

#[cfg(feature = "kubernetes")]
pub(crate) mod kubernetes;

const SIM_WORKER_TOKEN: &str = "sim-worker-test-token";
const SIM_WORKER_CONTROL_TOKEN: &str = "sim-worker-test-control-token";

/// Make `environment` the cluster default through the policy store, which
/// records it as `allowed`, as an operator's `PUT .../default` does.
#[cfg(feature = "kubernetes")]
pub(crate) async fn set_default_environment(
    pool: &PgPool,
    environment: &str,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_runtime_environment_policy_store::{
        PolicyChange, PolicyChangeReason, set_default,
    };
    let change = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("test")?,
    };
    let mut tx = pool.begin().await?;
    set_default(&mut *tx, environment.parse()?, &change).await?;
    tx.commit().await?;
    Ok(())
}

/// Enter before awaiting fixtures: authenticated clients need process credentials.
pub(crate) fn enter_sim_worker_process() -> bool {
    enter_sim_worker_process_with_token_paths(None, None, &[])
}

/// [`enter_sim_worker_process`], with `extra` set in the child as well.
#[cfg(feature = "kubernetes")]
pub(crate) fn enter_sim_worker_process_with(extra: &[(&str, Option<&std::ffi::OsStr>)]) -> bool {
    enter_sim_worker_process_with_token_paths(None, None, extra)
}

/// [`enter_sim_worker_process`], but the node-api token paths name files this
/// test owns instead of being unset. Unset, the token reader falls back to the
/// host's fixed `/var/run/space-auth/*.token` paths and reads them when they
/// exist; these files carry the same tokens the fallback variables do.
///
/// The parent creates the files and keeps them until its child exits; the
/// child's own copy of the directory is unused.
pub(crate) fn enter_sim_worker_process_with_owned_token_files() -> bool {
    enter_sim_worker_process_with_owned_token_files_and(&[])
}

pub(crate) fn enter_sim_worker_process_with_owned_token_files_and(
    extra: &[(&str, Option<&std::ffi::OsStr>)],
) -> bool {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let node_api = tokens.path().join("node-api.token");
    let node_api_internal = tokens.path().join("node-api-internal.token");
    std::fs::write(&node_api, SIM_WORKER_TOKEN).expect("write node-api token");
    std::fs::write(&node_api_internal, SIM_WORKER_CONTROL_TOKEN)
        .expect("write node-api internal token");
    enter_sim_worker_process_with_token_paths(
        Some(node_api.as_os_str()),
        Some(node_api_internal.as_os_str()),
        extra,
    )
}

fn enter_sim_worker_process_with_token_paths(
    node_api: Option<&std::ffi::OsStr>,
    node_api_internal: Option<&std::ffi::OsStr>,
    extra: &[(&str, Option<&std::ffi::OsStr>)],
) -> bool {
    let mut vars = vec![
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            SPACE_INTERNAL_TOKEN_ENV,
            Some(std::ffi::OsStr::new(SIM_WORKER_TOKEN)),
        ),
        (
            SPACE_INTERNAL_CONTROL_TOKEN_ENV,
            Some(std::ffi::OsStr::new(SIM_WORKER_CONTROL_TOKEN)),
        ),
        (SPACE_NODE_API_TOKEN_PATH_ENV, node_api),
        (SPACE_NODE_API_INTERNAL_TOKEN_PATH_ENV, node_api_internal),
    ];
    vars.extend_from_slice(extra);
    pplx_space_test_env::enter_test_process(&vars)
}

/// A Direct substrate over the test database; it needs no apiserver.
pub(crate) fn direct_substrate(pool: &PgPool) -> Substrate {
    Substrate::from_direct(DirectSubstrate::new(pool.clone()))
}

/// An enabled cluster-admission config with no Redis URL, so the admission
/// it configures has no token bucket.
pub(crate) fn enabled_config() -> ClusterSandboxAdmissionConfig {
    ClusterSandboxAdmissionConfig {
        enabled: true,
        refill_rps: 6.0,
        burst: 60.0,
        redis_url: None,
        slot_check_enabled: false,
        max_unscheduled_pods: None,
        unscheduled_pod_max_stale: ClusterSandboxAdmissionConfig::default()
            .unscheduled_pod_max_stale,
    }
}

/// Create organization `id`, with no parent, theme or logo.
pub(crate) async fn create_organization(
    pool: &PgPool,
    id: pplx_space_accounts::OrgId,
    name: &str,
    slug: &str,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    pplx_space_accounts_store::organizations::create_organization(
        pool,
        pplx_space_accounts_store::NewOrganization {
            id,
            name: name.to_owned(),
            slug: slug.to_owned(),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(())
}

/// Create user `id`, a `member` of `org_id`.
pub(crate) async fn create_member(
    pool: &PgPool,
    id: pplx_space_accounts::UserId,
    org_id: pplx_space_accounts::OrgId,
    email: &str,
    password_hash: &str,
    display_name: &str,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    pplx_space_accounts_store::users::create_user(
        pool,
        pplx_space_accounts_store::NewUser {
            id,
            email: email.to_owned(),
            password_hash: password_hash.to_owned(),
            display_name: display_name.to_owned(),
            org_id,
            role: pplx_space_accounts_store::UserRole::Member,
        },
    )
    .await?;
    Ok(())
}

/// Insert `snapshot` and its storage location in one transaction, and return
/// the location's id.
pub(crate) async fn insert_snapshot(
    pool: &PgPool,
    snapshot: &pplx_space_snapshot_store::NewSnapshot,
) -> pplx_space_db_test_fixtures::TestDbResult<uuid::Uuid> {
    let mut tx = pool.begin().await?;
    let (record, outcome) = pplx_space_snapshot_store::insert(&mut *tx, snapshot).await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the snapshot was already registered".into());
    }
    tx.commit().await?;
    Ok(record
        .storage_location()
        .ok_or("the snapshot has no storage location")?
        .id())
}

/// Register a Firecracker release of `template` at `hash`, with no execution
/// metadata, owned as the template is, and return its id.
pub(crate) async fn insert_release(
    pool: &PgPool,
    template: &str,
    hash: &str,
) -> pplx_space_db_test_fixtures::TestDbResult<uuid::Uuid> {
    let mut tx = pool.begin().await?;
    let release = pplx_space_template_release_store::registration::insert_release(
        &mut *tx, template, "fc", hash, None, None,
    )
    .await?
    .ok_or_else(|| format!("{template} has no template row or already has {hash}"))?;
    tx.commit().await?;
    Ok(release.id)
}

/// Create `tag` of `template`, pointing at `release_id`.
pub(crate) async fn insert_tag(
    pool: &PgPool,
    template: &str,
    release_id: uuid::Uuid,
    tag: &str,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    let tag = pplx_space_template_model::TemplateTag::parse(tag)?;
    if !pplx_space_template_store::release_tags::insert_if_absent(pool, release_id, template, &tag)
        .await?
    {
        return Err(format!("{template} already has tag {tag}").into());
    }
    Ok(())
}

/// Lock `public_operations` in `lock`, a connection inside a transaction, and
/// start `request`, returning once the request's first read of that table
/// waits on the lock. Its earlier reads have run; it finishes after `lock`'s
/// transaction ends, so what that transaction commits is what it reads next.
pub(crate) async fn start_a_request_blocked_on_operations<T: Send + 'static>(
    pool: &PgPool,
    lock: &mut sqlx::PgConnection,
    request: impl std::future::Future<Output = T> + Send + 'static,
) -> pplx_space_db_test_fixtures::TestDbResult<tokio::task::JoinHandle<T>> {
    use pplx_space_sql_locator::sql;

    sqlx::query(sql!(
        "LOCK TABLE public_operations IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *lock)
    .await?;
    let request = tokio::spawn(request);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND wait_event_type = 'Lock'
                    AND wait_event = 'relation'
             )"
        ))
        .fetch_one(pool)
        .await?;
        if waiting {
            return Ok(request);
        }
        if request.is_finished() || std::time::Instant::now() >= deadline {
            return Err("the request never read public_operations".into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Wait until some backend is blocked on a lock `holder` holds: proof that
/// the request under test queued behind it. `holder` is usually inside a
/// transaction, where `pg_stat_activity` keeps the snapshot of its first
/// read, so each poll clears it to see backends that connected since.
pub(crate) async fn wait_until_blocked_by(
    holder: &mut sqlx::PgConnection,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_sql_locator::sql;

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        sqlx::query(sql!("SELECT pg_stat_clear_snapshot()"))
            .execute(&mut *holder)
            .await?;
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
             )"
        ))
        .fetch_one(&mut *holder)
        .await?;
        if blocked {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err("nothing waited for the holder's lock".into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Insert `sandbox_id`'s row for `create`, a native create of it, and mark
/// `create` `succeeded`, as an execution that builds the sandbox does.
pub(crate) async fn record_the_row_and_succeed(
    connection: &mut sqlx::PgConnection,
    create: pplx_space_public_api::OperationId,
    sandbox_id: pplx_space_public_api::PublicSandboxId,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_sql_locator::sql;

    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_override_json,
             network_policy_generation)
         SELECT $2, actor_user_id, org_id, 'started', $3, 1
         FROM public_operations WHERE operation_id = $1"
    ))
    .bind(create.as_uuid())
    .bind(sandbox_id.as_uuid())
    .bind(sqlx::types::Json(
        pplx_space_net_common::NetworkPolicyV1::default(),
    ))
    .execute(&mut *connection)
    .await?;
    sqlx::query(sql!(
        "UPDATE public_operations
         SET state = 'succeeded', claim_token = '', completed_at = NOW(), updated_at = NOW()
         WHERE operation_id = $1"
    ))
    .bind(create.as_uuid())
    .execute(&mut *connection)
    .await?;
    Ok(())
}

/// Run `request` until its first read of `public_operations` waits, then
/// insert `sandbox_id`'s row and mark `create` `succeeded` in one
/// transaction, standing for an execution whose row commit and completion
/// both land while the request waits. Returns what `request` returned; its
/// earlier reads of the sandbox row missed it, and its read of `create` sees
/// it finished.
pub(crate) async fn finish_create_while_a_request_reads_operations<T: Send + 'static>(
    pool: &PgPool,
    create: pplx_space_public_api::OperationId,
    sandbox_id: pplx_space_public_api::PublicSandboxId,
    request: impl std::future::Future<Output = T> + Send + 'static,
) -> pplx_space_db_test_fixtures::TestDbResult<T> {
    use sqlx::{Connection, PgConnection};

    // Outside the pool, which the request and the wait draw on.
    let mut connection = PgConnection::connect_with(&pool.connect_options()).await?;
    let mut lock = connection.begin().await?;
    let request = start_a_request_blocked_on_operations(pool, &mut lock, request).await?;
    record_the_row_and_succeed(&mut lock, create, sandbox_id).await?;
    lock.commit().await?;
    connection.close().await?;
    Ok(request.await?)
}
