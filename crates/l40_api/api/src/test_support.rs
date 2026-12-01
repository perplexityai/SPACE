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

/// The Kubernetes Node UID [`register_k8s_builder`] registers `node_id` under.
pub(crate) fn k8s_builder_uid(node_id: pplx_space_accounts::NodeId) -> String {
    format!("{node_id}-uid")
}

/// Register `node_id` as a ready Kubernetes builder at `address`, as the
/// node sync does: Node `builder-{node_id}`, UID [`k8s_builder_uid`].
pub(crate) async fn register_k8s_builder(
    pool: &PgPool,
    node_id: pplx_space_accounts::NodeId,
    address: &str,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    let mut tx = pool.begin().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: &format!("builder-{node_id}"),
            uid: &k8s_builder_uid(node_id),
            role: pplx_space_node_model::NodeRole::Builder,
            address: Some(address),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Create a `native` API key `name` of `org_id` with no creator, as a key
/// reads once the user who created it is deleted (`api_keys.created_by` is
/// `ON DELETE SET NULL`).
pub(crate) async fn create_creatorless_api_key(
    pool: &PgPool,
    org_id: pplx_space_accounts::OrgId,
    name: &str,
    key_hash: &str,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    let creator = pplx_space_accounts::UserId::from_uuid(uuid::Uuid::now_v7());
    create_member(
        pool,
        creator,
        org_id,
        &format!("{creator}@example.test"),
        "hash",
        "Key Creator",
    )
    .await?;
    pplx_space_accounts_store::api_keys::create_api_key(
        pool,
        pplx_space_accounts_store::api_keys::CreateApiKey {
            id: pplx_space_accounts::ApiKeyId::new(),
            org_id,
            name,
            key_hash,
            created_by: creator,
            allowed_surfaces: &[pplx_space_accounts_store::ApiSurface::Native],
        },
    )
    .await?;
    if !pplx_space_accounts_store::users::delete_user(pool, creator).await? {
        return Err("the key's creator was not deleted".into());
    }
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
pub(crate) async fn start_a_request_blocked_on_operations<C, T: Send + 'static>(
    pool: &PgPool,
    lock: &mut C,
    request: impl std::future::Future<Output = T> + Send + 'static,
) -> pplx_space_db_test_fixtures::TestDbResult<tokio::task::JoinHandle<T>>
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    use pplx_space_postgres_pool::Executor as _;
    use pplx_space_sql_locator::sql;

    sqlx::query(sql!(
        "LOCK TABLE public_operations IN ACCESS EXCLUSIVE MODE"
    ))
    .execute((&mut *lock).into_sqlx())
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
pub(crate) async fn wait_until_blocked_by<C>(
    holder: &mut C,
) -> pplx_space_db_test_fixtures::TestDbResult<()>
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    use pplx_space_postgres_pool::Executor as _;
    use pplx_space_sql_locator::sql;

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        sqlx::query(sql!("SELECT pg_stat_clear_snapshot()"))
            .execute((&mut *holder).into_sqlx())
            .await?;
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
             )"
        ))
        .fetch_one((&mut *holder).into_sqlx())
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
/// `create` `succeeded`, as an execution that builds the sandbox does: it
/// claims `create` (taking it over if another claim holds it), inserts the
/// row `started` for the create's actor and org, and completes the claim.
pub(crate) async fn record_the_row_and_succeed(
    connection: &mut sqlx::PgConnection,
    create: pplx_space_public_api::OperationId,
    sandbox_id: pplx_space_public_api::PublicSandboxId,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_public_operation_store::operations;

    let claim_token = format!("test-execution-{}", uuid::Uuid::now_v7());
    let claimed = operations::claim_created(&mut *connection, create, &claim_token).await?;
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    seed_sandbox_in(
        connection,
        SandboxSeed {
            network_policy_override: Some(&network_policy),
            placement: SeedPlacement::OnNode(Some(pplx_space_accounts::NodeId::new())),
            ..SandboxSeed::new(
                sandbox_id.into(),
                claimed.actor_user_id.ok_or("the create has an actor")?,
                claimed.org_id,
                pplx_space_sandbox_model::SandboxLifecycle::Started,
            )
        },
    )
    .await?;
    if !operations::complete_claimed(
        &mut *connection,
        create,
        &claim_token,
        "sandbox created",
        serde_json::to_value(pplx_space_public_api::PublicOperationResult::Sandbox(
            pplx_space_public_api::PublicSandboxOperationResult {
                sandbox_id,
                state: crate::public_sandbox_projection::public_lifecycle_state(
                    pplx_space_sandbox_model::SandboxLifecycle::Started,
                ),
                action: None,
                controller_response: None,
            },
        ))?,
    )
    .await?
    {
        return Err("the create's claim was lost".into());
    }
    Ok(())
}

/// How [`claim_and_finish`] ends an operation.
pub(crate) enum Finish<'a> {
    /// `succeeded`, with this result.
    Succeeded(serde_json::Value),
    /// `failed`, with this terminal error.
    Failed(pplx_space_public_operation_store::operations::TerminalError<'a>),
}

/// Claim `operation_id`, a queued operation, as an execution does, and finish
/// it as `finish` says, failing when the claim was lost.
pub(crate) async fn claim_and_finish(
    pool: &PgPool,
    operation_id: pplx_space_public_api::OperationId,
    finish: Finish<'_>,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_public_operation_store::operations;

    let claim_token = format!("test-execution-{operation_id}");
    operations::claim_created(&mut *pool.acquire().await?, operation_id, &claim_token).await?;
    let finished = match finish {
        Finish::Succeeded(result) => {
            operations::complete_claimed(
                pool,
                operation_id,
                &claim_token,
                "operation completed",
                result,
            )
            .await?
        }
        Finish::Failed(terminal) => {
            operations::fail_claimed(pool, operation_id, &claim_token, terminal).await?
        }
    };
    if !finished {
        return Err(format!("operation {operation_id} lost its claim").into());
    }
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
    let request = start_a_request_blocked_on_operations(pool, &mut *lock, request).await?;
    record_the_row_and_succeed(&mut lock, create, sandbox_id).await?;
    lock.commit().await?;
    connection.close().await?;
    Ok(request.await?)
}

/// Where a create left a seeded sandbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SeedPlacement {
    Unplaced,
    /// `on_node`, with the node when the substrate reports one; a Kubernetes
    /// create may report none.
    OnNode(Option<pplx_space_accounts::NodeId>),
}

impl SeedPlacement {
    fn as_str(self) -> &'static str {
        match self {
            Self::Unplaced => "unplaced",
            Self::OnNode(_) => "on_node",
        }
    }

    fn active_node_id(self) -> Option<pplx_space_accounts::NodeId> {
        match self {
            Self::Unplaced => None,
            Self::OnNode(node_id) => node_id,
        }
    }
}

/// A sandbox row for [`seed_sandbox`] to create.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SandboxSeed<'a> {
    pub(crate) id: pplx_space_sandbox_model::SandboxId,
    pub(crate) user_id: pplx_space_accounts::UserId,
    pub(crate) org_id: pplx_space_accounts::OrgId,
    pub(crate) managed_by: pplx_space_node_model::SubstrateKind,
    pub(crate) template: &'a str,
    pub(crate) content_hash: &'a str,
    pub(crate) network_policy_override: Option<&'a serde_json::Value>,
    pub(crate) lifecycle: pplx_space_sandbox_store::StoredSandboxLifecycle,
    pub(crate) placement: SeedPlacement,
}

impl SandboxSeed<'static> {
    /// A Direct sandbox of template `seed`, left `lifecycle` and unplaced.
    pub(crate) fn new(
        id: pplx_space_sandbox_model::SandboxId,
        user_id: pplx_space_accounts::UserId,
        org_id: pplx_space_accounts::OrgId,
        lifecycle: pplx_space_sandbox_model::SandboxLifecycle,
    ) -> Self {
        Self {
            id,
            user_id,
            org_id,
            managed_by: pplx_space_node_model::SubstrateKind::Space,
            template: "seed",
            content_hash: "sha256:seed",
            network_policy_override: None,
            lifecycle: pplx_space_sandbox_store::StoredSandboxLifecycle::Live(lifecycle),
            placement: SeedPlacement::Unplaced,
        }
    }
}

/// [`seed_sandbox_in`], in a transaction of its own.
pub(crate) async fn seed_sandbox(
    pool: &PgPool,
    seed: SandboxSeed<'_>,
) -> pplx_space_db_test_fixtures::TestDbResult<()> {
    let mut tx = pool.begin().await?;
    seed_sandbox_in(&mut *tx, seed).await?;
    tx.commit().await?;
    Ok(())
}

/// Create `seed`'s row on `connection`, inside its open transaction, through
/// the writers that leave a sandbox in its lifecycle. A create inserts it
/// `creating` and unplaced (`restoring` when it restores a snapshot). A
/// `creating` row on a node has the node the create landed on recorded as its
/// active node only (`record_created_placement`, leaving the placement unplaced
/// and no target node); a `restoring` row on a node has a Kubernetes pod's node
/// recorded as its active and target node, `on_node`. Otherwise the create
/// finishes it at its placement, `started`, or `failed` when the substrate
/// reported a failure. From `started`, a stop or pause stamps its action's
/// lifecycle, a suspend stamps `suspended` as a Direct suspend does (on a
/// Kubernetes row the stamp stands in for that suspend's finalize, since a
/// Kubernetes suspend writes no stamp), a Kubernetes suspend in flight claims
/// the running execution (`suspending`), a delete marks it `deleting`, a node's
/// quarantine hold marks a row on that node `quarantined`, the Kubernetes
/// orphan reconciler quarantines an unplaced row whose running execution's pod
/// is gone (leaving it with no active or target node), a node's activation
/// rollback returns it to `created`, and a node census that omits a Direct row
/// tombstones it `deleted`. The rollback and the census start from a node and
/// leave the row unplaced. A row the create finishes on a node has no
/// `target_node_id`, and a `created` row keeps the node it rolled back from as
/// its `target_node_id`.
pub(crate) async fn seed_sandbox_in<C>(
    connection: &mut C,
    seed: SandboxSeed<'_>,
) -> pplx_space_db_test_fixtures::TestDbResult<()>
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    use pplx_space_sandbox_model::SandboxLifecycle as L;
    use pplx_space_sandbox_store::{StoredSandboxLifecycle as Stored, action_stamp, create};

    let restores = seed.lifecycle == Stored::Live(L::Restoring);
    let no_env = std::collections::BTreeMap::new();
    let no_metadata = pplx_space_sandbox_store::SandboxMetadata::new();
    let auto_lifecycle = pplx_space_auto_lifecycle::AutoLifecyclePolicy::default();
    create::insert_unplaced(
        &mut *connection,
        &pplx_space_sandbox_store::SandboxCreate {
            id: seed.id,
            name: None,
            user_id: seed.user_id,
            org_id: seed.org_id,
            managed_by: seed.managed_by.as_str(),
            template: seed.template,
            content_hash: seed.content_hash,
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &no_env,
            metadata: &no_metadata,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override_json: seed.network_policy_override,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        restores.then(uuid::Uuid::now_v7),
        60,
    )
    .await?;
    if restores || seed.lifecycle == Stored::Live(L::Creating) {
        if seed.placement == SeedPlacement::OnNode(None) {
            return Err("a creating or restoring row on a node names its node".into());
        }
        if let Some(node_id) = seed.placement.active_node_id() {
            if restores {
                pplx_space_sandbox_store::wake::record_pod_node_placement(
                    &mut *connection,
                    seed.id,
                    node_id,
                )
                .await?;
            } else {
                pplx_space_sandbox_store::create::record_created_placement(
                    &mut *connection,
                    seed.id,
                    node_id,
                )
                .await?;
            }
        }
        return check_seeded(connection, seed).await;
    }
    // `created` and `deleted` end unplaced, from a node.
    let placement = match seed.lifecycle {
        Stored::Live(L::Created) | Stored::Deleted => {
            if seed.placement != SeedPlacement::Unplaced {
                return Err(format!("a {} sandbox is unplaced", seed.lifecycle).into());
            }
            SeedPlacement::OnNode(Some(pplx_space_accounts::NodeId::new()))
        }
        _ => seed.placement,
    };
    let finished = if seed.lifecycle == Stored::Live(L::Failed) {
        L::Failed
    } else {
        L::Started
    };
    if !create::finalize_created(
        &mut *connection,
        seed.id,
        finished.as_str(),
        placement.as_str(),
        placement.active_node_id(),
        true,
        None,
    )
    .await?
    {
        return Err(format!("sandbox {}: the create did not finish", seed.id).into());
    }
    let stamp = match seed.lifecycle {
        Stored::Live(L::Stopped) => Some(action_stamp::ActionStamp::Stop),
        Stored::Live(L::Paused) => Some(action_stamp::ActionStamp::Pause),
        Stored::Live(L::Suspended) => Some(action_stamp::ActionStamp::Suspend),
        _ => None,
    };
    if let Some(stamp) = stamp {
        if !action_stamp::stamp_action_lifecycle(&mut *connection, seed.id, stamp).await? {
            return Err(format!("sandbox {}: the {stamp:?} stamp was refused", seed.id).into());
        }
        return Ok(());
    }
    let node = || {
        placement
            .active_node_id()
            .ok_or_else(|| format!("a {} sandbox is reported by its node", seed.lifecycle))
    };
    match seed.lifecycle {
        Stored::Live(L::Started | L::Failed) => return Ok(()),
        Stored::Live(L::Suspending) => {
            if seed.managed_by != pplx_space_node_model::SubstrateKind::Kubernetes {
                return Err("only a Kubernetes suspend claims an execution".into());
            }
            claim_suspend_of_running_execution(connection, seed.id).await?;
        }
        Stored::Live(L::Deleting) => {
            pplx_space_sandbox_store::delete::mark_deleting(&mut *connection, seed.id).await?;
        }
        Stored::Live(L::Quarantined) if placement == SeedPlacement::Unplaced => {
            if seed.managed_by != pplx_space_node_model::SubstrateKind::Kubernetes {
                return Err(
                    "only the Kubernetes orphan reconciler quarantines an unplaced row".into(),
                );
            }
            quarantine_orphaned_running_execution(connection, seed.id).await?;
        }
        Stored::Live(L::Quarantined) => {
            let claimed = serde_json::json!([{
                "sandbox_id": seed.id,
                "from_lifecycle": L::Started.as_str(),
            }]);
            pplx_space_sandbox_store::ingest::mark_published_quarantined(
                &mut *connection,
                node()?,
                claimed,
            )
            .await?;
        }
        Stored::Live(L::Created) => {
            pplx_space_sandbox_store::quarantine::converge_activation_rollback(
                &mut *connection,
                node()?,
                seed.id,
                pplx_space_sandbox_model::SandboxTransitionTargetState::Created,
                false,
            )
            .await?;
        }
        Stored::Deleted => {
            pplx_space_sandbox_store::ingest::prune_census_absent_sandboxes(
                &mut *connection,
                node()?,
                &[seed.id],
                "network_policy",
            )
            .await?;
        }
        Stored::Live(other) => {
            return Err(format!("no seed writer leaves a sandbox {other}").into());
        }
    }
    check_seeded(connection, seed).await
}

/// Record a running execution of `sandbox_id`, generation 1, and claim its
/// suspend from `started`, as a Kubernetes suspend does.
async fn claim_suspend_of_running_execution<C>(
    connection: &mut C,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
) -> pplx_space_db_test_fixtures::TestDbResult<()>
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    let (_, pod_uid) = record_running_execution(connection, sandbox_id).await?;
    if !pplx_space_sandbox_store::suspend::claim(
        &mut *connection,
        sandbox_id,
        pplx_space_sandbox_model::ExecutionGeneration::new(1)?,
        &pod_uid,
        pplx_space_sandbox_model::SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the suspend was not claimed".into());
    }
    Ok(())
}

/// Record a running execution of `sandbox_id`, generation 1, with its pod's
/// UID and IP, and return the pod's name and UID.
async fn record_running_execution<C>(
    connection: &mut C,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
) -> pplx_space_db_test_fixtures::TestDbResult<(String, pplx_space_k8s_ids::PodUid)>
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    use pplx_space_sandbox_store::k8s_executions::{claim, materialize};

    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let pod_uid = pplx_space_k8s_ids::PodUid::parse(format!("{sandbox_id}-uid"))?;
    claim::insert_creating_claim(&mut *connection, sandbox_id, 1, &pod_name, "space")
        .await?
        .ok_or("the sandbox already has an active execution")?;
    if !materialize::record_pod_metadata(
        &mut *connection,
        sandbox_id,
        1,
        Some(pod_uid.as_str()),
        Some("127.0.0.1"),
    )
    .await?
    {
        return Err("the pod's metadata was not recorded".into());
    }
    Ok((pod_name, pod_uid))
}

/// Record a running execution of the `started` row `sandbox_id`, then
/// quarantine the row as the Kubernetes orphan reconciler does when that
/// execution's pod is gone and nothing proves the sandbox recoverable: it
/// leaves the row `quarantined` and unplaced, with no active or target node.
async fn quarantine_orphaned_running_execution<C>(
    connection: &mut C,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
) -> pplx_space_db_test_fixtures::TestDbResult<()>
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    let (pod_name, pod_uid) = record_running_execution(connection, sandbox_id).await?;
    pplx_space_sandbox_store::orphan::quarantine_orphan(
        &mut *connection,
        sandbox_id,
        &[],
        &pplx_space_sandbox_store::orphan::OrphanGuard::PodName {
            name: &pod_name,
            uid: Some(&pod_uid),
            live_pod_required_lifecycles: &[
                pplx_space_sandbox_model::SandboxLifecycle::Started.as_str()
            ],
            pending_pod_lifecycles: &[],
            create_age_threshold_secs: 0,
        },
    )
    .await?
    .ok_or("the orphan reconciler did not quarantine the row")?;
    Ok(())
}

/// Fail unless `seed`'s row holds its lifecycle, for the writers that report
/// no match of their own.
async fn check_seeded<C>(
    connection: &mut C,
    seed: SandboxSeed<'_>,
) -> pplx_space_db_test_fixtures::TestDbResult<()>
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    let lifecycle = pplx_space_sandbox_store::get(&mut *connection, seed.id)
        .await?
        .map(|record| record.lifecycle);
    if lifecycle.as_deref() != Some(seed.lifecycle.as_str()) {
        return Err(format!(
            "sandbox {}: left {lifecycle:?}, not {}",
            seed.id, seed.lifecycle
        )
        .into());
    }
    Ok(())
}
