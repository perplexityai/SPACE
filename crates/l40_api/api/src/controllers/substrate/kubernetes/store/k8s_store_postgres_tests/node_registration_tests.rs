//! Kubernetes node registration through `upsert_k8s_node_role`, reached
//! through each production caller: who owns `nodes.state`, and how a
//! tombstone that commits mid-upsert rolls back every caller's transaction.

use pplx_space_accounts::NodeId;
use pplx_space_k8s_node_id::Ec2InstanceId;
use pplx_space_node_model::NodeDrainMode;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_registration_store::K8sNodeRegistration;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::direct::{AdminNodeRow, admin_node};
use pplx_space_node_registration_store::drain_v2::start_v2_drain;
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_registration_store::lookup::k8s_node_identity;
use tokio_util::task::AbortOnDropHandle;

use super::*;

/// The production paths that register a Kubernetes node, each with the
/// state write it makes.
#[derive(Clone, Copy, Debug)]
pub(super) enum RegistrationCaller {
    /// `kube_node_sync`, the lifecycle owner.
    NodeSync,
    /// The admin inventory listing.
    InventoryListing,
    /// Pod placement, inside its own transaction.
    PodPlacement,
}

impl RegistrationCaller {
    pub(super) const ALL: [Self; 3] = [Self::NodeSync, Self::InventoryListing, Self::PodPlacement];

    /// Registers `node_id` as the caller would. `sandbox_id` names the
    /// sandbox pod placement records; the inventory callers ignore it.
    pub(super) async fn register(
        self,
        store: &K8sStore,
        sandbox_id: SandboxId,
        node_name: &str,
        node_id: NodeId,
    ) -> Result<(), SubstrateError> {
        let address = Some("10.0.0.70");
        let inventory = |state| {
            store.persist_k8s_node_inventory(K8sNodeRoleUpsert {
                node_name,
                node_uid: "uid-registration",
                node_id,
                role: NodeRole::Worker,
                address,
                state,
                instance_id: None,
            })
        };
        match self {
            Self::NodeSync => inventory(NodeStateWrite::Manage(NodeLifecycleState::Ready))
                .await
                .map(drop),
            Self::InventoryListing => {
                inventory(NodeStateWrite::InsertOnly(NodeLifecycleState::Ready))
                    .await
                    .map(drop)
            }
            Self::PodPlacement => {
                store
                    .persist_pod_node_placement(PodNodePlacement {
                        sandbox_id,
                        node_name,
                        node_uid: "uid-registration",
                        node_id,
                        role: NodeRole::Worker,
                        address,
                        instance_id: None,
                    })
                    .await
            }
        }
    }
}

/// Register `node_id` as a worker at `address` in `state`, with no heartbeat:
/// a Kubernetes node as its inventory registers it, with its `node_k8s` row
/// (`register_k8s_node`, under a name and UID derived from the id), and a
/// Direct node as the Direct registry inserts its `nodes` row.
pub(super) async fn insert_node_row(
    pool: &PgPool,
    node_id: NodeId,
    address: &str,
    managed_by: SubstrateKind,
    state: &str,
) -> TestResult {
    match managed_by {
        SubstrateKind::Kubernetes => {
            let name = format!("space-test-node-{}", node_id.as_uuid().simple());
            let uid = format!("uid-{node_id}");
            let mut tx = pool.begin().await?;
            pplx_space_node_registration_store::register_k8s_node(
                &mut *tx,
                K8sNodeRegistration {
                    node_id,
                    name: &name,
                    uid: &uid,
                    role: NodeRole::Worker,
                    address: Some(address),
                    state,
                    manage_state: true,
                    instance_id: None,
                },
                |_| {},
            )
            .await?;
            tx.commit().await?;
        }
        SubstrateKind::Space => {
            register_node(
                pool,
                node_id,
                &RegistryNodeWrite {
                    address: Some(address),
                    role: NodeRole::Worker,
                    managed_by,
                    state: Some(state),
                    stamp_heartbeat: false,
                },
            )
            .await?;
        }
    }
    Ok(())
}

/// `node_id`'s admin row; `None` when its `nodes` row is gone.
pub(super) async fn node_row(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<Option<AdminNodeRow<serde_json::Value, serde_json::Value>>> {
    Ok(admin_node(pool, node_id).await?)
}

/// What any registration leaves behind for a node and the sandbox placed on
/// it: the `nodes` and `node_k8s` rows, the sandbox's active node, and the
/// active execution's Kubernetes node name.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct RegistrationFootprint {
    nodes: i64,
    node_k8s: i64,
    active_node_id: Option<NodeId>,
    execution_node_name: Option<String>,
}

impl RegistrationFootprint {
    pub(super) const NONE: Self = Self {
        nodes: 0,
        node_k8s: 0,
        active_node_id: None,
        execution_node_name: None,
    };
}

/// A started sandbox with an active execution, so pod placement has rows it
/// would write if registration let it continue.
pub(super) async fn insert_placeable_sandbox(fixture: &PostgresStore) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    Ok(sandbox_id)
}

pub(super) async fn registration_footprint(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> TestResult<RegistrationFootprint> {
    let sandbox = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the placed sandbox row exists")?;
    let executions = pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id).await?;
    Ok(RegistrationFootprint {
        nodes: i64::from(node_row(pool, node_id).await?.is_some()),
        node_k8s: i64::from(k8s_node_identity(pool, node_id).await?.is_some()),
        active_node_id: sandbox.active_node_id,
        execution_node_name: executions
            .into_iter()
            .find(|execution| execution.active)
            .and_then(|execution| execution.k8s_node_name),
    })
}

/// Every `NodeLifecycleState`, so a sweep over it covers the whole enum.
fn every_node_lifecycle_state() -> [NodeLifecycleState; 2] {
    let all = [NodeLifecycleState::Ready, NodeLifecycleState::Registered];
    for state in all {
        // Adding a state fails this match until `all` lists it.
        match state {
            NodeLifecycleState::Ready | NodeLifecycleState::Registered => {}
        }
    }
    all
}

/// `Manage` writes `state` on insert and on conflict; `InsertOnly` writes it
/// only on insert and never overwrites an existing node's state, whichever
/// direction the write would move it. Every existing state (or none) meets
/// every write with the existing row's address and UID, so only `state`
/// differs. Each `InsertOnly` write over an existing row runs again with a
/// new address, so the conflict update fires: it must refresh the address and
/// keep the existing state.
///
/// `changed` is asserted for `Manage` only: `kube_node_sync` collects it, and
/// both `InsertOnly` callers discard it.
#[tokio::test(flavor = "current_thread")]
async fn only_a_managed_state_write_overwrites_an_existing_node_state() -> TestResult {
    let fixture = postgres_store().await?;
    let mut existing_states = vec![None];
    existing_states.extend(every_node_lifecycle_state().map(Some));
    let mut writes = Vec::new();
    for state in every_node_lifecycle_state() {
        writes.extend([
            NodeStateWrite::Manage(state),
            NodeStateWrite::InsertOnly(state),
        ]);
    }

    let mut cases = Vec::new();
    for existing in existing_states {
        for write in writes.iter().copied() {
            let node_id = NodeId::new();
            let node_name = format!("space-test-state-write-{}", node_id.as_uuid().simple());
            let persist = |address, state| {
                fixture.store.persist_k8s_node_inventory(K8sNodeRoleUpsert {
                    node_name: &node_name,
                    node_uid: "uid-state-write",
                    node_id,
                    role: NodeRole::Worker,
                    address: Some(address),
                    state,
                    instance_id: None,
                })
            };
            if let Some(existing) = existing {
                persist("10.0.0.71", NodeStateWrite::Manage(existing)).await?;
            }

            let changed = persist("10.0.0.71", write).await?;

            let expected = match (existing, write) {
                (None, NodeStateWrite::Manage(written) | NodeStateWrite::InsertOnly(written)) => {
                    written
                }
                (Some(_), NodeStateWrite::Manage(written)) => written,
                (Some(existing), NodeStateWrite::InsertOnly(_)) => existing,
            };
            let case = format!("existing {existing:?}, write {write:?}");
            if let NodeStateWrite::Manage(written) = write {
                assert_eq!(changed, existing != Some(written), "{case}: changed");
            }
            cases.push((node_id, expected, "10.0.0.71", case));

            // The same insert-only write over the existing row, with a new
            // address so the conflict update runs.
            if let (Some(existing), NodeStateWrite::InsertOnly(_)) = (existing, write) {
                let node_id = NodeId::new();
                let node_name = format!("space-test-state-write-{}", node_id.as_uuid().simple());
                let persist = |address, state| {
                    fixture.store.persist_k8s_node_inventory(K8sNodeRoleUpsert {
                        node_name: &node_name,
                        node_uid: "uid-state-write",
                        node_id,
                        role: NodeRole::Worker,
                        address: Some(address),
                        state,
                        instance_id: None,
                    })
                };
                persist("10.0.0.71", NodeStateWrite::Manage(existing)).await?;
                persist("10.0.0.72", write).await?;
                cases.push((
                    node_id,
                    existing,
                    "10.0.0.72",
                    format!("existing {existing:?}, write {write:?}, new address"),
                ));
            }
        }
    }

    // Read back after every case has run, so a write that strayed onto
    // another case's row shows up there too.
    for (node_id, expected, expected_address, case) in cases {
        let row = node_row(&fixture.pool, node_id)
            .await?
            .ok_or_else(|| format!("{case}: the node row exists"))?;
        let state = row
            .state
            .ok_or_else(|| format!("{case}: the node has a state"))?;
        let address = row
            .address
            .ok_or_else(|| format!("{case}: the node has an address"))?
            .to_string();
        assert_eq!(state, expected.as_str(), "{case}");
        assert_eq!(address, expected_address, "{case}: address");
    }
    Ok(())
}

/// An admin terminate (delete the `nodes` row, record the tombstone) that
/// commits while a registration waits on that row passes the tombstone
/// pre-check unseen. The registration then re-creates both rows, and only the
/// re-check after the upsert keeps them deleted: it fails the caller's
/// transaction, which rolls back every row the registration wrote.
/// Swept over every caller, so pod placement must also return the refusal and
/// commit none of its own writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tombstone_committed_mid_registration_rolls_back_every_caller() -> TestResult {
    // The held terminate, the blocked registration, and the probe that sees it
    // wait.
    let fixture = postgres_store_with_max_connections(3).await?;
    for caller in RegistrationCaller::ALL {
        let node_id = NodeId::new();
        let node_name = format!("space-test-terminated-{}", node_id.as_uuid().simple());
        let sandbox_id = insert_placeable_sandbox(&fixture).await?;
        RegistrationCaller::NodeSync
            .register(&fixture.store, sandbox_id, &node_name, node_id)
            .await?;

        // The admin terminate deletes only a node a v1 drain has moved to
        // `terminating`.
        let terminating = update_drain_columns(
            &fixture.pool,
            node_id,
            DrainColumnsUpdate {
                phase: Some("terminating"),
                set_started_at: true,
                clear_started_at: false,
                terminate_decrement_capacity: None,
                drain_mode: Some(NodeDrainMode::Forced),
            },
        )
        .await?;
        if !terminating {
            return Err(format!("{caller:?}: the drain wrote no node row").into());
        }

        let mut terminate = fixture.pool.begin().await?;
        let terminate_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *terminate)
            .await?;
        let deleted = pplx_space_node_registration_store::tombstone::delete_terminating_k8s_node(
            &mut *terminate,
            node_id,
        )
        .await?;
        if !deleted {
            return Err(format!("{caller:?}: the terminate deleted no node row").into());
        }
        pplx_space_node_registration_store::tombstone::record_admin_terminate_tombstone(
            &mut *terminate,
            node_id,
            &node_name,
            NodeRole::Worker.as_str(),
        )
        .await?;

        let store = fixture.store.clone();
        let name = node_name.clone();
        let registration = AbortOnDropHandle::new(tokio::spawn(async move {
            caller.register(&store, sandbox_id, &name, node_id).await
        }));
        wait_until_blocked_by(&fixture.pool, terminate_pid).await?;

        terminate.commit().await?;
        let result = tokio::time::timeout(Duration::from_secs(5), registration).await??;

        assert!(
            matches!(result, Err(SubstrateError::NodeTombstoned { .. })),
            "{caller:?}: {result:?}"
        );
        if let Err(err) = &result {
            assert!(
                err.to_string().contains("tombstoned"),
                "{caller:?}: the error must mention the tombstone: {err}"
            );
        }
        assert_eq!(
            registration_footprint(&fixture.pool, node_id, sandbox_id).await?,
            RegistrationFootprint::NONE,
            "{caller:?}: the terminated node must stay deleted"
        );
    }
    Ok(())
}

/// A Node under a new uid that reports no instance yet, for a node with a
/// v2 drain, is refused on every caller's tombstone path, the per-node skip
/// each one already takes, with a warning, and writes nothing: the row
/// keeps its uid and its drain, and pod placement records no node for the
/// sandbox.
#[tokio::test(flavor = "current_thread")]
async fn a_v2_nodes_new_uid_without_an_instance_is_skipped_by_every_caller() -> TestResult {
    let fixture = postgres_store().await?;
    for caller in RegistrationCaller::ALL {
        let node_name = format!("fenced-{caller:?}").to_lowercase();
        let node_id = NodeId::new();
        // Registered under its first uid with its instance, then drained by
        // the v2 engine.
        let instance = Ec2InstanceId::parse("i-0a1b2c3d").ok_or("a valid instance ID")?;
        fixture
            .store
            .persist_k8s_node_inventory(K8sNodeRoleUpsert {
                node_name: &node_name,
                node_uid: "uid-before",
                node_id,
                role: NodeRole::Worker,
                address: Some("10.0.0.71"),
                state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
                instance_id: Some(&instance),
            })
            .await?;
        let mut drain = fixture.pool.begin().await?;
        let draining = update_drain_columns(
            &mut *drain,
            node_id,
            DrainColumnsUpdate {
                phase: Some("draining"),
                set_started_at: true,
                clear_started_at: false,
                terminate_decrement_capacity: None,
                drain_mode: None,
            },
        )
        .await?;
        if !draining {
            return Err(format!("{caller:?}: the drain wrote no node row").into());
        }
        start_v2_drain(&mut *drain, node_id, 0).await?;
        drain.commit().await?;
        let drain_status = node_row(&fixture.pool, node_id)
            .await?
            .ok_or_else(|| format!("{caller:?}: the drained node row exists"))?
            .drain_status;
        if drain_status.is_none() {
            return Err(format!("{caller:?}: the v2 drain recorded no status").into());
        }
        let sandbox_id = insert_placeable_sandbox(&fixture).await?;

        let result = caller
            .register(&fixture.store, sandbox_id, &node_name, node_id)
            .await;
        assert!(
            matches!(result, Err(SubstrateError::NodeTombstoned { .. })),
            "{caller:?}: {result:?}"
        );
        let registration = k8s_node_identity(&fixture.pool, node_id)
            .await?
            .ok_or_else(|| format!("{caller:?}: the node_k8s row exists"))?;
        let node = node_row(&fixture.pool, node_id)
            .await?
            .ok_or_else(|| format!("{caller:?}: the node row exists"))?;
        let kept = (
            registration.k8s_node_uid,
            node.drain_phase,
            node.drain_status,
        );
        assert_eq!(
            kept,
            (
                Some("uid-before".to_owned()),
                Some("draining".to_owned()),
                drain_status,
            ),
            "{caller:?}"
        );
        let placed = pplx_space_sandbox_store::get(&fixture.pool, sandbox_id)
            .await?
            .ok_or_else(|| format!("{caller:?}: the sandbox row exists"))?
            .active_node_id;
        assert_eq!(placed, None, "{caller:?}");
    }
    Ok(())
}
