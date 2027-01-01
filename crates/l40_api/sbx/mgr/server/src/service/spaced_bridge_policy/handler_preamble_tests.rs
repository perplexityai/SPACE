//! The checks the pass-through guest RPC handlers make before their one
//! spaced-host call: the order in which they refuse, and what each refusal
//! returns.
//!
//! Each handler gets requests that fail one check at a time, then requests
//! that fail two at once, which the earlier check must answer. The fake
//! node-manager refuses the endpoint proof every connect captures, so a request
//! that passes every check ends at the connect with that refusal; a request
//! refused earlier must not call node-manager at all.

use std::sync::Arc;

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::Ed25519KeyPair;
use futures_util::future::BoxFuture;
use pplx_space_accounts::{NodeId, SandboxOwner};
use pplx_space_api_route::ed25519::{
    SpaceApiRouteEd25519Claims, SpaceApiRouteEd25519Issuer, SpaceApiRouteEd25519KeyId,
    SpaceApiRouteEd25519Signer, SpaceApiRouteEd25519Token, SpaceApiRouteEd25519VerificationBundle,
    SpaceApiRouteEd25519VerificationGeneration, insert_space_api_route_ed25519_token,
};
use pplx_space_api_route::{RouteIdentityRemediation, route_identity_remediation_from_status};
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleRuntimeState, AutoLifecycleStage, AutoLifecycleWakeSource,
};
use pplx_space_cluster_id::ClusterId;
use pplx_space_execution_spec::guest_image::{
    GuestAgent, GuestDiskLayout, GuestImageContract, GuestNetwork, GuestReadiness,
};
use pplx_space_host_layout::identities::{user_names, users};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_mgr_client::proto::{CaptureSandboxEndpointProofRequest, SandboxEndpointProof};
use pplx_space_node_model::NodeManagedBy;
use pplx_space_rpc_status_protocol::{is_desired_state_apply_terminal, sandbox_not_running_state};
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId, SandboxId,
    SandboxRouteIdentity, SandboxRuntimeLabel,
};
use pplx_space_sbx_mgr_client::is_restart_retry_on_successor;
use pplx_space_sbx_mgr_client::operations as ops;
use pplx_space_uds_peer_auth::{
    LocalRole, PeerIdentity, UdsPeerAccount, UdsPeerAuthorizer, UdsPeerPrincipal,
};
use tonic::{Code, Request, Status};

use super::SpacedRpc;
use crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance;
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::{
    SpacedCloseLoopbackBridgeRequest, SpacedCloseStdinRequest, SpacedConnectProcessRequest,
    SpacedCreateWatcherRequest, SpacedDisableFileChangesRequest, SpacedEnableFileChangesRequest,
    SpacedGetModifiedFilesRequest, SpacedGetStatusRequest, SpacedGetWatcherEventsRequest,
    SpacedKillProcessRequest, SpacedListProcessesRequest, SpacedListRequest, SpacedMkdirRequest,
    SpacedNormalizeWatchRootRequest, SpacedPingGuestRequest, SpacedReadRequest,
    SpacedRemoveRequest, SpacedRemoveWatcherRequest, SpacedRenameRequest, SpacedResizePtyRequest,
    SpacedSendInputRequest, SpacedSendSignalRequest, SpacedStatRequest, SpacedWatchRequest,
    SpacedWriteBatchRequest,
};
use crate::service::{
    MAX_WRITE_BATCH_ENTRIES, RouteStreamEpoch, RouteStreamEpochIdentity, SandboxManagerService,
    SandboxManagerServiceOptions,
};
use crate::state::SandboxState;

/// What the connect answers once the fake node-manager refuses the proof.
const CONNECT_REFUSAL: (Code, &str) = (
    Code::Internal,
    "spaced endpoint attestation could not be evaluated",
);
const FENCE_REFUSAL: (Code, &str) = (
    Code::Aborted,
    "sandbox route stream epoch changed while the stream was opening",
);
const PAYLOAD_REQUIRED: &str = "spaced operation payload is required";
const NOT_STARTED: &str = "sandbox is paused, not started";

#[derive(Clone, Copy, Debug)]
enum Peer {
    Anonymous,
    Unmapped,
    TmplMgr,
    SbxMgr,
    NodeCtl,
    NodeApi,
    ObserverRole,
    OperatorRole,
    Root,
}

const PEERS: [Peer; 9] = [
    Peer::Anonymous,
    Peer::Unmapped,
    Peer::TmplMgr,
    Peer::SbxMgr,
    Peer::NodeCtl,
    Peer::NodeApi,
    Peer::ObserverRole,
    Peer::OperatorRole,
    Peer::Root,
];

/// The uids [`Fixture::new`] gives the local roles, which no host account
/// holds.
const OBSERVER_ROLE_UID: u32 = 3_999_001;
const OPERATOR_ROLE_UID: u32 = 3_999_002;

impl Peer {
    fn identity(self) -> Option<PeerIdentity> {
        let (uid, gid) = match self {
            Self::Anonymous => return None,
            // No account the authorizer knows has this uid.
            Self::Unmapped => (3_999_999, 3_999_999),
            Self::TmplMgr => (
                users::SPACE_TMPLMGR.uid,
                users::SPACE_TMPLMGR.primary_group.gid,
            ),
            Self::SbxMgr => (
                users::SPACE_SBXMGR.uid,
                users::SPACE_SBXMGR.primary_group.gid,
            ),
            Self::NodeCtl => (
                users::SPACE_NODECTL.uid,
                users::SPACE_NODECTL.primary_group.gid,
            ),
            Self::NodeApi => (
                users::SPACE_NODEAPI.uid,
                users::SPACE_NODEAPI.primary_group.gid,
            ),
            Self::ObserverRole => (OBSERVER_ROLE_UID, OBSERVER_ROLE_UID),
            Self::OperatorRole => (OPERATOR_ROLE_UID, OPERATOR_ROLE_UID),
            Self::Root => (0, 0),
        };
        Some(PeerIdentity::new(uid, gid, None))
    }

    fn principal(self) -> &'static str {
        match self {
            Self::Anonymous => unreachable!("an anonymous peer has no principal"),
            Self::Unmapped => "other",
            Self::TmplMgr => user_names::SPACE_TMPLMGR,
            Self::SbxMgr => user_names::SPACE_SBXMGR,
            Self::NodeCtl => user_names::SPACE_NODECTL,
            Self::NodeApi => user_names::SPACE_NODEAPI,
            Self::ObserverRole => UdsPeerPrincipal::Role(LocalRole::Observer).as_str(),
            Self::OperatorRole => UdsPeerPrincipal::Role(LocalRole::Operator).as_str(),
            Self::Root => "root",
        }
    }
}

/// The peers a handler admits. The operator role holds the observer role too.
#[derive(Clone, Copy, Debug)]
enum AllowList {
    /// Root, the observer role, node-api, node-ctl and sandbox-manager.
    Observer,
    /// Root, the operator role and node-api.
    Operator,
    /// Root, the operator role, node-api and node-ctl.
    NetworkPolicyOperator,
}

impl AllowList {
    fn admits(self, peer: Peer) -> bool {
        matches!(
            (self, peer),
            (_, Peer::Root | Peer::NodeApi | Peer::OperatorRole)
                | (
                    Self::Observer,
                    Peer::ObserverRole | Peer::NodeCtl | Peer::SbxMgr
                )
                | (Self::NetworkPolicyOperator, Peer::NodeCtl)
        )
    }
}

/// How a waking handler brings its sandbox to the state it needs.
#[derive(Clone, Copy, Debug)]
enum Wake {
    /// `ensure_active_for_authorized_guest_activity`.
    Mutating,
    /// `ensure_active_for_read_only_guest_activity`, holding a state-writer
    /// lease labelled with the RPC name.
    ReadOnly,
}

/// What a refusal carries in its status metadata for the caller to act on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Marker {
    None,
    /// `mark_sandbox_not_running`, with the state it names.
    NotRunning(&'static str),
    /// `restart_retry_on_successor_status`.
    RetryOnSuccessor,
    /// `mark_desired_state_apply_terminal`.
    ApplyTerminal,
    /// The route-identity rejection, with its remediation.
    RouteIdentity(RouteIdentityRemediation),
}

type Markers = (Option<String>, bool, bool, Option<RouteIdentityRemediation>);

fn markers(status: &Status) -> Markers {
    (
        sandbox_not_running_state(status).map(str::to_owned),
        is_restart_retry_on_successor(status),
        is_desired_state_apply_terminal(status),
        route_identity_remediation_from_status(status),
    )
}

impl Marker {
    fn markers(self) -> Markers {
        match self {
            Self::None => (None, false, false, None),
            Self::NotRunning(state) => (Some(state.to_owned()), false, false, None),
            Self::RetryOnSuccessor => (None, true, false, None),
            Self::ApplyTerminal => (None, false, true, None),
            Self::RouteIdentity(remediation) => (None, false, false, Some(remediation)),
        }
    }
}

/// What a refused request answers.
#[derive(Clone, Debug)]
struct Refusal {
    code: Code,
    message: String,
    marker: Marker,
}

impl Refusal {
    fn marked(self, marker: Marker) -> Self {
        Self { marker, ..self }
    }
}

impl<M: Into<String>> From<(Code, M)> for Refusal {
    fn from((code, message): (Code, M)) -> Self {
        Self {
            code,
            message: message.into(),
            marker: Marker::None,
        }
    }
}

/// A check a handler makes on its operation payload once it has one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PayloadCheck {
    EntryCap,
    ProcessId,
    Signal,
    NegativeSignal,
    PtySize,
}

impl PayloadCheck {
    fn refusal(self) -> String {
        match self {
            Self::EntryCap => format!(
                "entries has {} items, max is {MAX_WRITE_BATCH_ENTRIES}",
                MAX_WRITE_BATCH_ENTRIES + 1
            ),
            Self::ProcessId => "process_id is required".to_owned(),
            Self::Signal | Self::NegativeSignal => "signal must be greater than 0".to_owned(),
            Self::PtySize => "pty size is required".to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Payload {
    Missing,
    Valid,
    /// Present, failing these checks and passing the rest.
    Failing(&'static [PayloadCheck]),
}

impl Payload {
    fn is_present(self) -> bool {
        !matches!(self, Self::Missing)
    }

    fn fails(self, check: PayloadCheck) -> bool {
        matches!(self, Self::Failing(checks) if checks.contains(&check))
    }
}

#[derive(Clone, Copy)]
struct Call<'a> {
    sandbox: &'a str,
    peer: Peer,
    token: Option<&'a SpaceApiRouteEd25519Token>,
    budget_spent: bool,
    payload: Payload,
}

impl<'a> Call<'a> {
    /// Root, with the target's route token and a valid payload.
    fn to(target: &'a Target) -> Self {
        Self {
            sandbox: &target.id,
            peer: Peer::Root,
            token: Some(&target.token),
            budget_spent: false,
            payload: Payload::Valid,
        }
    }

    fn peer(self, peer: Peer) -> Self {
        Self { peer, ..self }
    }

    fn token(self, token: Option<&'a SpaceApiRouteEd25519Token>) -> Self {
        Self { token, ..self }
    }

    fn payload(self, payload: Payload) -> Self {
        Self { payload, ..self }
    }

    /// With a zero `grpc-timeout`, whose deadline has passed at any later read.
    fn budget_spent(self) -> Self {
        Self {
            budget_spent: true,
            ..self
        }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(identity) = self.peer.identity() {
            request.extensions_mut().insert(identity);
        }
        if let Some(token) = self.token {
            insert_space_api_route_ed25519_token(request.metadata_mut(), token).unwrap();
        }
        if self.budget_spent {
            request
                .metadata_mut()
                .insert("grpc-timeout", "0n".parse().unwrap());
        }
        request
    }
}

type Dispatch =
    for<'a> fn(&'a SandboxManagerService, Call<'a>) -> BoxFuture<'a, Result<(), Status>>;

struct Handler {
    rpc: SpacedRpc,
    allow: AllowList,
    stream_fence: bool,
    /// In the order the handler makes them.
    payload_checks: &'static [PayloadCheck],
    dispatch: Dispatch,
}

macro_rules! dispatch {
    ($name:ident: $method:ident($request:ident), |$payload:ident| $operation:expr) => {
        fn $name<'a>(
            service: &'a SandboxManagerService,
            call: Call<'a>,
        ) -> BoxFuture<'a, Result<(), Status>> {
            Box::pin(async move {
                let $payload = call.payload;
                let request = call.request($request {
                    sandbox_id: call.sandbox.to_owned(),
                    operation: $payload.is_present().then(|| $operation),
                });
                service.$method(request).await.map(drop)
            })
        }
    };
    ($name:ident: $method:ident($request:ident), $operation:expr) => {
        dispatch!($name: $method($request), |payload| {
            let _ = payload;
            $operation
        });
    };
    ($name:ident: $method:ident($request:ident)) => {
        fn $name<'a>(
            service: &'a SandboxManagerService,
            call: Call<'a>,
        ) -> BoxFuture<'a, Result<(), Status>> {
            Box::pin(async move {
                let request = call.request($request {
                    sandbox_id: call.sandbox.to_owned(),
                });
                service.$method(request).await.map(drop)
            })
        }
    };
}

fn process_id(payload: Payload) -> String {
    if payload.fails(PayloadCheck::ProcessId) {
        String::new()
    } else {
        "process".to_owned()
    }
}

dispatch!(ping_guest: spaced_ping_guest(SpacedPingGuestRequest));
dispatch!(get_status: spaced_get_status(SpacedGetStatusRequest));
use crate::proto::SpacedDiscoverRequest;
dispatch!(discover: spaced_discover(SpacedDiscoverRequest), ops::DiscoverRequest::default());
use crate::proto::SpacedWalkRequest;
dispatch!(walk: spaced_walk(SpacedWalkRequest), ops::WalkRequest::default());
dispatch!(stat: spaced_stat(SpacedStatRequest), ops::StatRequest::default());
dispatch!(list: spaced_list(SpacedListRequest), ops::ListRequest::default());
dispatch!(read: spaced_read(SpacedReadRequest), ops::ReadRequest::default());
dispatch!(write_batch: spaced_write_batch(SpacedWriteBatchRequest), |payload| {
    ops::WriteBatchRequest {
        entries: vec![
            ops::WriteBatchEntry::default();
            if payload.fails(PayloadCheck::EntryCap) {
                MAX_WRITE_BATCH_ENTRIES + 1
            } else {
                // The largest batch the handler accepts.
                MAX_WRITE_BATCH_ENTRIES
            }
        ],
        ..Default::default()
    }
});
dispatch!(mkdir: spaced_mkdir(SpacedMkdirRequest), ops::MkdirRequest::default());
dispatch!(remove: spaced_remove(SpacedRemoveRequest), ops::RemoveRequest::default());
dispatch!(rename: spaced_rename(SpacedRenameRequest), ops::RenameRequest::default());
dispatch!(watch: spaced_watch(SpacedWatchRequest), ops::WatchRequest::default());
dispatch!(
    create_watcher: spaced_create_watcher(SpacedCreateWatcherRequest),
    ops::CreateWatcherRequest::default()
);
dispatch!(
    normalize_watch_root: spaced_normalize_watch_root(SpacedNormalizeWatchRootRequest),
    ops::NormalizeWatchRootRequest::default()
);
dispatch!(
    get_watcher_events: spaced_get_watcher_events(SpacedGetWatcherEventsRequest),
    ops::GetWatcherEventsRequest::default()
);
dispatch!(
    remove_watcher: spaced_remove_watcher(SpacedRemoveWatcherRequest),
    ops::RemoveWatcherRequest::default()
);
dispatch!(
    enable_file_changes: spaced_enable_file_changes(SpacedEnableFileChangesRequest),
    ops::EnableFileChangesRequest::default()
);
dispatch!(
    disable_file_changes: spaced_disable_file_changes(SpacedDisableFileChangesRequest),
    ops::DisableFileChangesRequest::default()
);
dispatch!(
    get_modified_files: spaced_get_modified_files(SpacedGetModifiedFilesRequest),
    ops::GetModifiedFilesRequest::default()
);
dispatch!(connect_process: spaced_connect_process(SpacedConnectProcessRequest), |payload| {
    ops::ConnectProcessRequest {
        dispatch_id: None,
        process_id: process_id(payload),
        ..Default::default()
    }
});
dispatch!(
    list_processes: spaced_list_processes(SpacedListProcessesRequest),
    ops::ListProcessesRequest::default()
);
dispatch!(send_signal: spaced_send_signal(SpacedSendSignalRequest), |payload| {
    ops::SendSignalRequest {
        process_id: process_id(payload),
        signal: if payload.fails(PayloadCheck::Signal) {
            0
        } else if payload.fails(PayloadCheck::NegativeSignal) {
            -1
        } else {
            15
        },
    }
});
dispatch!(send_input: spaced_send_input(SpacedSendInputRequest), |payload| {
    ops::SendInputRequest {
        process_id: process_id(payload),
        data: Default::default(),
    }
});
dispatch!(close_stdin: spaced_close_stdin(SpacedCloseStdinRequest), |payload| {
    ops::CloseStdinRequest {
        process_id: process_id(payload),
    }
});
dispatch!(resize_pty: spaced_resize_pty(SpacedResizePtyRequest), |payload| {
    ops::ResizePtyRequest {
        process_id: process_id(payload),
        size: (!payload.fails(PayloadCheck::PtySize))
            .then_some(ops::PtySize { rows: 24, cols: 80 }),
    }
});
dispatch!(kill_process: spaced_kill_process(SpacedKillProcessRequest), |payload| {
    ops::KillRequest {
        process_id: process_id(payload),
    }
});
dispatch!(
    close_loopback_bridge: spaced_close_loopback_bridge(SpacedCloseLoopbackBridgeRequest),
    ops::CloseLoopbackBridgeRequest { port: 8080 }
);

/// A row with the operator allow-list and no stream fence.
const fn operator(
    rpc: SpacedRpc,
    payload_checks: &'static [PayloadCheck],
    dispatch: Dispatch,
) -> Handler {
    Handler {
        rpc,
        allow: AllowList::Operator,
        stream_fence: false,
        payload_checks,
        dispatch,
    }
}

const fn fenced(handler: Handler) -> Handler {
    Handler {
        stream_fence: true,
        ..handler
    }
}

const fn observer(rpc: SpacedRpc, dispatch: Dispatch) -> Handler {
    Handler {
        allow: AllowList::Observer,
        ..operator(rpc, &[], dispatch)
    }
}

use PayloadCheck as Check;

const MUTATING_WAKE_HANDLERS: &[Handler] = &[
    operator(SpacedRpc::WriteBatch, &[Check::EntryCap], write_batch),
    operator(SpacedRpc::Mkdir, &[], mkdir),
    operator(SpacedRpc::Remove, &[], remove),
    operator(SpacedRpc::Rename, &[], rename),
    operator(SpacedRpc::CreateWatcher, &[], create_watcher),
    operator(SpacedRpc::RemoveWatcher, &[], remove_watcher),
    operator(SpacedRpc::EnableFileChanges, &[], enable_file_changes),
    operator(SpacedRpc::DisableFileChanges, &[], disable_file_changes),
    operator(
        SpacedRpc::SendSignal,
        &[Check::ProcessId, Check::Signal, Check::NegativeSignal],
        send_signal,
    ),
    operator(SpacedRpc::SendInput, &[Check::ProcessId], send_input),
    operator(SpacedRpc::CloseStdin, &[Check::ProcessId], close_stdin),
    operator(
        SpacedRpc::ResizePty,
        &[Check::ProcessId, Check::PtySize],
        resize_pty,
    ),
    operator(SpacedRpc::KillProcess, &[Check::ProcessId], kill_process),
];

const READ_ONLY_WAKE_HANDLERS: &[Handler] = &[
    operator(SpacedRpc::Discover, &[], discover),
    fenced(operator(SpacedRpc::Walk, &[], walk)),
    operator(SpacedRpc::Stat, &[], stat),
    fenced(operator(SpacedRpc::List, &[], list)),
    fenced(operator(SpacedRpc::Read, &[], read)),
    fenced(operator(SpacedRpc::Watch, &[], watch)),
    operator(SpacedRpc::NormalizeWatchRoot, &[], normalize_watch_root),
    operator(SpacedRpc::GetWatcherEvents, &[], get_watcher_events),
    operator(SpacedRpc::GetModifiedFiles, &[], get_modified_files),
    fenced(operator(
        SpacedRpc::ConnectProcess,
        &[Check::ProcessId],
        connect_process,
    )),
    operator(SpacedRpc::ListProcesses, &[], list_processes),
];

const OBSERVER_HANDLERS: &[Handler] = &[
    observer(SpacedRpc::PingGuest, ping_guest),
    observer(SpacedRpc::GetStatus, get_status),
];

const CLOSE_LOOPBACK_BRIDGE: Handler = Handler {
    allow: AllowList::NetworkPolicyOperator,
    ..operator(SpacedRpc::CloseLoopbackBridge, &[], close_loopback_bridge)
};

/// A sandbox a request names, with a route token for its recorded identity
/// and one for a newer route generation than it records.
struct Target {
    id: String,
    token: SpaceApiRouteEd25519Token,
    stale: SpaceApiRouteEd25519Token,
}

struct Sandboxes {
    started: Target,
    paused: Target,
    paused_wakes_on_command: Target,
    paused_wakes_on_access: Target,
    stopped_wakes_on_access: Target,
    /// Started, with a guest image that has no SPACE guest agent.
    started_without_agent: Target,
    /// Started, with a stream epoch open for a newer route generation.
    fenced: Target,
    /// Never inserted.
    missing: Target,
}

struct Fixture {
    service: SandboxManagerService,
    node_manager: ServedNodeManager,
    signer: SpaceApiRouteEd25519Signer,
    issuer: SpaceApiRouteEd25519Issuer,
    cluster: ClusterId,
    node: NodeId,
    attempt: SandboxActivationAttemptId,
}

impl Fixture {
    fn new() -> Self {
        let key_pair = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let signer = SpaceApiRouteEd25519Signer::from_pkcs8(
            SpaceApiRouteEd25519KeyId::parse("preamble-test-key").unwrap(),
            key_pair.as_ref(),
        )
        .unwrap();
        let issuer = SpaceApiRouteEd25519Issuer::parse("preamble-test-authority").unwrap();
        let cluster = ClusterId::parse("preamble-test").unwrap();
        let bundle = SpaceApiRouteEd25519VerificationBundle::new(
            SpaceApiRouteEd25519VerificationGeneration::new(1).unwrap(),
            issuer.clone(),
            cluster.clone(),
            vec![signer.public_key()],
        )
        .unwrap();
        let node_manager = FakeNodeManager::default()
            .unary(
                "CaptureSandboxEndpointProof",
                |_: CaptureSandboxEndpointProofRequest| {
                    Err::<SandboxEndpointProof, _>(Status::aborted("refused by the test"))
                },
            )
            .serve();
        let mut service = SandboxManagerService::new_with_options(
            crate::db::test_conn(),
            SandboxManagerServiceOptions {
                node_manager: node_manager.connector(),
                route_ed25519_verification_bundle: Some(Arc::new(bundle)),
                ..SandboxManagerServiceOptions::for_test()
            },
        );
        // The service's own accounts, with the local roles held by test uids
        // rather than by whichever host accounts carry the role names.
        service.peer_authorizer = UdsPeerAuthorizer::new(
            "space-sandbox-manager",
            [
                users::SPACE_NODEAPI,
                users::SPACE_TMPLMGR,
                users::SPACE_NODECTL,
                users::SPACE_SBXMGR,
            ]
            .map(|user| UdsPeerAccount::with_fallback_uid(user.name, user.uid))
            .into_iter()
            .chain([
                UdsPeerAccount::role_with_fallback_uid(
                    "preamble-test-observer",
                    LocalRole::Observer,
                    OBSERVER_ROLE_UID,
                ),
                UdsPeerAccount::role_with_fallback_uid(
                    "preamble-test-operator",
                    LocalRole::Operator,
                    OPERATOR_ROLE_UID,
                ),
            ]),
        );
        Self {
            service,
            node_manager,
            signer,
            issuer,
            cluster,
            node: NodeId::new(),
            attempt: SandboxActivationAttemptId::new(),
        }
    }

    fn identity(&self, sandbox_id: SandboxId, route_generation: u64) -> SandboxRouteIdentity {
        SandboxRouteIdentity::try_new(
            sandbox_id,
            RouteGeneration::new(route_generation).unwrap(),
            self.node,
            NodeManagedBy::Kubernetes,
            ExecutionGeneration::new(1).unwrap(),
            self.attempt,
            Some(PodUid::parse("preamble-test-pod").unwrap()),
        )
        .unwrap()
    }

    fn target(&self, sandbox_id: SandboxId) -> Target {
        let mint = |route_generation| {
            let claims = SpaceApiRouteEd25519Claims::space_api_bridge(
                self.issuer.clone(),
                self.cluster.clone(),
                self.identity(sandbox_id, route_generation),
            )
            .unwrap();
            self.signer.mint(&claims).unwrap()
        };
        Target {
            id: sandbox_id.to_string(),
            token: mint(1),
            stale: mint(2),
        }
    }

    fn insert(&self, state: SandboxState, wake_on: &[AutoLifecycleWakeSource]) -> Target {
        self.insert_with_image(state, wake_on, Default::default())
    }

    fn insert_with_image(
        &self,
        state: SandboxState,
        wake_on: &[AutoLifecycleWakeSource],
        guest_image: GuestImageContract,
    ) -> Target {
        let sandbox_id = SandboxId::new();
        let mut auto_lifecycle = AutoLifecyclePolicy {
            wake: Default::default(),
            condition_sets: [(
                AutoLifecycleConditionSetId::AccessIdle,
                AutoLifecycleConditionSet::access_idle(),
            )]
            .into(),
            stages: vec![AutoLifecycleStage {
                condition_set: AutoLifecycleConditionSetId::AccessIdle,
                at: 300,
                action: AutoLifecycleIdleAction::Pause,
            }],
        }
        .normalized();
        auto_lifecycle.wake.on.extend_from_slice(wake_on);
        let identity = self.identity(sandbox_id, 1).into();
        let db = self.service.db_conn().unwrap();
        crate::db::insert_sandbox(
            &db,
            crate::db::InsertSandboxParams {
                id: &sandbox_id.to_string(),
                uuid8: &SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
                state: state.into(),
                template: "seed",
                template_hash: Some("hash"),
                user: &SandboxOwner::parse("user").unwrap(),
                runtime: "fc",
                guest_image,
                snapshots_enabled: false,
                rootfs_size_mb: None,
                disk_io_limits: Default::default(),
                pool_template: None,
                volume_encryption: false,
                process_env: &Default::default(),
                auto_lifecycle: &auto_lifecycle,
                network_policy_override: None,
                network_policy_generation: 0,
                network_policy_authority: crate::db::PolicyAuthority::Cluster,
                auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
            },
        )
        .unwrap();
        if state == SandboxState::Started {
            crate::db::update_runtime_fields(
                &db,
                sandbox_id,
                crate::db::RuntimeFields {
                    uid: 10000,
                    slot: 7,
                    guest_cid: 37,
                    pid: std::process::id(),
                    spaced_host_pid: Some(10001),
                    netgtw_pid: 10002,
                    vsock_uds_path: "/space/run/firecracker/sandboxes/test/root/v.sock",
                    api_socket_path: "/space/run/firecracker/sandboxes/test/api.sock",
                    spaced_endpoint_proof: None,
                    space_api_route_identity: identity,
                    route_identity_provenance: RouteIdentityProvenance::ClusterFenced,
                },
            )
            .unwrap();
        } else if state != SandboxState::Stopped {
            // A stopped sandbox records no execution to identify.
            crate::db::update_space_api_route_identity(
                &db,
                sandbox_id,
                &identity,
                RouteIdentityProvenance::ClusterFenced,
            )
            .unwrap();
        }
        self.target(sandbox_id)
    }

    fn sandboxes(&self) -> Sandboxes {
        let fenced = self.insert(SandboxState::Started, &[]);
        let fenced_id = fenced.id.parse().unwrap();
        self.service.route_stream_epochs.lock().unwrap().insert(
            fenced_id,
            RouteStreamEpoch::new(RouteStreamEpochIdentity(self.identity(fenced_id, 2))),
        );
        Sandboxes {
            started: self.insert(SandboxState::Started, &[]),
            paused: self.insert(SandboxState::Paused, &[]),
            paused_wakes_on_command: self
                .insert(SandboxState::Paused, &[AutoLifecycleWakeSource::Command]),
            paused_wakes_on_access: self
                .insert(SandboxState::Paused, &[AutoLifecycleWakeSource::Access]),
            stopped_wakes_on_access: self
                .insert(SandboxState::Stopped, &[AutoLifecycleWakeSource::Access]),
            started_without_agent: self.insert_with_image(
                SandboxState::Started,
                &[],
                GuestImageContract::new(
                    GuestDiskLayout::OpaqueRawDisk,
                    GuestReadiness::TcpService {
                        port: std::num::NonZeroU16::new(3389).unwrap(),
                    },
                    GuestNetwork::SlotDhcpV1,
                    GuestAgent::Absent,
                )
                .unwrap(),
            ),
            fenced,
            missing: self.target(SandboxId::new()),
        }
    }

    /// Record the sandbox's last access long ago, so that an access recorded
    /// now differs from it at the store's one-second resolution.
    fn backdate_activity(&self, sandbox_id: &str) -> AutoLifecycleRuntimeState {
        let mut state = self
            .service
            .lookup_sandbox(sandbox_id)
            .unwrap()
            .auto_lifecycle_state;
        state.last_access_at = Some(1);
        crate::db::update_auto_lifecycle_state(
            &self.service.db_conn().unwrap(),
            sandbox_id,
            &state,
        )
        .unwrap();
        self.service
            .lookup_sandbox(sandbox_id)
            .unwrap()
            .auto_lifecycle_state
    }

    /// Send each case to `handler`, noting every answer that differs. Only a
    /// request that reaches the connect may call node-manager, and only for
    /// the endpoint proof: a refusal before it wakes nothing.
    async fn run(&self, handler: &Handler, cases: Vec<Case<'_>>, failures: &mut Vec<String>) {
        for case in cases {
            let calls_before = self.node_manager.calls().len();
            let activity_before = case
                .keeps_activity
                .then(|| self.backdate_activity(case.call.sandbox));
            let result = (handler.dispatch)(&self.service, case.call).await;
            if let Some(before) = activity_before {
                let after = self
                    .service
                    .lookup_sandbox(case.call.sandbox)
                    .unwrap()
                    .auto_lifecycle_state;
                if after != before {
                    failures.push(format!(
                        "{} {}: guest activity changed from {before:?} to {after:?}",
                        handler.rpc, case.label
                    ));
                }
            }
            let Refusal {
                code,
                message,
                marker,
            } = &case.expected;
            let calls = self.node_manager.calls().split_off(calls_before);
            let expected_calls = if (*code, message.as_str()) == CONNECT_REFUSAL {
                vec!["CaptureSandboxEndpointProof"]
            } else {
                vec![]
            };
            if calls != expected_calls {
                failures.push(format!(
                    "{} {}: expected node-manager calls {expected_calls:?}, got {calls:?}",
                    handler.rpc, case.label
                ));
            }
            match result {
                Err(status) if status.code() == *code && status.message() == message => {
                    let (expected, found) = (marker.markers(), markers(&status));
                    if found != expected {
                        failures.push(format!(
                            "{} {}: expected marker {expected:?}, got {found:?}",
                            handler.rpc, case.label
                        ));
                    }
                }
                Err(status) => failures.push(format!(
                    "{} {}: expected {code:?} {message:?}, got {:?} {:?}",
                    handler.rpc,
                    case.label,
                    status.code(),
                    status.message()
                )),
                Ok(()) => failures.push(format!(
                    "{} {}: expected {code:?} {message:?}, got Ok",
                    handler.rpc, case.label
                )),
            }
        }
    }
}

struct Case<'a> {
    label: String,
    call: Call<'a>,
    expected: Refusal,
    /// The refusal must leave the sandbox's recorded guest activity as it was.
    keeps_activity: bool,
}

fn case(label: impl Into<String>, call: Call<'_>, expected: impl Into<Refusal>) -> Case<'_> {
    Case {
        label: label.into(),
        call,
        expected: expected.into(),
        keeps_activity: false,
    }
}

impl Case<'_> {
    fn keeps_activity(self) -> Self {
        Self {
            keeps_activity: true,
            ..self
        }
    }
}

fn denied(message: String) -> Refusal {
    (Code::PermissionDenied, message).into()
}

fn missing_token(op: &str) -> Refusal {
    denied(format!("{op} requires a SPACE API route token"))
}

fn stale_route(op: &str) -> Refusal {
    denied(format!(
        "{op} SPACE API route token targets a stale route generation"
    ))
    .marked(Marker::RouteIdentity(
        RouteIdentityRemediation::RefreshRoute,
    ))
}

fn not_found(target: &Target) -> Refusal {
    (Code::NotFound, format!("sandbox not found: {}", target.id)).into()
}

/// A wake's refusal of a paused sandbox it may not wake.
fn not_started_by_wake() -> Refusal {
    Refusal::from((Code::FailedPrecondition, NOT_STARTED)).marked(Marker::NotRunning("paused"))
}

/// Each peer without a route token: refused by the allow-list, or admitted and
/// then answered as `admitted` says.
fn peer_cases<'a>(
    handler: &Handler,
    target: &'a Target,
    admitted: impl Fn(Peer) -> Refusal,
) -> Vec<Case<'a>> {
    let op = handler.rpc.as_str();
    PEERS
        .into_iter()
        .map(|peer| {
            let expected = match peer {
                Peer::Anonymous => (Code::Unauthenticated, "UDS peer credentials missing").into(),
                peer if !handler.allow.admits(peer) => denied(format!(
                    "local peer {} is not authorized for {op}",
                    peer.principal()
                )),
                peer => admitted(peer),
            };
            let call = Call::to(target).peer(peer).token(None);
            case(
                format!("peer {peer:?} without a route token"),
                call,
                expected,
            )
        })
        .collect()
}

/// The route token, then the sandbox: `paused` is what a paused sandbox
/// answers, and `paused_stale` what it answers to a stale route.
fn route_and_sandbox_cases<'a>(
    handler: &Handler,
    s: &'a Sandboxes,
    paused: Refusal,
    paused_stale: Refusal,
) -> Vec<Case<'a>> {
    let op = handler.rpc.as_str();
    let fence = if handler.stream_fence {
        FENCE_REFUSAL
    } else {
        CONNECT_REFUSAL
    };
    vec![
        case(
            "route token for another sandbox",
            Call::to(&s.started).token(Some(&s.missing.token)),
            denied(format!(
                "{op} SPACE API Ed25519 route token targets a different sandbox"
            )),
        ),
        case(
            "sandbox missing",
            Call::to(&s.missing),
            not_found(&s.missing),
        ),
        case(
            "stale route, sandbox missing",
            Call::to(&s.missing).token(Some(&s.missing.stale)),
            not_found(&s.missing),
        ),
        case(
            "route token for another sandbox, sandbox missing",
            Call::to(&s.missing).token(Some(&s.started.token)),
            denied(format!(
                "{op} SPACE API Ed25519 route token targets a different sandbox"
            )),
        ),
        case("sandbox paused", Call::to(&s.paused), paused),
        case(
            "stale route",
            Call::to(&s.started).token(Some(&s.started.stale)),
            stale_route(op),
        ),
        case(
            "stale route, sandbox paused",
            Call::to(&s.paused).token(Some(&s.paused.stale)),
            paused_stale,
        ),
        case(
            "guest image without an agent",
            Call::to(&s.started_without_agent),
            (Code::Unimplemented, "guest image has no SPACE guest agent"),
        )
        .keeps_activity(),
        case("stream epoch changed", Call::to(&s.fenced), fence),
        case("every check passes", Call::to(&s.started), CONNECT_REFUSAL),
    ]
}

/// A request without its operation payload, refused before the sandbox is
/// looked up.
fn payload_cases<'a>(handler: &Handler, s: &'a Sandboxes) -> Vec<Case<'a>> {
    let op = handler.rpc.as_str();
    let mut cases = vec![
        case(
            "no route token, no payload",
            Call::to(&s.started).token(None).payload(Payload::Missing),
            missing_token(op),
        ),
        case(
            "no payload",
            Call::to(&s.started).payload(Payload::Missing),
            (Code::InvalidArgument, PAYLOAD_REQUIRED),
        ),
        case(
            "no payload, sandbox missing",
            Call::to(&s.missing).payload(Payload::Missing),
            (Code::InvalidArgument, PAYLOAD_REQUIRED),
        ),
    ];
    if !handler.payload_checks.is_empty() {
        cases.push(case(
            "no route token, payload checks fail",
            Call::to(&s.started)
                .token(None)
                .payload(Payload::Failing(handler.payload_checks)),
            missing_token(op),
        ));
    }
    for check in handler.payload_checks {
        cases.push(case(
            format!("{check:?} fails, sandbox missing"),
            Call::to(&s.missing).payload(Payload::Failing(std::slice::from_ref(check))),
            (Code::InvalidArgument, check.refusal()),
        ));
    }
    if let [first, _, ..] = handler.payload_checks {
        cases.push(case(
            "every payload check fails, sandbox missing",
            Call::to(&s.missing).payload(Payload::Failing(handler.payload_checks)),
            (Code::InvalidArgument, first.refusal()),
        ));
    }
    cases
}

/// The wake authorizes the route before it refuses a sandbox that is not
/// running, wakes only on access, and passes the request's budget on.
fn waking_cases<'a>(handler: &Handler, s: &'a Sandboxes) -> Vec<Case<'a>> {
    let op = handler.rpc.as_str();
    let mut cases = peer_cases(handler, &s.started, |_| missing_token(op));
    cases.extend(payload_cases(handler, s));
    cases.extend(route_and_sandbox_cases(
        handler,
        s,
        not_started_by_wake(),
        stale_route(op),
    ));
    cases.extend([
        case(
            "sandbox paused, wakes on commands only, budget spent",
            Call::to(&s.paused_wakes_on_command).budget_spent(),
            not_started_by_wake(),
        ),
        case(
            "sandbox paused, wakes on access, budget spent",
            Call::to(&s.paused_wakes_on_access).budget_spent(),
            (
                Code::DeadlineExceeded,
                "sandbox did not become active in time; current state: paused",
            ),
        ),
        case(
            "stale route, stream epoch changed",
            Call::to(&s.fenced).token(Some(&s.fenced.stale)),
            stale_route(op),
        ),
    ]);
    cases
}

/// The cases that tell the two wakes apart: the service is draining for
/// restart and the handler is called directly. Only the read-only wake asks
/// for a state-writer lease of its own, labelled with the RPC name; it
/// refuses a paused sandbox with that label and lets a started one through.
/// In the running service the restart-admission layer is in front of the
/// handlers. It passes a read-only RPC through without a lease, so the
/// read-only cases are what the handler answers there. It refuses a mutating
/// RPC that arrives during a drain before the handler runs, so the mutating
/// case is reached only by this direct call.
fn draining_cases<'a>(handler: &Handler, wake: Wake, s: &'a Sandboxes) -> Vec<Case<'a>> {
    let op = handler.rpc.as_str();
    match wake {
        Wake::ReadOnly => vec![
            case(
                "draining, sandbox paused",
                Call::to(&s.paused),
                Refusal::from((
                    Code::Unavailable,
                    format!(
                        "sandbox-manager state changes are draining; retry on successor ({op})"
                    ),
                ))
                .marked(Marker::RetryOnSuccessor),
            ),
            case(
                "draining, sandbox started",
                Call::to(&s.started),
                CONNECT_REFUSAL,
            ),
        ],
        Wake::Mutating => vec![case(
            "draining, sandbox paused",
            Call::to(&s.paused),
            not_started_by_wake(),
        )],
    }
}

async fn check_waking_handlers(handlers: &[Handler], wake: Wake) {
    let fixture = Fixture::new();
    let s = fixture.sandboxes();
    let mut failures = Vec::new();
    for handler in handlers {
        fixture
            .run(handler, waking_cases(handler, &s), &mut failures)
            .await;
    }
    fixture.service.begin_draining_for_restart();
    for handler in handlers {
        fixture
            .run(handler, draining_cases(handler, wake, &s), &mut failures)
            .await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn mutating_wake_handlers_refuse_in_preamble_order() {
    if !crate::service::tests::enter_route_test_process(&[]) {
        return;
    }
    check_waking_handlers(MUTATING_WAKE_HANDLERS, Wake::Mutating).await;
}

#[tokio::test]
async fn read_only_wake_handlers_refuse_in_preamble_order() {
    if !crate::service::tests::enter_route_test_process(&[]) {
        return;
    }
    check_waking_handlers(READ_ONLY_WAKE_HANDLERS, Wake::ReadOnly).await;
}

/// No wake: the sandbox must already be started, and is looked up before the
/// route is authorized against it.
#[tokio::test]
async fn observer_handlers_refuse_in_preamble_order() {
    if !crate::service::tests::enter_route_test_process(&[]) {
        return;
    }
    let fixture = Fixture::new();
    let s = fixture.sandboxes();
    let not_started = Refusal::from((Code::FailedPrecondition, NOT_STARTED));
    let mut failures = Vec::new();
    for handler in OBSERVER_HANDLERS {
        let op = handler.rpc.as_str();
        let mut cases = peer_cases(handler, &s.started, |_| missing_token(op));
        cases.extend(route_and_sandbox_cases(
            handler,
            &s,
            not_started.clone(),
            not_started.clone(),
        ));
        cases.extend([
            case(
                "sandbox paused, wakes on access, budget spent",
                Call::to(&s.paused_wakes_on_access).budget_spent(),
                not_started.clone(),
            ),
            case(
                "sandbox stopped, wakes on access",
                Call::to(&s.stopped_wakes_on_access),
                (Code::FailedPrecondition, "sandbox is stopped, not started"),
            ),
        ]);
        fixture.run(handler, cases, &mut failures).await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Node-ctl needs no route token; every other admitted peer does. The sandbox
/// must be in a state whose guest may be live, and is looked up before the
/// route is authorized against it.
#[tokio::test]
async fn close_loopback_bridge_refuses_in_preamble_order() {
    if !crate::service::tests::enter_route_test_process(&[]) {
        return;
    }
    let fixture = Fixture::new();
    let s = fixture.sandboxes();
    let handler = &CLOSE_LOOPBACK_BRIDGE;
    let op = handler.rpc.as_str();
    let not_reachable = Refusal::from((
        Code::FailedPrecondition,
        "sandbox is paused; the guest is not reachable for loopback bridge operations",
    ))
    .marked(Marker::ApplyTerminal);
    let node_ctl = |target| Call::to(target).peer(Peer::NodeCtl).token(None);
    let mut cases = peer_cases(handler, &s.started, |peer| match peer {
        Peer::NodeCtl => CONNECT_REFUSAL.into(),
        _ => missing_token(op),
    });
    cases.extend(payload_cases(handler, &s));
    cases.extend(route_and_sandbox_cases(
        handler,
        &s,
        not_reachable.clone(),
        not_reachable.clone(),
    ));
    cases.extend([
        case(
            "node-ctl with a stale route token",
            node_ctl(&s.started).token(Some(&s.started.stale)),
            CONNECT_REFUSAL,
        ),
        case(
            "node-ctl, no payload",
            node_ctl(&s.started).payload(Payload::Missing),
            (Code::InvalidArgument, PAYLOAD_REQUIRED),
        ),
        case(
            "node-ctl, sandbox paused",
            node_ctl(&s.paused),
            not_reachable.clone(),
        ),
        case(
            "sandbox paused, wakes on access, budget spent",
            Call::to(&s.paused_wakes_on_access).budget_spent(),
            not_reachable,
        ),
    ]);
    let mut failures = Vec::new();
    fixture.run(handler, cases, &mut failures).await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The `Spaced*` handlers the tables above have no row for.
const HANDLERS_WITHOUT_A_ROW: [SpacedRpc; 4] = [
    SpacedRpc::WaitReady,
    SpacedRpc::Write,
    SpacedRpc::StartProcess,
    SpacedRpc::OpenLoopbackBridge,
];

#[test]
fn every_spaced_rpc_has_one_row_or_is_left_out() {
    let listed: Vec<SpacedRpc> = MUTATING_WAKE_HANDLERS
        .iter()
        .chain(READ_ONLY_WAKE_HANDLERS)
        .chain(OBSERVER_HANDLERS)
        .chain([&CLOSE_LOOPBACK_BRIDGE])
        .map(|handler| handler.rpc)
        .chain(HANDLERS_WITHOUT_A_ROW)
        .collect();
    for rpc in SpacedRpc::ALL {
        let times = listed.iter().filter(|listed| *listed == rpc).count();
        assert_eq!(times, 1, "{rpc} is listed {times} times");
    }
}
