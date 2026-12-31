use pplx_space_host_layout::identities::user_names;
use pplx_space_uds_peer_auth::{LocalRole, UdsPeerPrincipal};

pub(super) const ALLOW_SANDBOX_OBSERVER: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Observer),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
    UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
];
pub(super) const ALLOW_SANDBOX_OBSERVER_OR_TMPLMGR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Observer),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_TMPLMGR),
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
    UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
];
// Guest update administration requires root or a local operator; node-api
// retains separate authority for lifecycle and backup RPCs.
pub(super) const ALLOW_LOCAL_OPERATOR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
];
pub(super) const ALLOW_SANDBOX_OPERATOR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
];
/// GuardedCreate, GuardedStart, StopExecution and DeleteExecution are for
/// the SPACE shim, which runs as root; the local operator role may send them
/// by hand. Other services keep using Create, Start, Stop and Delete.
pub(super) const ALLOW_SANDBOX_GUARDED_LIFECYCLE: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
];
/// GuardedWake is for the SPACE shim, which runs as root. It always carries
/// a start context, which the operator role may not send (see
/// `ALLOW_SANDBOX_START_CONTEXT`), so only root is admitted. Other services
/// keep using Wake.
pub(super) const ALLOW_SANDBOX_GUARDED_WAKE: &[UdsPeerPrincipal] = &[UdsPeerPrincipal::Root];
/// A discard delete erases what may be a sandbox's only copy, so only root
/// and the local operator role may send one: no service principal is
/// admitted. Nothing in the tree sends it but the CLI.
pub(super) const ALLOW_RETAINED_FILESYSTEM_DISCARD: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
];
pub(super) const ALLOW_SANDBOX_AUTO_LIFECYCLE_OPERATOR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
];
pub(super) const ALLOW_SANDBOX_NETWORK_POLICY_OPERATOR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
];
/// Only `node-ctl` (and local operators/root) reconciles guest configuration
/// onto a sandbox; `node-api` is not admitted.
pub(super) const ALLOW_SANDBOX_GUEST_CONFIG_OPERATOR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
];
pub(super) const ALLOW_SANDBOX_SNAPSHOT_OPERATOR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
];
pub(super) const ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_TMPLMGR),
    UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
];
pub(super) const ALLOW_AUTO_LIFECYCLE_DELETE_RECEIPTS: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
];
// The pending-backup inventory is the node's own answer to "what on this
// disk has no durable copy". Its only caller is node-ctl, which publishes it
// in the Full census; root covers break-glass inspection. Deliberately not
// the general observer set, which would put a node's data-loss exposure in
// front of every local reader.
pub(super) const ALLOW_LOCAL_BACKUP_INVENTORY: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
];
// A drain seals the node and evacuates every resident, and its cancel
// unseals it. A preview changes nothing but answers what a drain would find
// on the whole node. node-api relays both for the control plane and
// authorizes that caller first; root may drive them by hand.
pub(super) const ALLOW_NODE_DRAIN: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
];
pub(super) const ALLOW_SANDBOX_ADMIN_OR_TMPLMGR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Admin),
    UdsPeerPrincipal::Service(user_names::SPACE_TMPLMGR),
];
pub(super) const ALLOW_SANDBOX_POOL_ADOPT: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Admin),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_TMPLMGR),
];
pub(super) const ALLOW_SANDBOX_START_CONTEXT: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Admin),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
];
/// The callers that run lifecycle work for the control plane. Every one is
/// also allowed Start and Stop, which an upgrade runs as its caller.
pub(super) const ALLOW_SANDBOX_RUNTIME_UPGRADE: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
];
// Cluster-deleted evictions are driven by node-ctl's desired-state facet
// sync, which carries the authoritative "no cluster row" signal. Root and
// the local operator role cover break-glass tooling; deliberately not the
// general sandbox-operator set.
pub(super) const ALLOW_SANDBOX_CLUSTER_DELETED_EVICT: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
];
