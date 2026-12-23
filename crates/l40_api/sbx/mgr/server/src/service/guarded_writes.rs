//! [`pplx_space_sbx_mgr_client::REQUIRE_GUARDED_CLUSTER_POLICY_WRITES_ENV`]:
//! while it is on, a cluster-authority network policy write without an
//! expected policy reference is refused before anything launches, any policy
//! is written or any donor is claimed. A Start on a node without the
//! sandbox's row may restore the row and its disk first; they stay for a retry
//! with a reference or a delete. A local-authority write isn't a cluster write
//! and passes.

use pplx_space_accounts::SandboxOwner;
use pplx_space_uds_peer_auth::{AuthorizedUdsPeer, UdsPeerPrincipal};
use tonic::Status;

use crate::proto::CreateRequest;

const SETTING: &str = pplx_space_sbx_mgr_client::REQUIRE_GUARDED_CLUSTER_POLICY_WRITES_ENV;

/// [`SETTING`], read once at startup and logged with its raw value. An
/// unrecognized value reads as off, with a warning naming it.
pub(super) fn required_from_env() -> bool {
    let raw = std::env::var(SETTING).ok();
    let required = pplx_space_env_vars::env_flag(raw.as_deref(), false);
    if let Some(raw) = raw
        .as_deref()
        .filter(|raw| pplx_space_env_vars::parse_env_flag(raw).is_none())
    {
        tracing::warn!(
            setting = SETTING,
            raw,
            "unrecognized value for an on/off setting; reading it as off"
        );
    }
    tracing::info!(
        setting = SETTING,
        raw = raw.as_deref().unwrap_or("<unset>"),
        required,
        "guarded cluster policy writes"
    );
    required
}

/// The refusal of a cluster write that carries no expected reference.
pub(crate) fn guarded_write_required(write: &str) -> Status {
    pplx_space_sbx_mgr_client::guarded_policy_write_required_status(Status::failed_precondition(
        format!("{write} needs an expected policy reference while {SETTING} is on"),
    ))
}

/// Whether a write carrying `policy` under the wire `authority` is a local
/// write. Only an explicit policy under local authority is: an inheriting
/// write, and an unset or unknown authority, count as cluster.
pub(super) fn is_local_write(has_policy: bool, authority: i32) -> bool {
    has_policy
        && crate::db::PolicyAuthority::try_from(authority) == Ok(crate::db::PolicyAuthority::Local)
}

/// Template Manager's own Create of a pool seed or snapshot builder: the
/// peer authenticates as Template Manager, the sandbox is Template
/// Manager's, and the request carries no network policy and no template
/// default, so it inherits the template's default as it does without the
/// setting. A pool seed holds no policy until a guarded adoption.
fn is_template_manager_own_create(
    peer: &AuthorizedUdsPeer,
    owner: &SandboxOwner,
    req: &CreateRequest,
) -> bool {
    peer.principal() == UdsPeerPrincipal::Service(super::SPACE_TMPLMGR_ACCOUNT)
        && owner.kind() == pplx_space_accounts::SandboxOwnerKind::TemplateManager
        && req.network_policy.is_none()
        && req.template_network_policy.is_none()
}

/// Refuses a Create that is a cluster write without an expected reference,
/// from the request alone, while `required`.
pub(super) fn refuse_unguarded_create(
    required: bool,
    peer: &AuthorizedUdsPeer,
    owner: &SandboxOwner,
    req: &CreateRequest,
) -> Result<(), Status> {
    if !required
        || !req.expected_policy_ref.is_empty()
        || is_local_write(req.network_policy.is_some(), req.network_policy_authority)
        || is_template_manager_own_create(peer, owner, req)
    {
        return Ok(());
    }
    Err(guarded_write_required("a Create under cluster authority"))
}

#[cfg(test)]
mod tests;
