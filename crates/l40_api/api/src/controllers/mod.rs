pub use pplx_space_sbx_mgr_client::auto_lifecycle::policy as auto_lifecycle;
pub mod sandbox;
pub mod substrate;
pub mod template;

#[cfg(test)]
mod test_fixtures;

use std::fmt;

#[cfg(test)]
pub(crate) use pplx_space_substrate::controller_error::NODE_DRAIN_RETRY_AFTER;
pub use pplx_space_substrate::controller_error::{ControllerError, ControllerRetryAfterCause};
pub(crate) use pplx_space_substrate::controller_error::{
    DbErrorLike, SandboxNotRunning, SnapshotUploadCheck, SnapshotUploadInFlight,
    TemplateReleaseMiss, db_contention_error, is_activation_sealed,
};

pub(crate) fn internal_error(message: &'static str, error: impl fmt::Display) -> ControllerError {
    ControllerError::internal(format!("{message}: {error}"))
}

/// The release a create of `template`'s build at `content_hash` runs, where
/// creates boot the twin they resolve to (`boots_template_twins`,
/// [`substrate::Substrate::boots_template_twins`]): the one
/// `pplx_space_template_release_store::resolved_release_sql` picks, which may
/// be the original or a twin. `None` anywhere else, and when no release of
/// the build qualifies, so the caller keeps the release its tag or digest
/// names.
pub(crate) async fn resolved_create_release(
    executor: impl pplx_space_postgres_pool::Executor<'_>,
    template: &str,
    content_hash: &str,
    boots_template_twins: bool,
) -> Result<Option<uuid::Uuid>, ControllerError> {
    if !boots_template_twins {
        return Ok(None);
    }
    let resolved = pplx_space_template_release_store::resolved_release(
        executor,
        template,
        content_hash,
        pplx_space_execution_catalog::catalog::initial_environment_reference(),
    )
    .await
    .map_err(|err| db_contention_error("failed to resolve the release a create runs", &err))?;
    Ok(resolved.map(|(release, _)| release))
}

/// [`db_contention_error`] for the warm-pool store's errors.
///
/// Used mostly in `substrate::kubernetes::pool`, and in `sandbox::queries`
/// and the admin sandbox list. A `.map_err(…)?` call site could equally call
/// [`substrate::DbContext::db_context`], since
/// `From<SubstrateError> for ControllerError` converts; this function exists
/// for those that cannot (see [`substrate::pool_error`] for why).
///
/// The variant split lives once, on [`substrate::pool_error`]; this only
/// converts. The two are equivalent because
/// `From<SubstrateError> for ControllerError` maps `Failed { message }` to
/// `internal(message)` and `LockContention` to
/// [`ControllerError::lock_contention`] — the same two outcomes
/// [`db_contention_error`] produces.
pub(crate) fn pool_store_error(
    message: &str,
    error: &pplx_space_cluster_pool::PoolError,
) -> ControllerError {
    substrate::pool_error(message, error).into()
}

/// The process switch that lets the admin API's `:drain` start a v2 node
/// drain, which the cluster controller also reads at startup: with it on,
/// the controller starts none of v1's drain writers (its node-drain loop and
/// the drained-node terminator). The drain gates don't read it: they follow
/// the drain a node records.
pub struct DrainV2Switch;

impl DrainV2Switch {
    /// The environment variable that turns the switch on.
    pub const ENV: &'static str = "SPACE_DRAIN_V2_ENABLED";
}

pub(crate) use pplx_space_public_api_http::retry_after_header_value;

pub(crate) fn materialize_owner_error(
    error: crate::federated_identity::MaterializeOwnerError,
) -> ControllerError {
    db_contention_error(error.context(), error.database_error())
}

#[cfg(test)]
mod tests;
