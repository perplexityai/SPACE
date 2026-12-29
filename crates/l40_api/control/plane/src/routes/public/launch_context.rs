//! `GET /v1/sandboxes/{sandbox_id}/launch-context`: what a command starts
//! with in the sandbox, as its guest reports it.

use axum::{
    Extension, Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use pplx_space_durations::format_simple_duration;
use pplx_space_native_files::parse_guest_user;
use pplx_space_public_api::SandboxLaunchContext;
use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};
use pplx_space_sbx_mgr_client::{operations::DiscoverResponse, platform::GuestOs};
use serde::Deserialize;

use crate::{
    metrics::sandbox::api::SandboxApiMetricIdentity, middleware::auth::AuthOrg, routes::AppState,
};

use super::{
    error::PublicApiError,
    owner_scope::{AuthorizedSandbox, authorized_sandbox},
    processes::controller_error,
    sandboxes::parse_public_sandbox_id,
};

#[derive(Debug, Deserialize)]
pub struct LaunchContextQuery {
    /// Guest user to describe. Defaults to the sandbox's configured user.
    user: Option<String>,
}

pub async fn get_sandbox_launch_context(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    authorized: Option<Extension<AuthorizedSandbox>>,
    Path(sandbox_id): Path<String>,
    Query(query): Query<LaunchContextQuery>,
) -> Result<Json<SandboxLaunchContext>, PublicApiError> {
    let user = parse_guest_user(query.user)?;
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    let sandbox = authorized_sandbox(authorized, &state.pool, org.id, sandbox_id).await?;
    let discovered = state
        .sandbox_controller
        .spaced_discover(
            &state.pool,
            &sandbox,
            SandboxApiMetricIdentity::native("launch_context"),
            sandbox.id,
            user,
        )
        .await
        .map_err(|error| {
            // A node or sandbox runtime that predates the call has no such
            // method. That is the sandbox's age, not a server fault.
            if error.status() == StatusCode::NOT_IMPLEMENTED {
                PublicApiError::failed_precondition(
                    "this sandbox's runtime does not report a launch context",
                )
            } else {
                controller_error(error)
            }
        })?;
    launch_context(discovered).map(Json)
}

fn launch_context(discovered: DiscoverResponse) -> Result<SandboxLaunchContext, PublicApiError> {
    let os = discovered
        .platform
        .and_then(|platform| GuestOs::try_from(platform.os).ok());
    let os = match os {
        Some(GuestOs::Linux) => "linux",
        Some(GuestOs::Windows) => "windows",
        Some(GuestOs::Unspecified) | None => {
            tracing::warn!("sandbox runtime reported a launch context without its platform");
            return Err(PublicApiError::internal()
                .with_classification(ResponseOrigin::Node, ResponseKind::BackendStatus));
        }
    };
    let output_retention = discovered
        .output_retention
        .and_then(|retention| std::time::Duration::try_from(retention).ok())
        .map(format_simple_duration);
    Ok(SandboxLaunchContext {
        os: os.to_string(),
        architecture: discovered.architecture,
        home_directory: discovered.home_directory,
        working_directory: discovered.default_working_directory,
        login_shell: discovered.login_shell,
        output_retention,
    })
}

#[cfg(test)]
mod tests;
