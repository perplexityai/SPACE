use axum::{
    Router,
    extract::DefaultBodyLimit,
    handler::Handler,
    middleware,
    routing::{MethodFilter, MethodRouter, on},
};
use pplx_space_public_api::routes::{self as native, NativeHttpMethod, NativeOperation};
use std::collections::BTreeMap;

use super::AppState;
use crate::middleware::auth::{owner_not_required, require_native_auth};

mod credential_references;
pub(in crate::routes) mod cursors;
pub mod error;
mod files;
mod fork;
pub(crate) mod hidden_operations;
pub(crate) use files::access::{
    FileAccessAuthorization, FileAccessCall, FileAccessDecision, FileAccessGrant, FileAccessStep,
};
pub(crate) mod guest_config;
pub(crate) mod network_policy;
mod operations;
mod owner_scope;
mod ports;
mod processes;
pub(crate) mod sandboxes;
pub(crate) mod sessions;
pub(crate) mod snapshots;
mod templates;
mod timeout;
mod volume_mounts;
pub(crate) mod volumes;

fn method_filter(method: NativeHttpMethod) -> MethodFilter {
    match method {
        NativeHttpMethod::Delete => MethodFilter::DELETE,
        NativeHttpMethod::Get => MethodFilter::GET.or(MethodFilter::HEAD),
        NativeHttpMethod::Patch => MethodFilter::PATCH,
        NativeHttpMethod::Post => MethodFilter::POST,
        NativeHttpMethod::Put => MethodFilter::PUT,
    }
}

pub(crate) fn validate_public_cursor_secret() -> Result<(), cursors::PublicCursorConfigError> {
    cursors::validate_public_cursor_secret()
}

fn mount<H, T>(operation: NativeOperation, handler: H) -> (NativeOperation, MethodRouter<AppState>)
where
    H: Handler<T, AppState>,
    T: 'static,
{
    (operation, on(method_filter(operation.method()), handler))
}

/// [`mount`] with a request body limit other than the framework's 2 MiB
/// default, for an operation whose documented payload is larger.
fn mount_with_body_limit<H, T>(
    operation: NativeOperation,
    handler: H,
    limit_bytes: usize,
) -> (NativeOperation, MethodRouter<AppState>)
where
    H: Handler<T, AppState>,
    T: 'static,
{
    let (operation, router) = mount(operation, handler);
    (operation, router.layer(DefaultBodyLimit::max(limit_bytes)))
}

/// Every native control-plane operation and the handler that serves it.
///
/// [`v1_router`] mounts exactly this table, so `every_control_plane_operation_is_mounted`
/// can assert manifest-to-router parity against it. Custom `:action` operations
/// share one mount with their siblings: they declare a common runtime path, the
/// first entry for a `(path, method)` pair installs the handler, and the rest are
/// listed so that dropping the entry that happens to be mounted first cannot
/// silently unmount the whole group.
fn mounted_operations() -> Vec<(NativeOperation, MethodRouter<AppState>)> {
    vec![
        mount(
            native::REGISTER_CREDENTIAL_REFERENCE,
            credential_references::register,
        ),
        mount(
            native::DELETE_CREDENTIAL_REFERENCE,
            credential_references::retire,
        ),
        mount(native::LIST_TEMPLATES, templates::list_templates),
        mount(native::GET_TEMPLATE, templates::get_template),
        mount(native::CREATE_SANDBOX, sandboxes::create_sandbox),
        mount(native::CREATE_VOLUME, volumes::create_volume),
        mount(native::GET_VOLUME, volumes::get_volume),
        mount(native::DELETE_VOLUME, volumes::delete_volume),
        mount(native::MOUNT_VOLUME, volume_mounts::mount_volume),
        mount(native::LIST_SANDBOXES, sandboxes::list_sandboxes),
        mount(native::GET_SANDBOX, sandboxes::get_sandbox),
        mount(native::UPDATE_SANDBOX, sandboxes::update_sandbox),
        mount(native::DELETE_SANDBOX, sandboxes::delete_sandbox),
        mount(
            native::START_SANDBOX,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(native::STOP_SANDBOX, sandboxes::apply_custom_sandbox_action),
        mount(
            native::PAUSE_SANDBOX,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(
            native::RESUME_SANDBOX,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(
            native::SUSPEND_SANDBOX,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(
            native::RESTORE_SANDBOX,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(native::WAKE_SANDBOX, sandboxes::apply_custom_sandbox_action),
        mount(native::FORK_SANDBOX, sandboxes::apply_custom_sandbox_action),
        mount(
            native::SET_SANDBOX_TIMEOUT,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(native::KILL_SANDBOX, sandboxes::apply_custom_sandbox_action),
        mount(
            native::CHECKPOINT_SANDBOX,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(
            native::ENABLE_SANDBOX_SNAPSHOTS,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(
            native::DISABLE_SANDBOX_SNAPSHOTS,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(
            native::ROLLBACK_SANDBOX,
            sandboxes::apply_custom_sandbox_action,
        ),
        mount(native::GET_SANDBOX_STATS, sandboxes::get_sandbox_stats),
        mount(
            native::STREAM_SANDBOX_METRICS,
            sandboxes::stream_sandbox_metrics,
        ),
        mount(
            native::GET_SANDBOX_GUEST_CONFIG,
            guest_config::get_sandbox_guest_config,
        ),
        mount(
            native::SET_SANDBOX_PRIVILEGE_ELEVATION,
            guest_config::set_sandbox_privilege_elevation,
        ),
        mount(
            native::SET_SANDBOX_SSH_ACCESS,
            guest_config::set_sandbox_ssh_access,
        ),
        mount(
            native::CREATE_SANDBOX_SSH_SESSION,
            guest_config::create_sandbox_ssh_session,
        ),
        mount(native::RELAY_SANDBOX_SSH, guest_config::relay_sandbox_ssh),
        mount(
            native::GET_SANDBOX_NETWORK_POLICY,
            network_policy::get_sandbox_network_policy,
        ),
        mount(
            native::CREATE_TERMINAL_SESSION,
            sessions::create_terminal_session,
        ),
        mount(
            native::CREATE_PROCESS_SESSION,
            sessions::create_process_session,
        ),
        mount(native::CREATE_COMMAND, sessions::create_command),
        mount(
            native::CREATE_FILE_WATCH_SESSION,
            sessions::create_file_watch_session,
        ),
        mount(native::CREATE_PORT_SESSION, sessions::create_port_session),
        mount(
            native::CREATE_PROTOCOL_SESSION,
            sessions::create_protocol_session,
        ),
        mount(native::LIST_PROCESSES, processes::list_processes),
        mount(native::GET_PROCESS, processes::get_process),
        mount(native::SIGNAL_PROCESS, processes::apply_process_action),
        mount(native::KILL_PROCESS, processes::apply_process_action),
        mount(native::LIST_PORTS, ports::list_ports),
        mount(native::OPEN_PORT, ports::open_port),
        mount(native::CLOSE_PORT, ports::close_port),
        mount(native::LIST_SNAPSHOTS, snapshots::list_snapshots),
        mount(native::GET_SNAPSHOT, snapshots::get_snapshot),
        mount(native::STAT_FILE, files::stat_file),
        mount(native::LIST_FILES, files::list_files),
        mount(native::READ_FILE, files::read_file),
        mount_with_body_limit(
            native::WRITE_FILE,
            files::write_file,
            files::WRITE_FILE_BODY_LIMIT_BYTES,
        ),
        mount_with_body_limit(
            native::WRITE_FILE_BATCH,
            files::write_file_batch,
            files::WRITE_FILE_BATCH_BODY_LIMIT_BYTES,
        ),
        mount(
            native::ENABLE_FILE_CHANGES,
            files::enable_file_change_tracking,
        ),
        mount(
            native::DISABLE_FILE_CHANGES,
            files::disable_file_change_tracking,
        ),
        mount(native::LIST_MODIFIED_FILES, files::modified_files),
        mount(native::CREATE_DIRECTORY, files::mkdir_file),
        mount(native::REMOVE_FILE, files::remove_file),
        mount(native::RENAME_FILE, files::rename_file),
        mount(native::GET_SESSION, sessions::get_session),
        mount(native::REVOKE_SESSION, sessions::revoke_session),
        mount(native::LIST_SESSIONS, sessions::list_sessions),
        mount(
            native::STREAM_SANDBOX_LIFECYCLE_EVENTS,
            operations::stream_sandbox_lifecycle_events,
        ),
        mount(native::GET_OPERATION, operations::get_operation),
        mount(
            native::LIST_OPERATION_EVENTS,
            operations::list_operation_events,
        ),
    ]
}

/// Native operations whose worker calls fail over from a sandbox pod that
/// does not answer: the data plane (files, processes, sessions, ports) and the
/// sandbox reads that query the guest. Lifecycle, policy and control-plane
/// operations keep the default worker behavior; see
/// [`crate::controllers::substrate::native_access`].
fn fails_over_from_silent_pods(operation: NativeOperation) -> bool {
    [
        native::GET_SANDBOX,
        native::GET_SANDBOX_STATS,
        native::STREAM_SANDBOX_METRICS,
        native::CREATE_TERMINAL_SESSION,
        native::CREATE_PROCESS_SESSION,
        native::CREATE_COMMAND,
        native::CREATE_FILE_WATCH_SESSION,
        native::CREATE_PORT_SESSION,
        native::CREATE_PROTOCOL_SESSION,
        native::LIST_PROCESSES,
        native::GET_PROCESS,
        native::SIGNAL_PROCESS,
        native::KILL_PROCESS,
        native::LIST_PORTS,
        native::OPEN_PORT,
        native::CLOSE_PORT,
        native::STAT_FILE,
        native::LIST_FILES,
        native::READ_FILE,
        native::WRITE_FILE,
        native::WRITE_FILE_BATCH,
        native::ENABLE_FILE_CHANGES,
        native::DISABLE_FILE_CHANGES,
        native::LIST_MODIFIED_FILES,
        native::CREATE_DIRECTORY,
        native::REMOVE_FILE,
        native::RENAME_FILE,
    ]
    .iter()
    .any(|candidate| {
        candidate.relative_runtime_path() == operation.relative_runtime_path()
            && candidate.method() == operation.method()
    })
}

async fn native_data_plane(
    request: axum::extract::Request,
    next: middleware::Next,
) -> axum::response::Response {
    crate::controllers::substrate::native_access::scope(next.run(request)).await
}

pub fn v1_router(state: AppState) -> Router<AppState> {
    let mut operations = mounted_operations();
    if state.volume_store.is_none() {
        operations.retain(|(operation, _)| {
            !matches!(
                *operation,
                native::CREATE_VOLUME | native::GET_VOLUME | native::DELETE_VOLUME
            )
        });
    }
    // The mount call needs the volume store and its admission. Where one is
    // absent the route is not mounted: a route that only refused in its
    // handler would first check the sandbox it names, and so tell an unknown
    // sandbox from a known one.
    if state.volume_store.is_none() || state.volume_mounts.is_none() {
        operations.retain(|(operation, _)| !matches!(*operation, native::MOUNT_VOLUME));
    }
    native_router(state, operations)
}

/// The `files:*` operations with [`files::access::decide`] in place of their
/// handlers, nested at `/v1` like the public router: the native file access
/// RPCs run a request's headers through it, so the request meets exactly the
/// credentials, owner scope and error envelope its public route applies.
pub fn native_file_access_router(state: AppState) -> Router {
    let operations: Vec<(NativeOperation, MethodRouter<AppState>)> =
        pplx_space_native_files::FileOperation::ALL
            .iter()
            .map(|operation| mount(operation.route(), files::access::decide))
            .collect();
    Router::new()
        .nest("/v1", native_router(state.clone(), operations))
        .with_state(state)
}

/// `operations` behind every layer a Native operation runs behind.
fn native_router(
    state: AppState,
    operations: Vec<(NativeOperation, MethodRouter<AppState>)>,
) -> Router<AppState> {
    // Each `(path, method)` mount: the operation whose entry installed the
    // handler, the handler, and every operation the mount serves, which
    // includes that one and its `:action` siblings.
    let mut mounts: Vec<(
        NativeOperation,
        MethodRouter<AppState>,
        Vec<NativeOperation>,
    )> = Vec::new();
    for (operation, method_router) in operations {
        let mount = (operation.relative_runtime_path(), operation.method());
        match mounts
            .iter_mut()
            .find(|(first, _, _)| (first.relative_runtime_path(), first.method()) == mount)
        {
            Some((_, _, operations)) => operations.push(operation),
            None => mounts.push((operation, method_router, vec![operation])),
        }
    }
    let gates = hidden_operations::route_gates(
        &mounts
            .iter()
            .map(|(_, _, operations)| operations.as_slice())
            .collect::<Vec<_>>(),
    );
    let mut router = Router::new();
    let mut gated_paths = BTreeMap::<_, Vec<_>>::new();
    for ((operation, method_router, _), gate) in mounts.into_iter().zip(gates) {
        let method_router = if fails_over_from_silent_pods(operation) {
            method_router.layer(middleware::from_fn(native_data_plane))
        } else {
            method_router
        };
        // Owner scoping runs per mount rather than router-wide so that the
        // hidden-operation gate can run outside it: a hidden route answers as
        // an unmounted one, whatever sandbox it names.
        let path = operation.relative_runtime_path();
        let authorize = middleware::from_fn_with_state(state.clone(), owner_scope::authorize);
        // A volume lookup on the 405 fallback can disclose existence or
        // replace the method error with a storage failure. GET also serves HEAD.
        let method_router = if path == native::GET_VOLUME.relative_runtime_path() {
            method_router.route_layer(authorize)
        } else {
            method_router.layer(authorize)
        };
        if let Some(hidden) = gate {
            gated_paths
                .entry(path)
                .or_default()
                .push((hidden, method_router.with_state(state.clone())));
        } else {
            router = router.route(path, method_router);
        }
    }
    for (path, methods) in gated_paths {
        router = router.route(path, hidden_operations::gated_methods(methods));
    }
    router
        .fallback(error::public_route_not_found)
        // Inside auth, so it runs only once a credential is admitted.
        .layer(middleware::from_fn_with_state(
            crate::middleware::tenant::NATIVE,
            pplx_space_tenant_http::resolve_tenant,
        ))
        .layer(middleware::from_fn_with_state(state, require_native_auth))
        .layer(middleware::from_fn(error::normalize_public_error_response))
        .layer(middleware::from_fn(
            pplx_space_public_api_http::with_public_request_id,
        ))
}

/// `method_router` behind the same credentials and error envelope as
/// [`v1_router`], for a document that is not itself a `/v1` operation. It
/// reads no tenant data, so it needs no effective owner: a service credential
/// that resolves no actor may fetch it too.
pub(crate) fn with_native_auth(
    state: AppState,
    method_router: MethodRouter<AppState>,
) -> MethodRouter<AppState> {
    method_router
        .layer(middleware::from_fn_with_state(state, require_native_auth))
        .layer(middleware::from_fn(owner_not_required))
        .layer(middleware::from_fn(error::normalize_public_error_response))
        .layer(middleware::from_fn(
            pplx_space_public_api_http::with_public_request_id,
        ))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "native_data_plane_tests.rs"]
mod native_data_plane_tests;

#[cfg(test)]
#[path = "body_validation_tests.rs"]
mod body_validation_tests;
