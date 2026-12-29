use super::*;

mod admin;
mod core;
mod diagnostics;
mod guest_update;
mod lifecycle;

pub(super) async fn dispatch(
    command: Commands,
    client: &mut pplx_space_sbx_mgr_client::SandboxManagerGrpcClient,
) {
    match command {
        Commands::GuestVsock { .. } => unreachable!("handled before connecting to sandbox-manager"),
        Commands::GuestUpdate { .. } | Commands::GuestRestart { .. } => {
            guest_update::handle(command, client).await
        }
        Commands::Create { .. }
        | Commands::Start { .. }
        | Commands::Stop { .. }
        | Commands::Delete { .. }
        | Commands::List
        | Commands::Stats { .. }
        | Commands::Health { .. }
        | Commands::DiskUsage { .. }
        | Commands::Exec { .. }
        | Commands::Update { .. } => core::handle(command, client).await,
        Commands::TemplateSetAutoLifecycle { .. }
        | Commands::NetworkPolicy { .. }
        | Commands::NetworkState { .. }
        | Commands::NetworkDebug { .. }
        | Commands::CycleNetGateway { .. } => admin::handle(command, client).await,
        Commands::Pause { .. }
        | Commands::Resume { .. }
        | Commands::Suspend { .. }
        | Commands::Wake { .. }
        | Commands::Kill { .. }
        | Commands::Checkpoint { .. }
        | Commands::Restore { .. }
        | Commands::EnableSnapshots { .. }
        | Commands::DisableSnapshots { .. }
        | Commands::Snapshots { .. } => lifecycle::handle(command, client).await,
        Commands::Doctor { .. } | Commands::Rollback { .. } | Commands::Snapshot { .. } => {
            diagnostics::handle(command, client).await
        }
    }
}
