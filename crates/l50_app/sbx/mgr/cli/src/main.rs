use clap::{Args, Parser};
use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleBreakSource,
    AutoLifecyclePolicy, AutoLifecycleStageChain, AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
};
use pplx_space_common_cli::{exit_error, exit_message, unwrap_or_exit};
use pplx_space_durations::SimpleDuration;
use pplx_space_guest_process::GuestUserName;
use pplx_space_policy_authority::PolicyAuthority;
use pplx_space_sandbox_model::ids::sandbox_label_or_id as sandbox_label;
use pplx_space_sandbox_model::{SandboxId, SandboxSelector};
use prost_types::Timestamp;
use std::collections::BTreeMap;

use pplx_space_net_common::proto::{
    EgressDefaultAction as NetworkPolicyAction, NetworkPolicyV1 as NetworkPolicyProto,
    NetworkPolicyVersion,
};
use pplx_space_node_api_client::proto::GetControllerStateRequest;
use pplx_space_sbx_mgr_client::proto::{
    BootMode, CreateRequest, CreateSnapshotRequest, CycleNetGatewayRequest, DeleteRequest,
    DeleteSnapshotsRequest, DisableSnapshotsRequest, EnableSnapshotsRequest, GetDiskUsageRequest,
    GetNetworkPolicyRequest, GetSandboxHealthRequest, KillRequest, ListSnapshotsRequest,
    PauseRequest, ResumeRequest, RollbackRequest, SandboxInfo, SandboxListElement,
    SetAutoLifecyclePolicyRequest, SetNetworkPolicyRequest, SnapshotType,
    SpacedStartProcessRequest, StartRequest, StateRequest, StatsRequest, StopRequest,
    SuspendRequest, SuspendSnapshotFormat, UpdateRequest, WakeRequest,
};

const FACET_NETWORK_POLICY: &str = "network-policies";
const FACET_SANDBOX_DESIRED_STATE: &str = "sandbox-desired-state";

mod args;
mod dispatch;
mod guest_vsock;
mod helpers;

use args::*;
use helpers::*;

#[tokio::main]
async fn main() {
    pplx_space_common_cli::init_logging("space-sbxmgr");
    let cli = Cli::parse();

    if let Commands::GuestVsock { sandbox_id, port } = cli.command {
        guest_vsock::relay(sandbox_id, port)
            .await
            .unwrap_or_else(|error| exit_error(error));
        // A pending read of stdin must not keep this alive.
        std::process::exit(0);
    }

    let mut client = if matches!(
        cli.command,
        Commands::Delete {
            discard_retained_filesystem: true,
            ..
        }
    ) {
        // Pin `State` and `Delete` to one non-reconnecting socket so a server
        // swap between calls fails closed instead of redialing an older daemon
        // that ignores `discard_retained_filesystem_reason`.
        pplx_space_sbx_mgr_client::connect_single_connection().await
    } else {
        pplx_space_sbx_mgr_client::connect().await
    }
    .unwrap_or_else(|e| {
        exit_error(format!(
            "cannot connect to sbx-manager: {e}\nIs space-sbx-manager running?"
        ));
    });

    dispatch::dispatch(cli.command, &mut client).await;
}
