//! Host supervision evidence only. Never use a diagnostic observation to grant
//! a lease, change lifecycle, or signal a PID.
use crate::{LocalRuntime, grace::Attached, proto};
use pplx_space_public_api::SandboxLifecycleState as Lifecycle;
use proto::{
    SandboxHealth as Health,
    host_component::{Kind, Status},
};
use std::{io, num::NonZeroU32};
use tokio::io::{AsyncRead, AsyncReadExt};

/// Private v2 lease frame: one tag + a big-endian, nonzero PID only for Ready.
/// New connections replay the current value; this is not an event history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Gateway {
    NotConfigured,
    Initializing,
    Restarting,
    Ready(NonZeroU32),
}

impl Gateway {
    pub(super) fn frame(self) -> [u8; 5] {
        let (tag, pid) = match self {
            Self::NotConfigured => (0, 0),
            Self::Initializing => (1, 0),
            Self::Restarting => (2, 0),
            Self::Ready(pid) => (3, pid.get()),
        };
        let [a, b, c, d] = pid.to_be_bytes();
        [tag, a, b, c, d]
    }

    pub(super) async fn read(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Self> {
        let tag = reader.read_u8().await?;
        let pid = NonZeroU32::new(reader.read_u32().await?);
        match (tag, pid) {
            (0, None) => Ok(Self::NotConfigured),
            (1, None) => Ok(Self::Initializing),
            (2, None) => Ok(Self::Restarting),
            (3, Some(pid)) => Ok(Self::Ready(pid)),
            _ => Err(io::ErrorKind::InvalidData.into()),
        }
    }
}

/// List and Get derive the aggregate from identical evidence. Only Get returns
/// the diagnostic rows; neither path sends a guest or gateway RPC.
pub(super) fn observe(
    view: &mut proto::Sandbox,
    lifecycle: &Lifecycle,
    runtime: Option<LocalRuntime>,
    worker: Option<&Attached>,
    detail: bool,
) {
    let nonresident = match lifecycle {
        Lifecycle::Creating | Lifecycle::Starting => Some(Health::Initializing),
        Lifecycle::Running => None,
        state if state.as_str() == "ready" && worker.is_some() => None,
        // A ready exec-on-demand workspace does not require a resident worker.
        state if matches!(state.as_str(), "ready" | "created") => Some(Health::NotApplicable),
        Lifecycle::Stopping
        | Lifecycle::Stopped
        | Lifecycle::Failed
        | Lifecycle::Deleting
        | Lifecycle::Deleted => Some(Health::NotApplicable),
        _ => Some(Health::Unspecified),
    };
    if let Some(health) = nonresident {
        view.health = Some(health.into());
        view.host_components =
            (detail && health == Health::NotApplicable).then(proto::HostComponentSnapshot::default);
        return;
    }
    let mut rows = Vec::new();
    let mut row = |kind: Kind, status: Status, host_pid| {
        if detail {
            rows.push(proto::HostComponent {
                kind: kind.into(),
                status: status.into(),
                host_pid,
            });
        }
    };
    let health = {
        let worker_pid = worker.and_then(|w| w.peer.host_pid());
        let live = |pid: Option<u32>| {
            if pid.is_some() {
                Status::Running
            } else {
                Status::Unspecified
            }
        };
        row(Kind::Worker, live(worker_pid), worker_pid);
        let gateway = worker.and_then(|w| *w.gateway.borrow());
        match runtime {
            Some(LocalRuntime::Seatbelt)
                if worker_pid.is_some() && gateway == Some(Gateway::NotConfigured) =>
            {
                Health::Healthy
            }
            Some(LocalRuntime::Libkrun) => {
                row(
                    Kind::Libkrun,
                    live(view.host_runtime_pid),
                    view.host_runtime_pid,
                );
                let (state, pid) = match gateway {
                    Some(Gateway::NotConfigured) => (Status::NotConfigured, None),
                    Some(Gateway::Initializing) => (Status::Initializing, None),
                    Some(Gateway::Restarting) => (Status::Restarting, None),
                    Some(Gateway::Ready(pid))
                        if worker.is_some_and(|w| w.peer.gateway_child(pid.get())) =>
                    {
                        (Status::Ready, Some(pid.get()))
                    }
                    _ => (Status::Unspecified, None),
                };
                row(Kind::NetGateway, state, pid);
                match state {
                    Status::Restarting => Health::Degraded,
                    Status::Initializing => Health::Initializing,
                    Status::Ready | Status::NotConfigured
                        if worker_pid.is_some() && view.host_runtime_pid.is_some() =>
                    {
                        Health::Healthy
                    }
                    _ => Health::Unspecified,
                }
            }
            _ => Health::Unspecified,
        }
    };
    view.health = Some(health.into());
    view.host_components = detail.then_some(proto::HostComponentSnapshot { components: rows });
}
