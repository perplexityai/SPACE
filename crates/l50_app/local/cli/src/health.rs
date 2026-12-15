use super::inventory_table;
use pplx_space_local_client::proto::{
    Sandbox, SandboxHealth,
    host_component::{Kind, Status},
};
use std::fmt::Write as _;

pub(super) fn label(s: &Sandbox) -> &'static str {
    match s.health.and_then(|raw| SandboxHealth::try_from(raw).ok()) {
        Some(SandboxHealth::NotApplicable) => "-",
        Some(SandboxHealth::Initializing) => "initializing",
        Some(SandboxHealth::Healthy) => "healthy",
        Some(SandboxHealth::Degraded) => "degraded",
        _ => "unknown",
    }
}

pub(super) fn detail(s: &Sandbox) -> String {
    let mut out = format!("health: {}\n", label(s));
    match &s.host_components {
        None => out.push_str("host components: unknown (snapshot unavailable)\n"),
        Some(snapshot) if snapshot.components.is_empty() => {
            out.push_str("host components: none reported\n")
        }
        Some(snapshot) => {
            let mut table = inventory_table(["COMPONENT", "STATUS", "HOST_PID"]);
            for c in &snapshot.components {
                let name = match c.kind() {
                    Kind::Worker => "worker",
                    Kind::Libkrun => "libkrun",
                    Kind::NetGateway => "net-gateway",
                    Kind::Unspecified => "unknown",
                };
                let status = match c.status() {
                    Status::Running => "running",
                    Status::Ready => "ready",
                    Status::Initializing => "initializing",
                    Status::Restarting => "restarting",
                    Status::NotConfigured => "not configured",
                    Status::Unspecified => "unknown",
                };
                let pid = c.host_pid.map_or_else(|| "-".into(), |p| p.to_string());
                table.add_row([name, status, &pid]);
            }
            writeln!(&mut out, "{table}").expect("writing to String");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_legacy_fields_and_unrecognized_enums_do_not_imply_healthy() {
        for health in [None, Some(791)] {
            let legacy = Sandbox {
                health,
                ..Default::default()
            };
            assert_eq!(label(&legacy), "unknown");
            assert!(detail(&legacy).contains("snapshot unavailable"));
        }
    }
}
