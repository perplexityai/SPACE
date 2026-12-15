//! The configured adapters on one local endpoint. A failed probe never selects another adapter.
use crate::{libkrun, proto, worker};
use std::{
    fmt,
    path::{Path, PathBuf},
    str::FromStr,
};
use tonic::Status;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalRuntime {
    Seatbelt,
    Libkrun,
}

impl LocalRuntime {
    pub(crate) fn supports_on_demand(self) -> bool {
        matches!(self, Self::Seatbelt)
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Seatbelt => worker::RUNTIME,
            Self::Libkrun => libkrun::RUNTIME,
        }
    }
    pub(crate) fn template(self) -> &'static str {
        match self {
            Self::Seatbelt => worker::TEMPLATE,
            Self::Libkrun => libkrun::TEMPLATE,
        }
    }
    fn isolation_class(self) -> &'static str {
        match self {
            Self::Seatbelt => "host_process",
            Self::Libkrun => "hardware_vm",
        }
    }
}

impl fmt::Display for LocalRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("unknown local runtime '{0}'; expected seatbelt or libkrun")]
pub struct UnknownLocalRuntime(String);

impl FromStr for LocalRuntime {
    type Err = UnknownLocalRuntime;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            worker::RUNTIME => Ok(Self::Seatbelt),
            libkrun::RUNTIME => Ok(Self::Libkrun),
            _ => Err(UnknownLocalRuntime(value.into())),
        }
    }
}

pub(crate) struct Runtimes {
    entries: Vec<(LocalRuntime, proto::Runtime)>,
    bundle: Option<PathBuf>,
}

impl Runtimes {
    pub(crate) async fn discover(
        mut enabled: Vec<LocalRuntime>,
        bundle: Option<PathBuf>,
        state_dir: &Path,
    ) -> Result<Self, Status> {
        let installed = if bundle.is_none()
            && cfg!(all(target_os = "macos", target_arch = "aarch64"))
            && (enabled.is_empty() || enabled.contains(&LocalRuntime::Libkrun))
        {
            installed_bundle(state_dir).await?
        } else {
            None
        };
        if enabled.is_empty() {
            // An explicit development bundle keeps its legacy VM-only default.
            enabled.push(if bundle.is_some() {
                LocalRuntime::Libkrun
            } else {
                LocalRuntime::Seatbelt
            });
            if installed.is_some() {
                enabled.push(LocalRuntime::Libkrun);
            }
        }
        let bundle = bundle.or(installed);
        if enabled.contains(&LocalRuntime::Libkrun) != bundle.is_some() {
            return Err(Status::invalid_argument(
                "libkrun requires an installed bundle in the deployment's libkrun directory or an explicit --libkrun-bundle; do not supply a bundle if libkrun is disabled",
            ));
        }
        let mut entries = Vec::new();
        for runtime in enabled {
            if entries.iter().any(|(r, _)| *r == runtime) {
                return Err(Status::invalid_argument(format!(
                    "duplicate runtime: {runtime}"
                )));
            }
            let probe = match runtime {
                LocalRuntime::Seatbelt => worker::probe(&state_dir.join("probe")).await,
                LocalRuntime::Libkrun => {
                    libkrun::probe(
                        bundle
                            .as_deref()
                            .ok_or_else(|| Status::invalid_argument("missing libkrun bundle"))?,
                    )
                    .await
                }
            };
            let (status, reason, capabilities) = match probe {
                Ok(()) => (
                    proto::RuntimeStatus::Ready,
                    String::new(),
                    [
                        "create",
                        "delete",
                        "start",
                        "stop",
                        "exec",
                        "prepare_only",
                        "connect_exec",
                    ]
                    .map(str::to_owned)
                    .to_vec(),
                ),
                Err(e) => (proto::RuntimeStatus::Unavailable, e.to_string(), vec![]),
            };
            let mut capabilities = capabilities;
            if runtime == LocalRuntime::Libkrun
                && let Some(dir) = &bundle
                && (tokio::fs::try_exists(dir.join("guest-nic-dgram-v1"))
                    .await
                    .map_err(crate::manager::io_error)?
                    || tokio::fs::try_exists(dir.join("space-netgtw-svc"))
                        .await
                        .map_err(crate::manager::io_error)?)
            {
                capabilities.push("sandbox_network_policy".into());
            }
            // Mode negotiation is independent of probe health: retries must
            // keep their original create fingerprint even during an outage.
            if runtime.supports_on_demand() {
                capabilities.push("exec_on_demand".into());
            }
            entries.push((
                runtime,
                proto::Runtime {
                    templates: vec![runtime.template().into()],
                    runtime: runtime.to_string(),
                    isolation_class: runtime.isolation_class().into(),
                    status: status.into(),
                    reason,
                    capabilities,
                },
            ));
        }
        Ok(Self { entries, bundle })
    }
    pub(crate) fn inventory(&self) -> Vec<proto::Runtime> {
        self.entries.iter().map(|(_, r)| r.clone()).collect()
    }
    pub(crate) fn select(&self, requested: &str, template: &str) -> Result<LocalRuntime, Status> {
        let runtime = if requested.is_empty() {
            self.entries
                .iter()
                .find(|(r, _)| r.template() == template)
                .ok_or_else(|| {
                    Status::invalid_argument("no enabled local runtime provides this template")
                })?
                .0
        } else {
            requested
                .parse()
                .map_err(|e: UnknownLocalRuntime| Status::invalid_argument(e.to_string()))?
        };
        if !self.entries.iter().any(|(r, _)| *r == runtime) {
            return Err(Status::failed_precondition(format!(
                "{runtime} is not enabled on this controller"
            )));
        }
        if template != runtime.template() {
            return Err(Status::invalid_argument(format!(
                "{runtime} requires template {}",
                runtime.template()
            )));
        }
        Ok(runtime)
    }
    pub(crate) fn ready(&self, runtime: LocalRuntime) -> Result<(), Status> {
        match self.entries.iter().find(|(r, _)| *r == runtime) {
            Some((_, report)) if report.status() == proto::RuntimeStatus::Ready => Ok(()),
            Some((_, report)) => Err(Status::failed_precondition(format!(
                "{runtime} unavailable: {}",
                report.reason
            ))),
            None => Err(Status::failed_precondition(format!(
                "{runtime} is not enabled"
            ))),
        }
    }
    pub(crate) fn has_packet_gateway(&self) -> bool {
        self.entries
            .iter()
            .any(|(_, r)| r.capabilities.iter().any(|c| c == "sandbox_network_policy"))
    }
    pub(crate) fn bundle(&self) -> Result<&Path, Status> {
        self.bundle
            .as_deref()
            .ok_or_else(|| Status::failed_precondition("missing libkrun bundle"))
    }
}

/// This is a fixed child of the already validated private deployment directory.
/// Never search the calling shell's working directory or PATH for executables.
async fn installed_bundle(state: &Path) -> Result<Option<PathBuf>, Status> {
    use std::os::unix::fs::MetadataExt;
    let path = state.join("libkrun");
    match tokio::fs::symlink_metadata(&path).await {
        Ok(meta)
            if meta.is_dir()
                && meta.uid() == nix::unistd::geteuid().as_raw()
                && meta.mode() & 0o022 == 0 =>
        {
            Ok(Some(path))
        }
        Ok(_) => Err(Status::failed_precondition(
            "installed libkrun bundle must be a real user-owned directory, not writable by group or others",
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Status::unavailable(format!(
            "cannot inspect installed libkrun bundle: {e}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[tokio::test]
    async fn discovery_distinguishes_missing_installed_and_untrusted_bundles() {
        let state = tempfile::tempdir().unwrap();
        let path = state.path().join("libkrun");
        assert_eq!(installed_bundle(state.path()).await.unwrap(), None);
        symlink(state.path(), &path).unwrap();
        assert_eq!(
            installed_bundle(state.path()).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert_eq!(
            installed_bundle(state.path()).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(installed_bundle(state.path()).await.unwrap(), Some(path));
    }
}
