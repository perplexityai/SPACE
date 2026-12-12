//! What the node's installed net-gateway binary can do, learned by running it
//! with `--print-capabilities`.

use std::collections::{BTreeSet, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, SystemTime};

use tokio::io::AsyncReadExt;

/// How long the probe may take, from spawn to exit.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// The most stdout the probe may print; more means it is not the probe.
const PROBE_OUTPUT_LIMIT: u64 = 4096;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CapabilitiesLine {
    capabilities: Vec<String>,
}

/// The capability set in one line of `{"capabilities":[...]}`, with an
/// optional trailing newline. Anything else is not the contract.
pub(crate) fn parse_capabilities_line(stdout: &[u8]) -> Option<BTreeSet<String>> {
    let line = stdout.strip_suffix(b"\n").unwrap_or(stdout);
    if line.is_empty() || line.contains(&b'\n') {
        return None;
    }
    let parsed: CapabilitiesLine = serde_json::from_slice(line).ok()?;
    Some(parsed.capabilities.into_iter().collect())
}

/// Run `program --print-capabilities` with no inherited environment or
/// input, within [`PROBE_TIMEOUT`] and [`PROBE_OUTPUT_LIMIT`]. A missing
/// binary, a non-zero exit, a timeout, oversized or malformed output all
/// mean no capabilities. The child is killed when the probe gives up.
pub(crate) async fn probe_capabilities(program: &Path) -> Option<BTreeSet<String>> {
    let mut child = tokio::process::Command::new(program)
        .arg(pplx_space_net_gateway_client::PRINT_CAPABILITIES_FLAG)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let run = async {
        let mut output = Vec::new();
        (&mut stdout)
            .take(PROBE_OUTPUT_LIMIT + 1)
            .read_to_end(&mut output)
            .await
            .ok()?;
        let status = child.wait().await.ok()?;
        Some((status, output))
    };
    let (status, output) = tokio::time::timeout(PROBE_TIMEOUT, run).await.ok()??;
    if !status.success() || output.len() as u64 > PROBE_OUTPUT_LIMIT {
        return None;
    }
    parse_capabilities_line(&output)
}

/// How often the installed binary is checked for a change.
const RECHECK_INTERVAL: Duration = Duration::from_secs(60);

/// What the node's installed gateway binary supports, shared by the
/// advertiser and the per-sandbox delivery check. A node has one installed
/// binary, so the cache is process-wide.
pub(crate) static INSTALLED_GATEWAY: LazyLock<GatewayCapabilityCache> =
    LazyLock::new(GatewayCapabilityCache::default);

/// The installed binary as of a check: a change means a new build to probe.
#[derive(Clone, Debug, PartialEq, Eq)]
struct BinaryIdentity {
    path: PathBuf,
    len: u64,
    modified: Option<SystemTime>,
}

fn binary_identity(program: &Path) -> Option<BinaryIdentity> {
    let path = std::fs::canonicalize(program).ok()?;
    let metadata = std::fs::metadata(&path).ok()?;
    Some(BinaryIdentity {
        len: metadata.len(),
        modified: metadata.modified().ok(),
        path,
    })
}

/// The last probe answer, kept until the installed binary changes, and the
/// sandboxes whose gateways were replaced since then.
#[derive(Default)]
pub(crate) struct GatewayCapabilityCache {
    last: Mutex<Option<(Option<BinaryIdentity>, bool)>>,
    replaced: Mutex<HashSet<String>>,
}

impl GatewayCapabilityCache {
    /// Whether the installed binary, as of the last refresh, enforces egress
    /// forward rules. False before the first refresh.
    pub(crate) fn installed_supports_forward_rules(&self) -> bool {
        self.last
            .lock()
            .ok()
            .and_then(|last| last.as_ref().map(|(_, supports)| *supports))
            .unwrap_or(false)
    }

    /// Claim the one replacement `sandbox_id`'s gateway gets for the installed
    /// binary as of the last refresh. False if it already had it: replacing
    /// again would launch the same binary.
    pub(crate) fn claim_replacement(&self, sandbox_id: &str) -> bool {
        self.replaced
            .lock()
            .is_ok_and(|mut replaced| replaced.insert(sandbox_id.to_owned()))
    }

    /// Give back a claim whose replacement failed, so a later check retries.
    pub(crate) fn release_replacement(&self, sandbox_id: &str) {
        if let Ok(mut replaced) = self.replaced.lock() {
            replaced.remove(sandbox_id);
        }
    }

    /// Re-probe `program` with `probe` only if it changed since the last
    /// refresh, and return whether it enforces egress forward rules. A
    /// missing binary is not probed.
    pub(crate) async fn refresh<F, Fut>(&self, program: &Path, probe: F) -> bool
    where
        F: FnOnce(PathBuf) -> Fut,
        Fut: Future<Output = Option<BTreeSet<String>>>,
    {
        let identity = binary_identity(program);
        if let Ok(last) = self.last.lock()
            && let Some((last_identity, supports)) = last.as_ref()
            && *last_identity == identity
        {
            return *supports;
        }
        let supports = match &identity {
            None => {
                tracing::warn!(program = %program.display(), "net-gateway binary is missing; advertising no capabilities");
                crate::metrics::reconcile::gateway_capability_probe("failed");
                false
            }
            Some(_) => match probe(program.to_path_buf()).await {
                Some(capabilities) => {
                    let supports = capabilities
                        .contains(pplx_space_net_gateway_client::EGRESS_FORWARD_RULES_CAPABILITY);
                    crate::metrics::reconcile::gateway_capability_probe(if supports {
                        "supported"
                    } else {
                        "unsupported"
                    });
                    supports
                }
                None => {
                    tracing::warn!(program = %program.display(), "net-gateway capability probe failed; advertising no capabilities");
                    crate::metrics::reconcile::gateway_capability_probe("failed");
                    false
                }
            },
        };
        if let Ok(mut last) = self.last.lock() {
            *last = Some((identity, supports));
        }
        // A new build may be worth one more replacement per sandbox.
        if let Ok(mut replaced) = self.replaced.lock() {
            replaced.clear();
        }
        supports
    }
}

/// Refresh `cache` and publish the answer as the egress-forward-rules health
/// service.
pub(crate) async fn advertise<F, Fut>(
    cache: &GatewayCapabilityCache,
    program: &Path,
    probe: F,
    reporter: &tonic_health::server::HealthReporter,
) -> bool
where
    F: FnOnce(PathBuf) -> Fut,
    Fut: Future<Output = Option<BTreeSet<String>>>,
{
    let supports = cache.refresh(program, probe).await;
    reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_HEALTH_SERVICE,
            if supports {
                tonic_health::ServingStatus::Serving
            } else {
                tonic_health::ServingStatus::NotServing
            },
        )
        .await;
    supports
}

/// Probe the installed gateway at startup and whenever it changes, checking
/// every [`RECHECK_INTERVAL`], until `shutdown` fires.
pub(crate) async fn run_advertiser(
    reporter: tonic_health::server::HealthReporter,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let program = Path::new(pplx_space_host_layout::paths::NET_GATEWAY_SVC_BIN);
    loop {
        advertise(
            &INSTALLED_GATEWAY,
            program,
            |path| async move { probe_capabilities(&path).await },
            &reporter,
        )
        .await;
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(RECHECK_INTERVAL) => {}
        }
    }
}

/// Why a policy with forward rules was not delivered to a sandbox.
pub(crate) const FORWARD_RULES_UNSUPPORTED: &str =
    "the sandbox's net-gateway cannot enforce egress forward rules";

/// Whether a policy may reach one sandbox's gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ForwardRulesGate {
    Deliver,
    /// The gateway cannot enforce the policy's forward rules, so the policy
    /// must not reach it.
    Unsupported,
}

/// Decide whether a policy may reach a sandbox's gateway. A rule-free policy
/// always may, without asking anything. A policy with forward rules needs a
/// running gateway that says it enforces them. A gateway that says it does
/// not, while the installed binary does, is replaced once and the
/// replacement asked; there is never a second replacement. A gateway that
/// does not answer is not replaced.
pub(crate) async fn gate_forward_rules<I, R, RFut, P, PFut>(
    has_rules: bool,
    installed_supports: I,
    running_supports: R,
    replace: P,
) -> ForwardRulesGate
where
    I: FnOnce() -> bool,
    R: Fn() -> RFut,
    RFut: Future<Output = Option<bool>>,
    P: FnOnce() -> PFut,
    PFut: Future<Output = bool>,
{
    if !has_rules {
        return ForwardRulesGate::Deliver;
    }
    match running_supports().await {
        Some(true) => return ForwardRulesGate::Deliver,
        None => return ForwardRulesGate::Unsupported,
        Some(false) => {}
    }
    if installed_supports() && replace().await && running_supports().await == Some(true) {
        return ForwardRulesGate::Deliver;
    }
    ForwardRulesGate::Unsupported
}

#[cfg(test)]
mod tests;
