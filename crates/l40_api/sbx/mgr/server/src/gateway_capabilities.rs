//! What the node's installed net-gateway binary can do, learned by running it
//! with `--print-capabilities`.

use std::collections::{BTreeSet, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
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

pub(crate) fn gateway_program() -> &'static Path {
    Path::new(pplx_space_host_layout::paths::NET_GATEWAY_SVC_BIN)
}

/// The installed binary as of a check: a change means a new build to probe.
#[derive(Clone, Debug, PartialEq, Eq)]
struct BinaryIdentity {
    path: PathBuf,
    len: u64,
    modified: Option<SystemTime>,
}

async fn binary_identity(program: &Path) -> Option<BinaryIdentity> {
    let path = tokio::fs::canonicalize(program).await.ok()?;
    let metadata = tokio::fs::metadata(&path).await.ok()?;
    Some(BinaryIdentity {
        len: metadata.len(),
        modified: metadata.modified().ok(),
        path,
    })
}

/// The last probe answer, kept until the installed binary changes, and the
/// sandboxes whose gateways were replaced since then. One lock covers both, so
/// a claim always belongs to the binary whose answer qualified it.
#[derive(Default)]
pub(crate) struct GatewayCapabilityCache {
    state: Mutex<CacheState>,
}

#[derive(Default)]
struct CacheState {
    last: Option<Probed>,
    /// Advances whenever the installed binary changes.
    generation: u64,
    /// The sandboxes whose gateways were replaced for this generation.
    replaced: HashSet<String>,
}

/// The installed binary as of the last refresh and its answer. `None` means
/// the binary was missing or gave no answer, and the next refresh asks again.
struct Probed {
    identity: Option<BinaryIdentity>,
    supports: Option<bool>,
}

impl CacheState {
    fn supports(&self, installed: &BinaryIdentity) -> bool {
        self.last.as_ref().is_some_and(|probed| {
            probed.identity.as_ref() == Some(installed) && probed.supports == Some(true)
        })
    }
}

impl GatewayCapabilityCache {
    /// A cached positive answer can outlive a rollback until the next probe.
    /// Check the binary a stopped gateway would actually launch.
    pub(crate) async fn installed_supports_forward_rules(&self, program: &Path) -> bool {
        let Some(installed) = binary_identity(program).await else {
            return false;
        };
        self.state
            .lock()
            .is_ok_and(|state| state.supports(&installed))
    }

    /// Cheap prefilter only. The replacement claim checks the identity again.
    pub(crate) fn last_probe_supports_forward_rules(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            state
                .last
                .as_ref()
                .is_some_and(|probed| probed.supports == Some(true))
        })
    }

    /// Claim the one replacement `sandbox_id`'s gateway gets for the binary
    /// `program` resolves to, returning that binary's generation. `None`
    /// unless the last refresh probed that same binary and it enforces egress
    /// forward rules, or if the sandbox already had its replacement: replacing
    /// again would launch the same binary.
    pub(crate) async fn claim_replacement(&self, program: &Path, sandbox_id: &str) -> Option<u64> {
        let installed = binary_identity(program).await?;
        let mut state = self.state.lock().ok()?;
        if !state.supports(&installed) {
            return None;
        }
        let generation = state.generation;
        state
            .replaced
            .insert(sandbox_id.to_owned())
            .then_some(generation)
    }

    /// Give back a claim whose replacement failed, so a later check retries.
    /// A claim made for an earlier binary is already gone and is left alone.
    pub(crate) fn release_replacement(&self, sandbox_id: &str, generation: u64) {
        if let Ok(mut state) = self.state.lock()
            && state.generation == generation
        {
            state.replaced.remove(sandbox_id);
        }
    }

    /// Probe `program` with `probe` unless the binary is unchanged since a
    /// refresh that got an answer, and return whether it enforces egress
    /// forward rules. A missing binary is not probed. The probe runs the file
    /// `program` resolves to, and its answer counts only if `program` still
    /// resolves to that file afterwards.
    pub(crate) async fn refresh<F, Fut>(&self, program: &Path, probe: F) -> bool
    where
        F: FnOnce(PathBuf) -> Fut,
        Fut: Future<Output = Option<BTreeSet<String>>>,
    {
        let identity = binary_identity(program).await;
        let mut retry = false;
        if let Ok(state) = self.state.lock()
            && let Some(probed) = state.last.as_ref()
            && probed.identity == identity
        {
            match probed.supports {
                Some(supports) => return supports,
                None => retry = true,
            }
        }
        // Warn once per binary; a retry that fails again only logs at debug.
        let no_answer = |reason: &str| {
            crate::metrics::reconcile::gateway_capability_probe("failed");
            if retry {
                tracing::debug!(program = %program.display(), reason, "net-gateway capabilities still unknown; advertising none");
            } else {
                tracing::warn!(program = %program.display(), reason, "net-gateway capabilities unknown; advertising none until a later check");
            }
            None
        };
        let supports = match &identity {
            None => no_answer("the binary is missing"),
            Some(found) => {
                let answer = probe(found.path.clone()).await;
                if binary_identity(program).await != identity {
                    no_answer("the binary changed during the probe")
                } else if let Some(capabilities) = answer {
                    let supports = capabilities
                        .contains(pplx_space_net_gateway_client::EGRESS_FORWARD_RULES_CAPABILITY);
                    crate::metrics::reconcile::gateway_capability_probe(if supports {
                        "supported"
                    } else {
                        "unsupported"
                    });
                    Some(supports)
                } else {
                    no_answer("the probe failed")
                }
            }
        };
        if let Ok(mut state) = self.state.lock() {
            // A new build may be worth one more replacement per sandbox.
            if state
                .last
                .as_ref()
                .is_none_or(|probed| probed.identity != identity)
            {
                state.generation = state.generation.wrapping_add(1);
                state.replaced.clear();
            }
            state.last = Some(Probed { identity, supports });
        }
        supports.unwrap_or(false)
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
    let program = gateway_program();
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

/// Why a synchronous policy update gave up before the gateway was ready.
pub(crate) const FORWARD_RULES_UPGRADE_PENDING: &str =
    "the sandbox's net-gateway is still being replaced to enforce egress forward rules; retry";

/// A replacement handed to [`replace_once`]'s spawner, which runs it to the
/// end and yields the replacement's pid.
pub(crate) type Replacement = Pin<Box<dyn Future<Output = Option<u32>> + Send>>;

/// Replace a sandbox's gateway at most once per installed binary, returning
/// the replacement's pid. `spawn` runs the replacement as its own task, so a
/// cancelled caller neither abandons it halfway nor loses its outcome; it may
/// decline, for example while Sandbox Manager drains. A declined or failed
/// replacement gives the claim back for a later check, but only while the
/// binary it was claimed for is still the installed one.
pub(crate) async fn replace_once<F, S>(
    cache: &'static GatewayCapabilityCache,
    program: &Path,
    sandbox_id: &str,
    replace: F,
    spawn: S,
) -> Option<u32>
where
    F: Future<Output = Result<u32, String>> + Send + 'static,
    S: FnOnce(Replacement) -> Option<tokio::task::JoinHandle<Option<u32>>>,
{
    let Some(generation) = cache.claim_replacement(program, sandbox_id).await else {
        tracing::info!(
            sandbox_id,
            "net-gateway was already replaced for this installed binary; not replacing it again"
        );
        return None;
    };
    let owned_id = sandbox_id.to_owned();
    let work: Replacement = Box::pin(async move {
        let outcome = replace.await;
        if let Err(error) = &outcome {
            tracing::warn!(
                sandbox_id = %owned_id,
                %error,
                "net-gateway replacement for egress forward rules failed"
            );
            cache.release_replacement(&owned_id, generation);
        }
        outcome.ok()
    });
    let Some(task) = spawn(work) else {
        cache.release_replacement(sandbox_id, generation);
        return None;
    };
    task.await.ok().flatten()
}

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
