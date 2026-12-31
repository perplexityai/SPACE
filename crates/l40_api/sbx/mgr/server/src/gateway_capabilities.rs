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
/// The file's device and inode tell apart a build renamed over the path with
/// the same length and modification time, and its change time an in-place
/// rewrite that restored them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct BinaryIdentity {
    path: PathBuf,
    device: u64,
    inode: u64,
    len: u64,
    modified: Option<SystemTime>,
    changed: (i64, i64),
}

async fn binary_identity(program: &Path) -> Option<BinaryIdentity> {
    use std::os::unix::fs::MetadataExt;
    let path = tokio::fs::canonicalize(program).await.ok()?;
    let metadata = tokio::fs::metadata(&path).await.ok()?;
    Some(BinaryIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
        len: metadata.len(),
        modified: metadata.modified().ok(),
        changed: (metadata.ctime(), metadata.ctime_nsec()),
        path,
    })
}

/// How many automatic gateway replacements may run at once on a node. Each
/// one drops the connections its gateway is relaying, so they are paced
/// rather than run with the reconciler's full concurrency.
pub(crate) const MAX_CONCURRENT_REPLACEMENTS: usize = 4;

/// The last probe answer, kept until the installed binary changes, and the
/// sandboxes whose gateways were replaced since then. One lock covers both, so
/// a claim always belongs to the binary whose answer qualified it.
pub(crate) struct GatewayCapabilityCache {
    state: Mutex<CacheState>,
    replacement_slots: tokio::sync::Semaphore,
}

impl Default for GatewayCapabilityCache {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            replacement_slots: tokio::sync::Semaphore::new(MAX_CONCURRENT_REPLACEMENTS),
        }
    }
}

#[derive(Default)]
struct CacheState {
    last: Option<Probed>,
    /// Advances whenever the installed binary changes.
    generation: u64,
    /// The sandboxes whose gateways were replaced for this generation.
    replaced: HashSet<String>,
    /// The sandboxes whose gateways are being replaced now, for any
    /// generation.
    replacing: HashSet<String>,
}

/// The installed binary as of the last refresh and its answer. `None` means
/// the binary was missing or gave no answer, and the next refresh asks again.
struct Probed {
    identity: Option<BinaryIdentity>,
    supports: Option<bool>,
}

impl CacheState {
    /// The last probe's answer for `installed`, or `None` when the binary is
    /// missing, wasn't probed since it changed, or gave no answer.
    fn answer_for(&self, installed: Option<&BinaryIdentity>) -> Option<bool> {
        let installed = installed?;
        self.last
            .as_ref()
            .filter(|probed| probed.identity.as_ref() == Some(installed))
            .and_then(|probed| probed.supports)
    }
}

/// Why [`GatewayCapabilityCache::claim_replacement`] claimed nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimRefused {
    /// A later check may claim: the installed binary's answer is unknown, or
    /// the sandbox's gateway is being replaced right now.
    NotNow,
    /// Replacing would not help: the installed binary lacks the capability,
    /// or the sandbox already had its replacement for it.
    Declined,
}

impl GatewayCapabilityCache {
    /// Whether the binary `program` resolves to now, the one a stopped
    /// gateway would launch, enforces egress forward rules, or `None` when
    /// that isn't known yet. A cached answer can outlive a rollback until the
    /// next probe, so the binary is checked against it.
    pub(crate) async fn installed_supports_forward_rules(&self, program: &Path) -> Option<bool> {
        let installed = binary_identity(program).await;
        self.state.lock().ok()?.answer_for(installed.as_ref())
    }

    /// Claim the one replacement `sandbox_id`'s gateway gets for the binary
    /// `program` resolves to, returning that binary's generation. Refused
    /// unless the last refresh probed that same binary and it enforces egress
    /// forward rules, while the sandbox's gateway is being replaced, and once
    /// it was replaced for this binary: replacing again would launch the same
    /// binary.
    pub(crate) async fn claim_replacement(
        &self,
        program: &Path,
        sandbox_id: &str,
    ) -> Result<u64, ClaimRefused> {
        let installed = binary_identity(program).await;
        let mut state = self.state.lock().map_err(|_| ClaimRefused::NotNow)?;
        match state.answer_for(installed.as_ref()) {
            Some(true) => {}
            Some(false) => return Err(ClaimRefused::Declined),
            None => return Err(ClaimRefused::NotNow),
        }
        if state.replacing.contains(sandbox_id) {
            return Err(ClaimRefused::NotNow);
        }
        if state.replaced.contains(sandbox_id) {
            return Err(ClaimRefused::Declined);
        }
        state.replacing.insert(sandbox_id.to_owned());
        Ok(state.generation)
    }

    /// End a claim. A replacement counts against the binary it was claimed
    /// for only while that binary is still the installed one; a failure lets
    /// a later check retry.
    pub(crate) fn finish_replacement(&self, sandbox_id: &str, generation: u64, replaced: bool) {
        if let Ok(mut state) = self.state.lock() {
            state.replacing.remove(sandbox_id);
            if replaced && state.generation == generation {
                state.replaced.insert(sandbox_id.to_owned());
            }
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

/// Advertise whether Sandbox Manager accepts policies with egress forward
/// rules, for node-controller to check before sending one. Enforcing them is
/// the gateway's capability, advertised separately.
pub(crate) async fn advertise_policy_acceptance(reporter: &tonic_health::server::HealthReporter) {
    reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
            if crate::service::network_policy::ACCEPTS_EGRESS_FORWARD_RULES {
                tonic_health::ServingStatus::Serving
            } else {
                tonic_health::ServingStatus::NotServing
            },
        )
        .await;
}

/// Advertise that Create, Start and pool adoption check an expected policy
/// reference and answer the one they accepted. Unlike the acceptance above it
/// doesn't depend on whether forward rules are accepted.
pub(crate) async fn advertise_guarded_policy_delivery(
    reporter: &tonic_health::server::HealthReporter,
) {
    reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::GUARDED_POLICY_DELIVERY_HEALTH_SERVICE,
            tonic_health::ServingStatus::Serving,
        )
        .await;
}

/// Advertise that GuardedCreate, GuardedStart, StopExecution and
/// DeleteExecution are served, and, under the v2 service, GuardedWake and the
/// pod UID compares in GuardedCreate and PrepareTeardownSuspend. This build
/// serves all of them, so both services are serving from startup.
pub(crate) async fn advertise_guarded_lifecycle(reporter: &tonic_health::server::HealthReporter) {
    for service in [
        pplx_space_sbx_mgr_client::GUARDED_LIFECYCLE_HEALTH_SERVICE,
        pplx_space_sbx_mgr_client::GUARDED_LIFECYCLE_V2_HEALTH_SERVICE,
    ] {
        reporter
            .set_service_status(service, tonic_health::ServingStatus::Serving)
            .await;
    }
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

/// Turns on replacing a running gateway that can't enforce a policy's
/// forward rules with the installed one that can. Off by default: such a
/// gateway is then treated like one the installed binary can't help, so the
/// policy waits until an operator cycles it. Meanwhile Sandbox Manager asks
/// the gateway to drop its current policy, retrying until the gateway
/// confirms; until then the previous policy can still be in force.
pub(crate) const REPLACEMENT_ENABLED_ENV: &str =
    "SPACE_SBXMGR_FORWARD_RULES_GATEWAY_REPLACEMENT_ENABLED";

/// Why a policy with forward rules was not delivered to a sandbox.
pub(crate) const FORWARD_RULES_UNSUPPORTED: &str =
    "the sandbox's net-gateway cannot enforce egress forward rules";

/// Why a synchronous policy update that found a gateway enforcing forward
/// rules, in place of the one it checked, didn't deliver the policy.
pub(crate) const FORWARD_RULES_GATEWAY_REPLACED: &str = "the sandbox's net-gateway was replaced by one that enforces egress forward rules; retry to deliver the policy";

/// Why a synchronous policy update gave up before the gateway was ready.
pub(crate) const FORWARD_RULES_UPGRADE_PENDING: &str = "could not confirm in time that the sandbox's net-gateway enforces egress forward rules; any replacement keeps running, retry";

/// Why a policy update could not learn whether the gateway enforces forward
/// rules.
pub(crate) const FORWARD_RULES_UNANSWERED: &str =
    "the sandbox's net-gateway did not say whether it enforces egress forward rules; retry";

/// Why a synchronous policy update did not check the gateway at all.
pub(crate) const FORWARD_RULES_NO_TIME: &str = "the deadline leaves no time to check that the sandbox's net-gateway enforces egress forward rules and refresh it";

/// A replacement handed to [`replace_once`]'s spawner, which runs it to the
/// end and yields the replacement's pid.
pub(crate) type ReplacementWork = Pin<Box<dyn Future<Output = Option<u32>> + Send>>;

/// What [`replace_once`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplaceOutcome {
    /// The gateway was replaced; this is the replacement's pid.
    Replaced(u32),
    /// Replacing would not help: the sandbox already had its replacement for
    /// the installed binary, or that binary is not the one that answered yes.
    Declined,
    /// The replacement could not run now, or failed; a later check may retry.
    NotNow,
}

impl ReplaceOutcome {
    /// What the replacement tells [`gate_forward_rules`]: ask the replacement
    /// again, replacing won't help, or retry later.
    pub(crate) fn gate_answer(self) -> Option<bool> {
        match self {
            Self::Replaced(_) => Some(true),
            Self::Declined => Some(false),
            Self::NotNow => None,
        }
    }
}

/// A claim from [`GatewayCapabilityCache::claim_replacement`], ended when
/// the replacement work that owns it is dropped: after it finishes, and also
/// when it panics or is dropped without running, so a later check can claim
/// again.
struct ReplacementClaim {
    cache: &'static GatewayCapabilityCache,
    sandbox_id: String,
    generation: u64,
    replaced: bool,
}

impl Drop for ReplacementClaim {
    fn drop(&mut self) {
        self.cache
            .finish_replacement(&self.sandbox_id, self.generation, self.replaced);
    }
}

/// Replace a sandbox's gateway, only while automatic replacement is
/// `enabled` ([`REPLACEMENT_ENABLED_ENV`]; off, it reports
/// [`ReplaceOutcome::Declined`] without a claim), at most once per installed
/// binary, and at most [`MAX_CONCURRENT_REPLACEMENTS`] at a time: without a free slot it
/// doesn't wait, it reports [`ReplaceOutcome::NotNow`]. `spawn` runs the
/// replacement as its own task, so a cancelled caller neither abandons it
/// halfway nor loses its outcome; it may decline, for example while Sandbox
/// Manager drains. A declined or failed replacement can be retried by a
/// later check.
pub(crate) async fn replace_once<F, S>(
    cache: &'static GatewayCapabilityCache,
    program: &Path,
    sandbox_id: &str,
    enabled: bool,
    replace: F,
    spawn: S,
) -> ReplaceOutcome
where
    F: Future<Output = Result<u32, String>> + Send + 'static,
    S: FnOnce(ReplacementWork) -> Option<tokio::task::JoinHandle<Option<u32>>>,
{
    if !enabled {
        tracing::debug!(
            sandbox_id,
            env_var = REPLACEMENT_ENABLED_ENV,
            "not replacing the net-gateway: automatic replacement is off"
        );
        return ReplaceOutcome::Declined;
    }
    let Ok(slot) = cache.replacement_slots.try_acquire() else {
        return ReplaceOutcome::NotNow;
    };
    let generation = match cache.claim_replacement(program, sandbox_id).await {
        Ok(generation) => generation,
        Err(ClaimRefused::NotNow) => return ReplaceOutcome::NotNow,
        Err(ClaimRefused::Declined) => {
            tracing::info!(
                sandbox_id,
                "not replacing the net-gateway: it was already replaced for the installed binary, or that binary doesn't enforce egress forward rules"
            );
            return ReplaceOutcome::Declined;
        }
    };
    let mut claim = ReplacementClaim {
        cache,
        sandbox_id: sandbox_id.to_owned(),
        generation,
        replaced: false,
    };
    let work: ReplacementWork = Box::pin(async move {
        let _slot = slot;
        let outcome = replace.await;
        if let Err(error) = &outcome {
            tracing::warn!(
                sandbox_id = %claim.sandbox_id,
                %error,
                "net-gateway replacement for egress forward rules failed"
            );
        }
        claim.replaced = outcome.is_ok();
        drop(claim);
        outcome.ok()
    });
    let Some(task) = spawn(work) else {
        return ReplaceOutcome::NotNow;
    };
    match task.await {
        Ok(Some(pid)) => ReplaceOutcome::Replaced(pid),
        _ => ReplaceOutcome::NotNow,
    }
}

/// Whether a policy may reach one sandbox's gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ForwardRulesGate {
    Deliver,
    /// The gateway says it cannot enforce the policy's forward rules, and a
    /// replacement can't change that, so the policy must not reach it.
    Unsupported,
    /// The gateway didn't answer, or couldn't be replaced just now. The
    /// policy must not reach it yet; a later check asks again.
    Unanswered,
}

/// Decide whether a policy may reach a sandbox's gateway. A rule-free policy
/// always may, without asking anything. A policy with forward rules needs a
/// running gateway that says it enforces them. A gateway that says it does
/// not, while the installed binary does, is replaced once and the
/// replacement asked; there is never a second replacement. A gateway that
/// does not answer is not replaced. `replace` answers `Some(true)` when it
/// replaced the gateway, `Some(false)` when replacing would not help, and
/// `None` when it could not replace it now.
pub(crate) async fn gate_forward_rules<I, IFut, R, RFut, P, PFut>(
    has_rules: bool,
    installed_supports: I,
    running_supports: R,
    replace: P,
) -> ForwardRulesGate
where
    I: FnOnce() -> IFut,
    IFut: Future<Output = Option<bool>>,
    R: Fn() -> RFut,
    RFut: Future<Output = Option<bool>>,
    P: FnOnce() -> PFut,
    PFut: Future<Output = Option<bool>>,
{
    let answer = |supports: Option<bool>| match supports {
        Some(true) => ForwardRulesGate::Deliver,
        Some(false) => ForwardRulesGate::Unsupported,
        None => ForwardRulesGate::Unanswered,
    };
    if !has_rules {
        return ForwardRulesGate::Deliver;
    }
    match running_supports().await {
        Some(false) => {}
        other => return answer(other),
    }
    match installed_supports().await {
        Some(true) => {}
        other => return answer(other),
    }
    match replace().await {
        Some(true) => answer(running_supports().await),
        Some(false) => ForwardRulesGate::Unsupported,
        None => ForwardRulesGate::Unanswered,
    }
}

#[cfg(test)]
mod tests;
