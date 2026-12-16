use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use tokio::sync::Mutex as AsyncMutex;
use tracing::Level;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};

use super::*;

/// An in-memory switch with the store's locking contract: one
/// read-decide-write at a time, each write bumping the generation. `script`
/// says how each next call misbehaves; an empty script behaves.
struct FakeSwitch {
    policy: AsyncMutex<FakePolicy>,
    script: Mutex<VecDeque<Step>>,
    reads: AtomicU32,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    /// Fail before reading the switch.
    FailBeforeRead,
    /// Read, then fail the write without committing it.
    FailWrite,
    /// Commit the write, then report an error anyway.
    CommitThenFail,
    /// Read, then write nothing even though `decide` asked for a change.
    IgnoreDecision,
}

#[derive(Clone, Debug, Default)]
struct FakePolicy {
    generation: u64,
    enabled: bool,
    reason: Option<String>,
    actor_was_set: bool,
    disables: u32,
}

#[derive(Debug)]
struct WriteFailed;

impl fmt::Display for WriteFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("write failed")
    }
}

impl FakeSwitch {
    fn enabled_at(generation: u64) -> Self {
        Self {
            policy: AsyncMutex::new(FakePolicy {
                generation,
                enabled: true,
                ..FakePolicy::default()
            }),
            script: Mutex::new(VecDeque::new()),
            reads: AtomicU32::new(0),
        }
    }

    fn scripted(generation: u64, steps: impl IntoIterator<Item = Step>) -> Self {
        let switch = Self::enabled_at(generation);
        *switch.script.lock().expect("script lock") = steps.into_iter().collect();
        switch
    }

    fn next_step(&self) -> Option<Step> {
        self.script.lock().expect("script lock").pop_front()
    }

    async fn snapshot(&self) -> FakePolicy {
        self.policy.lock().await.clone()
    }

    /// An operator write that sets the flag to `enabled`: a re-enable, or an
    /// unrelated policy change that leaves it as it was. Either way it bumps
    /// the generation, which is all the store records about it.
    async fn operator_write(&self, enabled: bool) -> u64 {
        let mut policy = self.policy.lock().await;
        policy.enabled = enabled;
        policy.generation += 1;
        policy.generation
    }
}

impl UpgradeSwitch for FakeSwitch {
    type Error = WriteFailed;

    async fn disable_if<F>(&self, decide: F) -> Result<SwitchWrite, WriteFailed>
    where
        F: FnOnce(UpgradeSwitchState) -> Option<PolicyChange> + Send,
    {
        let step = self.next_step();
        if matches!(step, Some(Step::FailBeforeRead)) {
            return Err(WriteFailed);
        }
        let mut policy = self.policy.lock().await;
        self.reads.fetch_add(1, Ordering::Relaxed);
        // Hold the lock across a yield, so concurrent reports interleave
        // where a real row lock would make them wait.
        tokio::task::yield_now().await;
        let state = UpgradeSwitchState {
            generation: policy.generation,
            enabled: policy.enabled,
        };
        let Some(change) = decide(state) else {
            return Ok(SwitchWrite::Unchanged(state));
        };
        match step {
            Some(Step::FailWrite) => return Err(WriteFailed),
            Some(Step::IgnoreDecision) => return Ok(SwitchWrite::Unchanged(state)),
            _ => {}
        }
        policy.enabled = false;
        policy.generation += 1;
        policy.reason = Some(change.reason.as_str().to_owned());
        policy.actor_was_set = change.actor.is_some();
        policy.disables += 1;
        if matches!(step, Some(Step::CommitThenFail)) {
            return Err(WriteFailed);
        }
        Ok(SwitchWrite::Disabled {
            previous_generation: state.generation,
            generation: policy.generation,
        })
    }
}

const RETRY: DisableRetry = DisableRetry {
    attempts: NonZeroU32::new(3).expect("non-zero"),
    backoff: Duration::ZERO,
};

fn upgrade_failure(sandbox_id: SandboxId, admitted_generation: u64) -> RestoreFailure<'static> {
    RestoreFailure {
        sandbox_id,
        activation_attempt_id: None,
        kind: RestoreKind::Upgrade {
            admitted_generation,
        },
        detail: "guest agent never became ready",
    }
}

async fn report<S: UpgradeSwitch>(switch: &S, failure: RestoreFailure<'_>) -> DisableOutcome
where
    S::Error: fmt::Debug,
{
    disable_restore_upgrades_on_failure(switch, &failure, RETRY)
        .await
        .expect("report succeeds")
}

/// Report an upgrade `failure` and return the alert it emits.
async fn alert_for<S: UpgradeSwitch>(switch: &S, failure: RestoreFailure<'_>) -> AutoDisableAlert {
    let result = disable_restore_upgrades_on_failure(switch, &failure, RETRY).await;
    AutoDisableAlert::for_report(&failure, &result).expect("an upgrade failure alerts")
}

/// A field value as tracing recorded it, kind included.
#[derive(Clone, Debug, PartialEq)]
enum Recorded {
    Str(String),
    U64(u64),
    Bool(bool),
    Debug(String),
}

#[derive(Clone, Debug)]
struct CapturedEvent {
    level: Level,
    target: String,
    fields: BTreeMap<String, Recorded>,
}

/// Records every event with its level, target and typed fields.
#[derive(Clone, Default)]
struct TypedCapture(Arc<Mutex<Vec<CapturedEvent>>>);

impl TypedCapture {
    fn alerts(&self) -> Vec<CapturedEvent> {
        self.0
            .lock()
            .expect("capture lock")
            .iter()
            .filter(|event| event.target == AUTO_DISABLE_TARGET)
            .cloned()
            .collect()
    }
}

struct TypedVisit<'a>(&'a mut BTreeMap<String, Recorded>);

impl Visit for TypedVisit<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0
            .insert(field.name().to_owned(), Recorded::Str(value.to_owned()));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_owned(), Recorded::U64(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0
            .insert(field.name().to_owned(), Recorded::Bool(value));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(
            field.name().to_owned(),
            Recorded::Debug(format!("{value:?}")),
        );
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for TypedCapture {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut fields = BTreeMap::new();
        event.record(&mut TypedVisit(&mut fields));
        self.0.lock().expect("capture lock").push(CapturedEvent {
            level: *event.metadata().level(),
            target: event.metadata().target().to_owned(),
            fields,
        });
    }
}

fn str_field(value: &str) -> Recorded {
    Recorded::Str(value.to_owned())
}

/// The alert event is the monitor contract: its target, level, field names
/// and value kinds, one event per upgrade report and none for an ordinary
/// failure. Unknown values are absent, not empty.
#[tokio::test]
async fn alert_event_carries_the_monitor_contract() {
    pplx_space_observability::test_capture::ensure_scoped_capture_safe();
    let capture = TypedCapture::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));

    let switch = FakeSwitch::enabled_at(7);
    let sandbox_id = SandboxId::new();
    let activation_attempt_id = SandboxActivationAttemptId::new();
    let disabled = RestoreFailure {
        activation_attempt_id: Some(activation_attempt_id),
        ..upgrade_failure(sandbox_id, 7)
    };
    disable_restore_upgrades_on_failure(&switch, &disabled, RETRY)
        .await
        .expect("disables");
    let ordinary = RestoreFailure {
        kind: RestoreKind::Ordinary,
        ..upgrade_failure(SandboxId::new(), 8)
    };
    disable_restore_upgrades_on_failure(&switch, &ordinary, RETRY)
        .await
        .expect("ordinary");
    disable_restore_upgrades_on_failure(&switch, &upgrade_failure(sandbox_id, 7), RETRY)
        .await
        .expect("already off");
    let unreadable = FakeSwitch::scripted(7, [Step::FailBeforeRead]);
    let once = DisableRetry {
        attempts: NonZeroU32::MIN,
        ..RETRY
    };
    disable_restore_upgrades_on_failure(&unreadable, &upgrade_failure(sandbox_id, 7), once)
        .await
        .expect_err("the only attempt fails");

    let alerts = capture.alerts();
    let outcomes: Vec<_> = alerts
        .iter()
        .map(|alert| (alert.level, alert.fields.get("outcome").cloned()))
        .collect();
    assert_eq!(
        outcomes,
        [
            (Level::WARN, Some(str_field("disabled"))),
            (Level::WARN, Some(str_field("already_disabled"))),
            (Level::ERROR, Some(str_field("disable_failed"))),
        ],
        "one event per upgrade report, none for the ordinary one"
    );

    let mut expected = BTreeMap::from([
        ("event".to_owned(), str_field(AUTO_DISABLE_EVENT)),
        ("outcome".to_owned(), str_field("disabled")),
        (
            "sandbox_id".to_owned(),
            Recorded::Debug(sandbox_id.to_string()),
        ),
        (
            "activation_attempt_id".to_owned(),
            Recorded::Debug(activation_attempt_id.to_string()),
        ),
        (
            "failure_reason".to_owned(),
            str_field("guest agent never became ready"),
        ),
        ("admitted_generation".to_owned(), Recorded::U64(7)),
        ("generation".to_owned(), Recorded::U64(8)),
        (
            "policy_changed_since_admission".to_owned(),
            Recorded::Bool(false),
        ),
        (
            "guidance".to_owned(),
            str_field(AlertOutcome::Disabled.guidance()),
        ),
    ]);
    let mut disabled_fields = alerts[0].fields.clone();
    disabled_fields.remove("message");
    assert_eq!(disabled_fields, expected);

    let mut failed_fields = alerts[2].fields.clone();
    failed_fields.remove("message");
    expected.extend([
        ("outcome".to_owned(), str_field("disable_failed")),
        ("attempts".to_owned(), Recorded::U64(1)),
        (
            "error".to_owned(),
            str_field("couldn't disable upgrade on restore after 1 attempts: write failed"),
        ),
        (
            "guidance".to_owned(),
            str_field(AlertOutcome::DisableFailed.guidance()),
        ),
    ]);
    for absent in [
        "activation_attempt_id",
        "generation",
        "policy_changed_since_admission",
    ] {
        expected.remove(absent);
    }
    assert_eq!(failed_fields, expected, "no attempt read the switch");

    for outcome in [AlertOutcome::Disabled, AlertOutcome::AlreadyDisabled] {
        assert!(
            outcome
                .guidance()
                .contains("blocked runtime environment can't restore until it's re-enabled"),
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn first_upgrade_failure_disables_records_why_and_alerts() {
    let switch = FakeSwitch::enabled_at(7);
    let sandbox_id = SandboxId::new();
    let activation_attempt_id = SandboxActivationAttemptId::new();
    let failure = RestoreFailure {
        activation_attempt_id: Some(activation_attempt_id),
        ..upgrade_failure(sandbox_id, 7)
    };

    let alert = alert_for(&switch, failure).await;

    assert_eq!(
        alert,
        AutoDisableAlert {
            outcome: AlertOutcome::Disabled,
            sandbox_id,
            activation_attempt_id: Some(activation_attempt_id),
            failure_reason: "guest agent never became ready".to_owned(),
            admitted_generation: 7,
            generation: Some(8),
            policy_changed_since_admission: Some(false),
            attempts: None,
            error: None,
        }
    );
    let policy = switch.snapshot().await;
    assert!(!policy.enabled);
    assert_eq!(policy.generation, 8);
    assert!(!policy.actor_was_set, "the breaker isn't a user");
    let reason = policy.reason.expect("the disable records a reason");
    assert!(reason.contains(&sandbox_id.to_string()), "{reason}");
    assert!(reason.contains("generation 7,"), "{reason}");
    assert!(!reason.contains("policy changed"), "{reason}");
    assert!(
        reason.contains("guest agent never became ready"),
        "{reason}"
    );
}

#[tokio::test]
async fn ordinary_restore_failure_never_reads_the_switch() {
    let switch = FakeSwitch::enabled_at(7);
    let failure = RestoreFailure {
        kind: RestoreKind::Ordinary,
        ..upgrade_failure(SandboxId::new(), 7)
    };

    let result = disable_restore_upgrades_on_failure(&switch, &failure, RETRY).await;

    assert!(
        matches!(result, Ok(DisableOutcome::NotAnUpgrade)),
        "{result:?}"
    );
    assert_eq!(AutoDisableAlert::for_report(&failure, &result), None);
    assert_eq!(switch.reads.load(Ordering::Relaxed), 0);
    let policy = switch.snapshot().await;
    assert!(policy.enabled);
    assert_eq!(policy.generation, 7);
}

#[tokio::test]
async fn unrelated_policy_write_after_admission_still_disables() {
    let switch = FakeSwitch::enabled_at(7);
    let unrelated = switch.operator_write(true).await;

    let outcome = report(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert_eq!(
        outcome,
        DisableOutcome::Disabled {
            admitted_generation: 7,
            generation: unrelated + 1,
            policy_changed_since_admission: true,
        }
    );
    let policy = switch.snapshot().await;
    assert!(!policy.enabled);
    let reason = policy.reason.expect("the disable records a reason");
    assert!(reason.contains("the policy changed after that"), "{reason}");
}

#[tokio::test]
async fn late_report_after_an_operator_re_enable_disables_again_at_a_new_generation() {
    let switch = FakeSwitch::enabled_at(7);
    let first = alert_for(&switch, upgrade_failure(SandboxId::new(), 7)).await;
    let re_enabled = switch.operator_write(true).await;

    // A restore admitted before the first disable reports its failure late.
    // The re-enable looks like any other write, so the breaker can't tell the
    // report is stale and fails safe. Each disable alerts with its own
    // generation, so the second isn't mistaken for the first.
    let late = alert_for(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert_eq!([first.outcome, late.outcome], [AlertOutcome::Disabled; 2]);
    assert_eq!(
        [first.generation, late.generation],
        [Some(8), Some(re_enabled + 1)]
    );
    assert_eq!(late.policy_changed_since_admission, Some(true));
    let policy = switch.snapshot().await;
    assert!(!policy.enabled);
    assert_eq!(policy.disables, 2);
}

#[tokio::test]
async fn duplicate_report_after_the_disable_writes_nothing() {
    let switch = FakeSwitch::enabled_at(7);
    let failure = upgrade_failure(SandboxId::new(), 7);

    report(&switch, failure).await;
    let again = report(&switch, failure).await;

    assert_eq!(again, DisableOutcome::AlreadyDisabled { generation: 8 });
    let policy = switch.snapshot().await;
    assert_eq!((policy.disables, policy.generation), (1, 8));
}

#[tokio::test]
async fn failure_after_an_operator_disable_writes_nothing() {
    let switch = FakeSwitch::enabled_at(7);
    let disabled_at = switch.operator_write(false).await;

    let alert = alert_for(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert_eq!(alert.outcome, AlertOutcome::AlreadyDisabled);
    assert_eq!(alert.generation, Some(disabled_at));
    assert_eq!(alert.policy_changed_since_admission, Some(true));
    assert_eq!(switch.snapshot().await.disables, 0);
}

#[tokio::test]
async fn concurrent_failures_disable_exactly_once() {
    let switch = Arc::new(FakeSwitch::enabled_at(7));
    let mut reports = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let switch = Arc::clone(&switch);
        reports.spawn(async move { report(&*switch, upgrade_failure(SandboxId::new(), 7)).await });
    }

    let outcomes = reports.join_all().await;

    let disabled = outcomes
        .iter()
        .filter(|o| matches!(o, DisableOutcome::Disabled { .. }))
        .count();
    assert_eq!(disabled, 1, "{outcomes:?}");
    assert!(
        outcomes.iter().all(|o| matches!(
            o,
            DisableOutcome::Disabled { generation: 8, .. }
                | DisableOutcome::AlreadyDisabled { generation: 8 }
        )),
        "{outcomes:?}"
    );
    let policy = switch.snapshot().await;
    assert_eq!(
        (policy.disables, policy.generation, policy.enabled),
        (1, 8, false)
    );
}

#[tokio::test]
async fn failed_writes_are_retried_until_the_disable_lands() {
    let switch = FakeSwitch::scripted(7, [Step::FailWrite, Step::FailWrite]);

    let outcome = report(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert!(
        matches!(outcome, DisableOutcome::Disabled { generation: 8, .. }),
        "{outcome:?}"
    );
    assert_eq!(
        switch.reads.load(Ordering::Relaxed),
        3,
        "each attempt rereads under the lock"
    );
    let policy = switch.snapshot().await;
    assert_eq!(
        (policy.disables, policy.generation, policy.enabled),
        (1, 8, false)
    );
}

/// A write that committed but reported an error is found by the retry, which
/// writes nothing more.
#[tokio::test]
async fn retry_after_an_ambiguous_commit_finds_upgrades_already_off() {
    let switch = FakeSwitch::scripted(7, [Step::CommitThenFail]);

    let alert = alert_for(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert_eq!(alert.outcome, AlertOutcome::AlreadyDisabled);
    assert_eq!(
        (alert.generation, alert.policy_changed_since_admission),
        (Some(8), Some(true))
    );
    assert_eq!(switch.reads.load(Ordering::Relaxed), 2);
    let policy = switch.snapshot().await;
    assert_eq!(
        (policy.disables, policy.generation, policy.enabled),
        (1, 8, false)
    );
}

/// The alert keeps the last generation any attempt read, even when later
/// attempts fail before reading.
#[tokio::test]
async fn exhausted_retries_keep_the_last_generation_read() {
    let switch = FakeSwitch::scripted(
        7,
        [Step::FailWrite, Step::FailBeforeRead, Step::FailBeforeRead],
    );

    let alert = alert_for(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert_eq!(alert.outcome, AlertOutcome::DisableFailed);
    assert_eq!(alert.attempts, Some(RETRY.attempts.get()));
    assert_eq!(
        (alert.generation, alert.policy_changed_since_admission),
        (Some(7), Some(false))
    );
    assert_eq!(switch.reads.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn exhausted_retries_are_returned_and_the_next_failure_disables() {
    let switch = FakeSwitch::scripted(7, [Step::FailWrite; 3]);
    let failure = upgrade_failure(SandboxId::new(), 7);

    let result = disable_restore_upgrades_on_failure(&switch, &failure, RETRY).await;

    let alert = AutoDisableAlert::for_report(&failure, &result).expect("an upgrade failure alerts");
    let err = result.expect_err("every attempt fails");
    assert!(
        matches!(err, DisableError::Switch { attempts, source: WriteFailed, .. } if attempts == RETRY.attempts),
        "{err}"
    );
    assert_eq!(alert.outcome, AlertOutcome::DisableFailed);
    assert_eq!(alert.generation, Some(7), "the last generation read");
    assert_eq!(alert.attempts, Some(RETRY.attempts.get()));
    assert_eq!(
        alert.error.as_deref(),
        Some("couldn't disable upgrade on restore after 3 attempts: write failed")
    );
    assert_eq!(switch.reads.load(Ordering::Relaxed), RETRY.attempts.get());
    let policy = switch.snapshot().await;
    assert!(policy.enabled, "upgrades stay as they were");
    assert_eq!((policy.disables, policy.generation), (0, 7));

    // The next confirmed upgrade failure, from another sandbox, tries again.
    let next = report(&switch, upgrade_failure(SandboxId::new(), 7)).await;
    assert_eq!(
        next,
        DisableOutcome::Disabled {
            admitted_generation: 7,
            generation: 8,
            policy_changed_since_admission: false,
        }
    );
}

/// A switch that writes nothing while upgrades are on breaks its contract;
/// the report fails closed instead of claiming upgrades are off, and doesn't
/// retry.
#[tokio::test]
async fn unchanged_while_enabled_fails_closed() {
    let switch = FakeSwitch::scripted(7, [Step::IgnoreDecision]);
    let failure = upgrade_failure(SandboxId::new(), 7);

    let result = disable_restore_upgrades_on_failure(&switch, &failure, RETRY).await;

    let alert = AutoDisableAlert::for_report(&failure, &result).expect("an upgrade failure alerts");
    let err = result.expect_err("upgrades are still on");
    assert!(
        matches!(err, DisableError::StillEnabled { attempts, generation: 7 } if attempts == NonZeroU32::MIN),
        "{err}"
    );
    assert_eq!(alert.outcome, AlertOutcome::DisableFailed);
    assert_eq!((alert.generation, alert.attempts), (Some(7), Some(1)));
    assert_eq!(switch.reads.load(Ordering::Relaxed), 1);
    assert!(switch.snapshot().await.enabled);
}

#[test]
fn disable_reason_fits_the_schema_for_any_detail() {
    let detail = format!(
        "bad\0byte {}",
        "x".repeat(PolicyChangeReason::MAX_CHARS * 2)
    );

    for changed in [false, true] {
        let reason = disable_reason(SandboxId::new(), 7, changed, &detail);

        let reason = reason.as_str();
        assert_eq!(reason.chars().count(), PolicyChangeReason::MAX_CHARS);
        assert!(!reason.contains('\0'));
        assert!(reason.starts_with("restore upgrades disabled automatically: sandbox "));
        assert_eq!(reason.contains("the policy changed after that"), changed);
    }
    let failure_reason = bounded(&detail, FAILURE_REASON_MAX_CHARS);
    assert_eq!(failure_reason.chars().count(), FAILURE_REASON_MAX_CHARS);
    assert!(!failure_reason.contains('\0'));
}

/// The report future can run in a spawned task or an axum handler.
#[expect(dead_code, reason = "compile-time check only")]
fn report_future_is_send(switch: &FakeSwitch, failure: &RestoreFailure<'_>) {
    fn assert_send<T: Send>(_: T) {}
    assert_send(disable_restore_upgrades_on_failure(switch, failure, RETRY));
}
