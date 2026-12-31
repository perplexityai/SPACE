use super::db::*;
use super::worker::*;
use super::*;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlotResetDisposition {
    WaitForLeaseProcess,
    RetryCleanup,
    RetryTransient,
    Quarantine,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum CleanupPendingReason {
    #[error(transparent)]
    RetainedCache(#[from] crate::service::RetainedCacheCleanupError),
    #[error("retained cache artifact is still owned by sandbox uid {uid}: {path}")]
    RetainedOwnership { uid: u32, path: PathBuf },
}

#[derive(Debug, thiserror::Error)]
pub(super) enum SlotValidationError {
    #[error("{0}")]
    Missing(String),
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Probe(#[from] net::NetworkProbeError),
    /// A host-level configuration fault that every namespace on the node would
    /// hit identically. Fence the slot and retry; rebuilding cannot repair it.
    #[error(transparent)]
    PackagedPolicy(#[from] crate::firewall::PackagedPolicyError),
}

impl SlotValidationError {
    pub(super) fn is_transient(&self) -> bool {
        matches!(self, Self::Probe(_) | Self::PackagedPolicy(_))
    }
}

/// A ready slot's rules install couldn't pin its namespace, so nft never ran.
#[derive(Debug, thiserror::Error)]
#[error("cannot pin the sandbox network namespace to install its firewall rules: {0}")]
pub(super) struct RulesNotStarted(#[source] pub(super) std::io::Error);

#[derive(Debug, thiserror::Error)]
pub(super) enum SlotResetError {
    #[error(
        "cannot reset slot {slot} generation {generation} for sandbox {sandbox_id}: runtime is {liveness:?}"
    )]
    RuntimeNotGone {
        slot: u32,
        generation: u64,
        sandbox_id: String,
        liveness: LeaseLiveness,
    },
    #[error(
        "cleanup required before resetting slot {slot} generation {generation} for sandbox {sandbox_id}: {reason}"
    )]
    CleanupPending {
        slot: u32,
        generation: u64,
        sandbox_id: String,
        #[source]
        reason: Box<CleanupPendingReason>,
    },
    #[error("{message}")]
    External {
        message: String,
        disposition: SlotResetDisposition,
    },
    #[error("slot reset task failed: {0}")]
    TaskJoin(String),
    #[error(transparent)]
    Teardown(#[from] net::NetworkTeardownError),
    #[error(transparent)]
    Handoff(#[from] NetworkHandoffError),
    #[error(transparent)]
    Rules(#[from] RulesNotStarted),
}

impl SlotResetError {
    pub(super) fn disposition(&self) -> SlotResetDisposition {
        match self {
            Self::RuntimeNotGone { .. } => SlotResetDisposition::WaitForLeaseProcess,
            Self::CleanupPending { .. } => SlotResetDisposition::RetryCleanup,
            Self::Teardown(_) | Self::Handoff(_) => SlotResetDisposition::RetryCleanup,
            Self::External { disposition, .. } => *disposition,
            Self::TaskJoin(_) => SlotResetDisposition::Quarantine,
            Self::Rules(_) => SlotResetDisposition::RetryTransient,
        }
    }
}

fn classify_network_setup_error(error: net::NetworkSetupError) -> SlotResetError {
    let disposition = if error.is_transient() {
        SlotResetDisposition::RetryTransient
    } else {
        SlotResetDisposition::Quarantine
    };
    SlotResetError::External {
        message: error.to_string(),
        disposition,
    }
}

fn classify_cleanup_inspection_error(message: String) -> SlotResetError {
    SlotResetError::External {
        message,
        disposition: SlotResetDisposition::RetryCleanup,
    }
}

fn classify_slot_validation_error(error: SlotValidationError) -> SlotResetError {
    let disposition = if error.is_transient() {
        SlotResetDisposition::RetryTransient
    } else {
        SlotResetDisposition::Quarantine
    };
    SlotResetError::External {
        message: error.to_string(),
        disposition,
    }
}

/// Exclusive process-local ownership of one slot's `active_resets` entry.
/// Dropping it only releases the entry; it never wakes the reset scheduler.
/// A reset that collides with a held guard is not re-nudged on release. The
/// scheduler's colliding attempt keeps that slot generation in its retry
/// backoff (`POOL_FILL_RETRY_DELAY`, 30 s); only then can rediscovery, which
/// scans a page at least every `REDISCOVERY_INTERVAL` (5 s) while reset
/// capacity is free, pick it up, possibly after several pages to wrap back to
/// it. A holder whose release latency matters must handle that itself.
/// Not `Clone`: the one value that inserted the entry is the one that removes it.
pub(super) struct SlotGuard {
    pool: std::sync::Arc<NetworkPool>,
    slot_id: u32,
}

impl std::fmt::Debug for SlotGuard {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SlotGuard")
            .field("slot_id", &self.slot_id)
            .finish_non_exhaustive()
    }
}

impl SlotGuard {
    /// Fails immediately, without touching the current owner, if the slot is held.
    pub(super) fn try_acquire(pool: &std::sync::Arc<NetworkPool>, slot_id: u32) -> Option<Self> {
        let mut active = pool
            .active_resets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !active.insert(slot_id) {
            return None;
        }
        Some(Self {
            pool: pool.clone(),
            slot_id,
        })
    }
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.pool
            .active_resets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.slot_id);
    }
}

/// A `SlotGuard` whose final drop requests a reset retry unless disarmed.
/// Process-local ownership complements the durable generation fence. Clones
/// held by blocking work keep exclusion alive even if the async waiter drops.
pub(super) struct ResetClaim {
    // Always `Some` until `drop` takes it.
    guard: Option<SlotGuard>,
    retry: AtomicBool,
    // `schedule_reset_retry` outside tests.
    notify: fn(std::sync::Arc<NetworkPool>, u32),
}

impl std::fmt::Debug for ResetClaim {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = formatter.debug_struct("ResetClaim");
        if let Some(guard) = &self.guard {
            debug.field("slot_id", &guard.slot_id);
        }
        debug.finish_non_exhaustive()
    }
}

impl ResetClaim {
    /// Call only after the durable transition completes. A colliding request
    /// owns its own deduplicated retry, so disarming cannot erase that wakeup.
    pub(super) fn disarm(&self) {
        self.retry.store(false, Ordering::Relaxed);
    }

    pub(super) fn acquire(
        pool: &std::sync::Arc<NetworkPool>,
        slot_id: u32,
    ) -> Option<std::sync::Arc<Self>> {
        Some(std::sync::Arc::new(Self {
            guard: Some(SlotGuard::try_acquire(pool, slot_id)?),
            retry: AtomicBool::new(true),
            notify: schedule_reset_retry,
        }))
    }

    /// Lets a test observe the real final drop through `notify`.
    #[cfg(test)]
    pub(super) fn acquire_notifying(
        pool: &std::sync::Arc<NetworkPool>,
        slot_id: u32,
        notify: fn(std::sync::Arc<NetworkPool>, u32),
    ) -> Option<std::sync::Arc<Self>> {
        let mut claim = Self::acquire(pool, slot_id)?;
        // A new claim is unshared, so this always succeeds.
        std::sync::Arc::get_mut(&mut claim)?.notify = notify;
        Some(claim)
    }
}

impl Drop for ResetClaim {
    fn drop(&mut self) {
        // Covers early DB errors, cancellation and panics as well as normal
        // retries. A completed/nontransitional row makes the next probe a no-op.
        if let Some(guard) = self.guard.take() {
            // The retry only nudges the worker to rescan, so release the slot
            // first: a scan that still sees it claimed would skip it. `drop`
            // runs before field destruction, so this order must be explicit.
            let armed = self.retry.load(Ordering::Relaxed);
            let pool = guard.pool.clone();
            let slot_id = guard.slot_id;
            drop(guard);
            if armed {
                (self.notify)(pool, slot_id);
            }
        }
    }
}

/// Locks pool.db once the generation last tried in the slot is the accepted
/// one, installing again otherwise; `None` at shutdown or on a poisoned lock,
/// and `Err` when an install couldn't pin the namespace, for a retry.
/// A pass lists under this lock only after its acceptance commits, so that
/// pass either finds the slot Ready or its generation is installed here. Each
/// further turn needs a newer acceptance, or the store to flip. The install
/// keeps `hold`, as the caller's blocking work does. It waits first for
/// startup to decide on a firewall binding.
pub(super) async fn lock_ready<'a>(
    pool: &'a std::sync::Arc<NetworkPool>,
    hold: &(impl Clone + Send + 'static),
    slot_id: u32,
) -> Result<Option<std::sync::MutexGuard<'a, Connection>>, RulesNotStarted> {
    if !pool.firewall_sync_decided().await {
        return Ok(None);
    }
    let mut installed = None;
    loop {
        let Ok(conn) = pool.db.lock() else {
            return Ok(None);
        };
        let wanted = pool.ready_rules_wanted();
        if wanted == installed {
            return Ok(Some(conn));
        }
        drop(conn);
        if pool.shutdown_token.is_cancelled() {
            return Ok(None);
        }
        let (hold, installer) = (hold.clone(), pool.clone());
        let install = move || {
            let _hold = hold;
            installer.install_ready_rules(slot_id, None)
        };
        let job = pool.task_tracker.spawn_blocking(install).await;
        installed = tried(slot_id, wanted, job)?;
    }
}

/// What an install task returned, or for one that panicked `wanted`, read
/// before it started, so the slot still goes Ready on the generation tried,
/// as after a refused install.
pub(super) fn tried(
    slot_id: u32,
    wanted: Option<u64>,
    job: Result<Result<Option<u64>, RulesNotStarted>, tokio::task::JoinError>,
) -> Result<Option<u64>, RulesNotStarted> {
    job.unwrap_or_else(|error| {
        tracing::warn!(slot_id, %error, "firewall rule install task failed");
        Ok(wanted)
    })
}

/// How a reset attempt ended, for the scheduler's retry pacing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ResetAttempt {
    /// The reset ran, failed, found nothing to do or retains its own retry.
    Done,
    /// The reset did not start because this sandbox's mutation claim is held.
    ClaimHeld { sandbox_id: String },
}

/// Expands to a teardown that refuses and the count of its calls, for tests
/// whose reset must never reach host networking. Each expansion site owns its
/// own static, so concurrently running tests never share a count; an expansion
/// inside a loop shares one counter across iterations, which is fine because
/// every assertion expects zero.
#[cfg(test)]
macro_rules! refusing_teardown {
    () => {{
        static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        fn refuse_teardown(
            _: &str,
            _: &crate::net::NetId,
            _: Option<&str>,
        ) -> Result<(), crate::net::NetworkTeardownError> {
            CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(crate::net::NetworkTeardownError::Remaining {
                resource: "a slot this test does not own".into(),
            })
        }
        (refuse_teardown, &CALLS)
    }};
}
#[cfg(test)]
pub(super) use refusing_teardown;

/// Expands to an in-place reset that refuses and the count of its calls, as
/// [`refusing_teardown`] does for teardown.
#[cfg(test)]
macro_rules! refusing_reset {
    () => {{
        static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        fn refuse_reset(_: &str, _: &crate::net::NetId, _: Option<&str>) -> Result<(), String> {
            CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err("a slot this test does not own".into())
        }
        (refuse_reset, &CALLS)
    }};
}
#[cfg(test)]
pub(super) use refusing_reset;

/// Expands to a retained-cache cleanup that refuses and the count of its
/// calls, as [`refusing_teardown`] does for teardown.
#[cfg(test)]
macro_rules! refusing_cleanup {
    () => {{
        static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        fn refuse_cleanup(
            _: &crate::net::SlotInfo,
        ) -> Result<(), crate::slot_pool::reset::SlotResetError> {
            CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(crate::slot_pool::reset::SlotResetError::External {
                message: "a slot this test does not own".into(),
                disposition: crate::slot_pool::reset::SlotResetDisposition::RetryCleanup,
            })
        }
        (refuse_cleanup, &CALLS)
    }};
}
#[cfg(test)]
pub(super) use refusing_cleanup;

pub(super) async fn reset_slot_with(
    pool: std::sync::Arc<NetworkPool>,
    slot_id: u32,
    teardown: fn(&str, &NetId, Option<&str>) -> Result<(), net::NetworkTeardownError>,
) -> ResetAttempt {
    reset_slot_with_in_place(
        pool,
        slot_id,
        teardown,
        net::reset_network_slot,
        neutralize_retained_cache_for_lease,
    )
    .await
}

pub(super) async fn reset_slot_with_in_place(
    pool: std::sync::Arc<NetworkPool>,
    slot_id: u32,
    teardown: fn(&str, &NetId, Option<&str>) -> Result<(), net::NetworkTeardownError>,
    reset_in_place: fn(&str, &NetId, Option<&str>) -> Result<(), String>,
    neutralize_cache: fn(&SlotInfo) -> Result<(), SlotResetError>,
) -> ResetAttempt {
    if pool.shutdown_token.is_cancelled() {
        return ResetAttempt::Done;
    }
    let Some(claim) = ResetClaim::acquire(&pool, slot_id) else {
        schedule_reset_retry(pool, slot_id);
        return ResetAttempt::Done;
    };
    let reset_started = Instant::now();
    let config = pool.config();
    let (record, reset_key, mutation_claim) = {
        let Ok(mut conn) = pool.db.lock() else {
            return ResetAttempt::Done;
        };
        let Ok(tx) = Transaction::deferred(&mut conn) else {
            return ResetAttempt::Done;
        };
        let record = match query_record_by_slot(&tx, slot_id) {
            Ok(Some(record)) => record,
            Ok(None) => {
                claim.disarm();
                return ResetAttempt::Done;
            }
            Err(error) => {
                tracing::warn!(slot_id, %error, "reset inventory unavailable; retry scheduled");
                return ResetAttempt::Done;
            }
        };
        if record.state != SlotState::Dirty && record.state != SlotState::Resetting {
            claim.disarm();
            return ResetAttempt::Done;
        }
        let mutation_claim = if record.info.sandbox_id.is_empty() {
            None
        } else {
            let Some(mutation_claim) = pool.try_claim_sandbox_mutation(&record.info.sandbox_id)
            else {
                tracing::debug!(
                    slot_id,
                    sandbox_id = %record.info.sandbox_id,
                    "network slot reset deferred while the sandbox mutation claim is held"
                );
                // The scheduler retries once the claim is released.
                return ResetAttempt::ClaimHeld {
                    sandbox_id: record.info.sandbox_id.clone(),
                };
            };
            Some(mutation_claim)
        };
        let reset_key = ResetKey::from_record(&record);
        let changed = match slots::reset::begin_reset(
            &tx,
            reset_key.slot_id,
            reset_key.generation,
            now_secs(),
        ) {
            Ok(changed) => changed,
            Err(error) => {
                tracing::error!(slot_id, error = %error, "failed to persist network slot reset claim");
                return ResetAttempt::Done;
            }
        };
        if changed == 0 {
            return ResetAttempt::Done;
        }
        if let Err(error) = tx.commit() {
            tracing::error!(slot_id, error = %error, "failed to commit network slot reset claim");
            return ResetAttempt::Done;
        }
        (record, reset_key, mutation_claim)
    };
    clear_stale_cleanup_reset_db_failures_for_slot(&pool, slot_id, &reset_key);
    clear_stale_transient_reset_failures_for_slot(&pool, slot_id, &reset_key);
    pool.mark_node_status_dirty();

    let reset_kind = if record.lease_kind == LeaseKind::Pooled && config.warm_pool_enabled() {
        LeaseKind::Pooled
    } else {
        LeaseKind::Ephemeral
    };
    tracing::info!(
        slot_id,
        generation = reset_key.generation,
        sandbox_id = ?reset_key.sandbox_id,
        reset_kind = ?reset_kind,
        lease_kind = ?record.lease_kind,
        previous_state = ?record.state,
        "network slot reset started"
    );
    if reset_kind == LeaseKind::Pooled
        && !pool.host_networking_built()
        && let Err(error) = host_ready_for_pool_fill_off_runtime(&config).await
    {
        tracing::warn!(
            slot_id,
            error = %error,
            retry_after_secs = POOL_FILL_RETRY_DELAY.as_secs(),
            "network slot reset deferred until host networking is ready"
        );
        schedule_reset_retry(pool, slot_id);
        return ResetAttempt::Done;
    }

    let previous_pod_netns = record.info.pod_netns.clone();
    let target_pod_netns = config.pod_netns_path.clone();
    let lease_info = record.info.clone();
    let sandbox_cache_dir = config.sandbox_cache_dir.clone();
    tracing::info!(
        slot_id,
        generation = reset_key.generation,
        sandbox_id = ?reset_key.sandbox_id,
        previous_pod_netns = ?previous_pod_netns,
        target_pod_netns = ?target_pod_netns,
        "network slot reset entering blocking teardown/setup phase"
    );
    let blocking_claim = (claim.clone(), mutation_claim.clone());
    let setup_pool = pool.clone();
    let result = pool.task_tracker.spawn_blocking(move || -> Result<(), SlotResetError> {
        let _claim = blocking_claim;
        if setup_pool.host_networking_built() {
            return Ok(());
        }
        assert_lease_process_stopped(&lease_info)?;
        neutralize_cache(&lease_info)?;
        assert_retained_cache_clean_for_lease(&sandbox_cache_dir, &lease_info)?;
        let net = NetId::from_slot(slot_id);
        let ns = net.ns();
        if reset_kind == LeaseKind::Ephemeral {
            teardown(&ns, &net, previous_pod_netns.as_deref())?;
            return Ok(());
        }

        if previous_pod_netns == target_pod_netns {
            if let Err(error) = reset_in_place(&ns, &net, target_pod_netns.as_deref()) {
                tracing::warn!(slot_id, error = %error, "in-place network slot reset failed; rebuilding slot");
                setup_pool.handoff_network_namespace_with(slot_id, lease_info.generation, SlotState::Resetting, target_pod_netns.as_deref(), teardown)?;
                net::setup_network(&ns, &net, target_pod_netns.as_deref())
                    .map_err(classify_network_setup_error)?;
            }
        } else {
            setup_pool.handoff_network_namespace_with(slot_id, lease_info.generation, SlotState::Resetting, target_pod_netns.as_deref(), teardown)?;
            net::setup_network(&ns, &net, target_pod_netns.as_deref())
                .map_err(classify_network_setup_error)?;
        }
        validate_slot_ready(slot_id, target_pod_netns.as_deref())
            .map_err(classify_slot_validation_error)
    })
    .await
    .map_err(|e| SlotResetError::TaskJoin(e.to_string()))
    .and_then(|result| result);

    // After the scrub, so the slot isn't left blank.
    let (result, ready) = match (result, reset_kind) {
        (Ok(()), LeaseKind::Pooled) => {
            let hold = (claim.clone(), mutation_claim.clone());
            match lock_ready(&pool, &hold, slot_id).await {
                Ok(conn) => (Ok(()), conn),
                Err(error) => (Err(error.into()), None),
            }
        }
        (result, _) => (result, None),
    };
    match result {
        Ok(()) => {
            tracing::info!(
                slot_id,
                generation = reset_key.generation,
                sandbox_id = ?reset_key.sandbox_id,
                elapsed_ms = reset_started.elapsed().as_millis() as u64,
                "network slot reset blocking phase complete"
            );
            let changed = {
                let conn = match reset_kind {
                    LeaseKind::Pooled => ready,
                    LeaseKind::Ephemeral => pool.db.lock().ok(),
                };
                let Some(conn) = conn else {
                    return ResetAttempt::Done;
                };
                let now = now_secs();
                let result = if reset_kind == LeaseKind::Pooled {
                    slots::reset::finish_pooled_reset(
                        &conn,
                        reset_key.slot_id,
                        reset_key.generation,
                        config.pod_netns_path.as_deref(),
                        now,
                    )
                } else {
                    slots::reset::finish_ephemeral_reset(
                        &conn,
                        reset_key.slot_id,
                        reset_key.generation,
                        now,
                    )
                };
                match result {
                    Ok(changed) => {
                        if changed > 0 {
                            // Dropped while pool.db is held, so a pass that
                            // lists the slot Ready can own it.
                            claim.disarm();
                            drop(claim);
                        }
                        changed
                    }
                    Err(error) => {
                        tracing::error!(
                            slot_id,
                            generation = reset_key.generation,
                            sandbox_id = ?reset_key.sandbox_id,
                            error = %error,
                            "failed to persist reset network slot"
                        );
                        schedule_reset_retry(pool.clone(), slot_id);
                        return ResetAttempt::Done;
                    }
                }
            };
            clear_cleanup_reset_db_failure(&pool, &reset_key);
            clear_transient_reset_failure(&pool, &reset_key);
            if changed == 0 {
                tracing::warn!(
                    slot_id,
                    generation = reset_key.generation,
                    sandbox_id = ?reset_key.sandbox_id,
                    elapsed_ms = reset_started.elapsed().as_millis() as u64,
                    "network slot reset completed but lease changed before ready transition"
                );
                return ResetAttempt::Done;
            }
            tracing::info!(
                slot_id,
                generation = reset_key.generation,
                sandbox_id = ?reset_key.sandbox_id,
                elapsed_ms = reset_started.elapsed().as_millis() as u64,
                "network slot reset completed"
            );
            pool.mark_node_status_dirty();
            pool.rebalance_ready_slots();
        }
        Err(error) => {
            tracing::warn!(
                slot_id,
                generation = reset_key.generation,
                sandbox_id = ?reset_key.sandbox_id,
                elapsed_ms = reset_started.elapsed().as_millis() as u64,
                error = %error,
                "network slot reset failed"
            );
            let Ok(conn) = pool.db.lock() else {
                return ResetAttempt::Done;
            };
            match error.disposition() {
                SlotResetDisposition::WaitForLeaseProcess => {
                    tracing::warn!(
                        slot_id,
                        error = %error,
                        retry_after_secs = POOL_FILL_RETRY_DELAY.as_secs(),
                        "network slot reset deferred while leased process is still alive"
                    );
                    match slots::reset::defer_reset(
                        &conn,
                        reset_key.slot_id,
                        reset_key.generation,
                        &error.to_string(),
                        now_secs(),
                    ) {
                        Ok(changed) if changed > 0 => {
                            clear_cleanup_reset_db_failure(&pool, &reset_key);
                            pool.mark_node_status_dirty();
                        }
                        Ok(_) => {
                            clear_cleanup_reset_db_failure(&pool, &reset_key);
                        }
                        Err(db_error) => {
                            tracing::error!(
                                slot_id,
                                generation = reset_key.generation,
                                sandbox_id = ?reset_key.sandbox_id,
                                error = %db_error,
                                "failed to persist live-process network slot reset deferral"
                            );
                        }
                    }
                    clear_transient_reset_failure(&pool, &reset_key);
                    schedule_reset_retry(pool.clone(), slot_id);
                }
                SlotResetDisposition::RetryCleanup => {
                    clear_transient_reset_failure(&pool, &reset_key);
                    let attempts = match record_cleanup_reset_failure(&conn, &reset_key) {
                        Ok(attempts) if attempts > 0 => {
                            clear_cleanup_reset_db_failure(&pool, &reset_key);
                            attempts
                        }
                        Ok(_) => {
                            clear_cleanup_reset_db_failure(&pool, &reset_key);
                            tracing::warn!(
                                slot_id,
                                generation = reset_key.generation,
                                sandbox_id = ?reset_key.sandbox_id,
                                "network slot reset retry skipped because lease changed before retry accounting"
                            );
                            return ResetAttempt::Done;
                        }
                        Err(db_error) => {
                            tracing::error!(
                                slot_id,
                                generation = reset_key.generation,
                                sandbox_id = ?reset_key.sandbox_id,
                                error = %db_error,
                                "failed to persist network slot reset retry attempt"
                            );
                            let attempts = record_cleanup_reset_db_failure(&pool, &reset_key);
                            if attempts >= MAX_SLOT_CLEANUP_RESET_RETRIES {
                                let quarantine_error = format!(
                                    "network slot reset retry accounting failed after {attempts} attempts; last reset error: {error}"
                                );
                                tracing::error!(
                                    slot_id,
                                    generation = reset_key.generation,
                                    sandbox_id = ?reset_key.sandbox_id,
                                    reset_attempts = attempts,
                                    "network slot reset retry accounting failures exhausted; quarantining slot"
                                );
                                match quarantine_resetting_slot_preserving_lease(
                                    &conn,
                                    &reset_key,
                                    &quarantine_error,
                                ) {
                                    Ok(changed) if changed > 0 => {
                                        clear_cleanup_reset_db_failure(&pool, &reset_key);
                                        pool.mark_node_status_dirty();
                                    }
                                    Ok(_) => {
                                        clear_cleanup_reset_db_failure(&pool, &reset_key);
                                        tracing::warn!(
                                            slot_id,
                                            generation = reset_key.generation,
                                            sandbox_id = ?reset_key.sandbox_id,
                                            "network slot reset retry accounting failed but lease changed before quarantine"
                                        );
                                    }
                                    Err(quarantine_db_error) => {
                                        tracing::error!(
                                            slot_id,
                                            generation = reset_key.generation,
                                            sandbox_id = ?reset_key.sandbox_id,
                                            error = %quarantine_db_error,
                                            "failed to persist network slot reset quarantine after retry accounting failures"
                                        );
                                        schedule_reset_retry(pool.clone(), slot_id);
                                    }
                                }
                            } else {
                                schedule_reset_retry(pool.clone(), slot_id);
                            }
                            return ResetAttempt::Done;
                        }
                    };
                    if attempts >= MAX_SLOT_CLEANUP_RESET_RETRIES {
                        let quarantine_error = format!(
                            "network slot reset exhausted cleanup retries after {attempts} attempts: {error}"
                        );
                        tracing::error!(
                            slot_id,
                            generation = reset_key.generation,
                            sandbox_id = ?reset_key.sandbox_id,
                            error = %error,
                            reset_attempts = attempts,
                            "network slot reset cleanup retries exhausted; quarantining slot"
                        );
                        match quarantine_resetting_slot_preserving_lease(
                            &conn,
                            &reset_key,
                            &quarantine_error,
                        ) {
                            Ok(changed) if changed > 0 => {
                                clear_cleanup_reset_db_failure(&pool, &reset_key);
                                pool.mark_node_status_dirty();
                            }
                            Ok(_) => {
                                clear_cleanup_reset_db_failure(&pool, &reset_key);
                            }
                            Err(db_error) => {
                                tracing::error!(
                                    slot_id,
                                    generation = reset_key.generation,
                                    sandbox_id = ?reset_key.sandbox_id,
                                    error = %db_error,
                                    "failed to persist network slot reset quarantine"
                                );
                                schedule_reset_retry(pool.clone(), slot_id);
                            }
                        }
                        return ResetAttempt::Done;
                    }
                    tracing::warn!(
                        slot_id,
                        error = %error,
                        reset_attempts = attempts,
                        max_reset_attempts = MAX_SLOT_CLEANUP_RESET_RETRIES,
                        retry_after_secs = POOL_FILL_RETRY_DELAY.as_secs(),
                        "network slot reset deferred until previous sandbox cleanup completes"
                    );
                    match slots::reset::defer_reset(
                        &conn,
                        reset_key.slot_id,
                        reset_key.generation,
                        &error.to_string(),
                        now_secs(),
                    ) {
                        Ok(changed) if changed > 0 => {
                            pool.mark_node_status_dirty();
                        }
                        Ok(_) => {
                            clear_cleanup_reset_db_failure(&pool, &reset_key);
                        }
                        Err(db_error) => {
                            tracing::error!(
                                slot_id,
                                generation = reset_key.generation,
                                sandbox_id = ?reset_key.sandbox_id,
                                error = %db_error,
                                "failed to persist transient network slot reset failure"
                            );
                        }
                    }
                    schedule_reset_retry(pool.clone(), slot_id);
                }
                SlotResetDisposition::RetryTransient => {
                    let attempts = record_transient_reset_failure(&pool, &reset_key);
                    if attempts >= MAX_SLOT_TRANSIENT_RESET_RETRIES {
                        let quarantine_error = format!(
                            "network slot reset exhausted transient retries after {attempts} attempts: {error}"
                        );
                        tracing::error!(
                            slot_id,
                            generation = reset_key.generation,
                            sandbox_id = ?reset_key.sandbox_id,
                            error = %error,
                            reset_attempts = attempts,
                            "network slot reset transient retries exhausted; quarantining slot"
                        );
                        match quarantine_resetting_slot_preserving_lease(
                            &conn,
                            &reset_key,
                            &quarantine_error,
                        ) {
                            Ok(changed) if changed > 0 => {
                                clear_transient_reset_failure(&pool, &reset_key);
                                pool.mark_node_status_dirty();
                            }
                            Ok(_) => {
                                clear_transient_reset_failure(&pool, &reset_key);
                            }
                            Err(db_error) => {
                                tracing::error!(
                                    slot_id,
                                    generation = reset_key.generation,
                                    sandbox_id = ?reset_key.sandbox_id,
                                    error = %db_error,
                                    "failed to persist network slot reset quarantine after transient retries"
                                );
                                schedule_reset_retry(pool.clone(), slot_id);
                            }
                        }
                        return ResetAttempt::Done;
                    }
                    tracing::warn!(
                        slot_id,
                        error = %error,
                        reset_attempts = attempts,
                        max_reset_attempts = MAX_SLOT_TRANSIENT_RESET_RETRIES,
                        retry_after_secs = POOL_FILL_RETRY_DELAY.as_secs(),
                        "network slot reset hit transient host networking error"
                    );
                    match slots::reset::defer_reset(
                        &conn,
                        reset_key.slot_id,
                        reset_key.generation,
                        &error.to_string(),
                        now_secs(),
                    ) {
                        Ok(changed) if changed > 0 => {
                            pool.mark_node_status_dirty();
                        }
                        Ok(_) => {
                            clear_cleanup_reset_db_failure(&pool, &reset_key);
                        }
                        Err(db_error) => {
                            tracing::error!(
                                slot_id,
                                generation = reset_key.generation,
                                sandbox_id = ?reset_key.sandbox_id,
                                error = %db_error,
                                "failed to persist transient network slot reset failure"
                            );
                        }
                    }
                    clear_cleanup_reset_db_failure(&pool, &reset_key);
                    schedule_reset_retry(pool.clone(), slot_id);
                }
                SlotResetDisposition::Quarantine => {
                    clear_transient_reset_failure(&pool, &reset_key);
                    match quarantine_resetting_slot(&conn, &reset_key, &error.to_string()) {
                        Ok(changed) if changed > 0 => {
                            clear_cleanup_reset_db_failure(&pool, &reset_key);
                            pool.mark_node_status_dirty();
                        }
                        Ok(_) => {
                            clear_cleanup_reset_db_failure(&pool, &reset_key);
                        }
                        Err(db_error) => {
                            tracing::error!(
                                slot_id,
                                generation = reset_key.generation,
                                sandbox_id = ?reset_key.sandbox_id,
                                error = %db_error,
                                "failed to persist network slot reset quarantine"
                            );
                            schedule_reset_retry(pool.clone(), slot_id);
                        }
                    }
                }
            }
        }
    }
    ResetAttempt::Done
}

pub(super) fn schedule_reset_retry(pool: std::sync::Arc<NetworkPool>, slot_id: u32) {
    pool.enqueue_reset(slot_id);
}

pub(super) fn record_cleanup_reset_db_failure(pool: &NetworkPool, reset_key: &ResetKey) -> u32 {
    let mut attempts = pool
        .cleanup_reset_db_failures
        .entry(reset_key.clone())
        .or_insert(0);
    *attempts += 1;
    *attempts
}

pub(super) fn clear_cleanup_reset_db_failure(pool: &NetworkPool, reset_key: &ResetKey) {
    pool.cleanup_reset_db_failures.remove(reset_key);
}

pub(super) fn clear_stale_cleanup_reset_db_failures_for_slot(
    pool: &NetworkPool,
    slot_id: u32,
    current_key: &ResetKey,
) {
    pool.cleanup_reset_db_failures
        .retain(|key, _| key.slot_id != slot_id || key == current_key);
}

pub(super) fn record_transient_reset_failure(pool: &NetworkPool, reset_key: &ResetKey) -> u32 {
    let mut attempts = pool
        .transient_reset_failures
        .entry(reset_key.clone())
        .or_insert(0);
    *attempts = attempts.saturating_add(1);
    *attempts
}

pub(super) fn clear_transient_reset_failure(pool: &NetworkPool, reset_key: &ResetKey) {
    pool.transient_reset_failures.remove(reset_key);
}

pub(super) fn clear_stale_transient_reset_failures_for_slot(
    pool: &NetworkPool,
    slot_id: u32,
    current_key: &ResetKey,
) {
    pool.transient_reset_failures
        .retain(|key, _| key.slot_id != slot_id || key == current_key);
}

pub(super) fn assert_lease_process_stopped(info: &SlotInfo) -> Result<(), SlotResetError> {
    assert_lease_process_stopped_with(info, lease_liveness(info))
}

pub(super) fn assert_lease_process_stopped_with(
    info: &SlotInfo,
    liveness: LeaseLiveness,
) -> Result<(), SlotResetError> {
    if liveness != LeaseLiveness::Gone {
        return Err(SlotResetError::RuntimeNotGone {
            slot: info.slot,
            generation: info.generation,
            sandbox_id: info.sandbox_id.clone(),
            liveness,
        });
    }
    Ok(())
}

pub(super) fn assert_retained_cache_clean_for_lease(
    sandbox_cache_dir: &Path,
    info: &SlotInfo,
) -> Result<(), SlotResetError> {
    if info.sandbox_id.is_empty() {
        return Ok(());
    }
    let cache_dir = sandbox_cache_dir.join(&info.sandbox_id);
    if let Some(path) = first_path_owned_by_uid(&cache_dir, info.sandbox_uid)
        .map_err(classify_cleanup_inspection_error)?
    {
        return Err(SlotResetError::CleanupPending {
            slot: info.slot,
            generation: info.generation,
            sandbox_id: info.sandbox_id.clone(),
            reason: CleanupPendingReason::RetainedOwnership {
                uid: info.sandbox_uid,
                path,
            }
            .into(),
        });
    }
    Ok(())
}

pub(super) fn neutralize_retained_cache_for_lease(info: &SlotInfo) -> Result<(), SlotResetError> {
    if info.sandbox_id.is_empty() {
        return Ok(());
    }
    crate::service::neutralize_retained_cache_owned_by_uid(&info.sandbox_id, info.sandbox_uid)
        .map(|_| ())
        .map_err(|error| SlotResetError::CleanupPending {
            slot: info.slot,
            generation: info.generation,
            sandbox_id: info.sandbox_id.clone(),
            reason: Box::new(error.into()),
        })
}

pub(super) use crate::cache_ownership::first_path_owned_by_uid;

pub(super) fn validate_slot_ready(
    slot_id: u32,
    pod_netns: Option<&str>,
) -> Result<(), SlotValidationError> {
    validate_slot_network(slot_id, pod_netns, true)
}

/// Validates a live leased sandbox's slot network after a `node-mgr` restart.
/// Unlike `validate_slot_ready`, this allows pre-upgrade ownerless `tap0`
/// devices on already-running Firecracker instances so in-place upgrades do not
/// mark healthy live sandboxes `Degraded`; `reset_namespace_links` upgrades
/// `tap0` ownership when the lease later terminates.
pub(super) fn validate_live_lease_slot(
    slot_id: u32,
    pod_netns: Option<&str>,
) -> Result<(), SlotValidationError> {
    validate_slot_network(slot_id, pod_netns, false)
}

fn validate_tap_ownership(
    slot_id: u32,
    tap_ownership: Option<net::TapOwnership>,
    require_tap_ownership: bool,
) -> Result<(), SlotValidationError> {
    let Some(tap_ownership) = tap_ownership else {
        return Err(SlotValidationError::Missing(format!(
            "missing namespace tap {}",
            net::TAP_DEVICE
        )));
    };
    if !require_tap_ownership {
        return Ok(());
    }
    let expected_uid = net::sandbox_uid_for_slot(slot_id);
    if tap_ownership.owner != Some(expected_uid) || tap_ownership.group != Some(expected_uid) {
        return Err(SlotValidationError::Invalid(format!(
            "namespace tap {} ownership {:?}:{:?} does not match slot uid/gid {}",
            net::TAP_DEVICE,
            tap_ownership.owner,
            tap_ownership.group,
            expected_uid
        )));
    }
    Ok(())
}

fn validate_slot_network(
    slot_id: u32,
    pod_netns: Option<&str>,
    require_tap_ownership: bool,
) -> Result<(), SlotValidationError> {
    let net = NetId::from_slot(slot_id);
    let ns = net.ns();
    if !net::ns_exists(&ns) {
        return Err(SlotValidationError::Missing(format!(
            "missing namespace {ns}"
        )));
    }
    if !net::try_link_exists_in(&net.sveth(), pod_netns)? {
        return Err(SlotValidationError::Missing(format!(
            "missing host-side interface {}",
            net.sveth()
        )));
    }
    if !net::try_host_route_exists_in(&net, pod_netns)? {
        return Err(SlotValidationError::Missing(format!(
            "missing route for {}",
            net.vpeer_ip_bare()
        )));
    }
    if pod_netns.is_none() {
        if net::try_root_default_route_uses_space_link()? {
            return Err(SlotValidationError::Invalid(
                "root default route points at a SPACE slot interface".to_string(),
            ));
        }
        if net::try_link_exists_in(&net.vpeer(), None)? {
            return Err(SlotValidationError::Invalid(format!(
                "namespace interface {} leaked into root namespace",
                net.vpeer()
            )));
        }
        if net::try_link_exists_in(net::TAP_DEVICE, None)? {
            return Err(SlotValidationError::Invalid(format!(
                "namespace tap {} leaked into root namespace",
                net::TAP_DEVICE
            )));
        }
    }
    if !net::try_link_exists_in(&net.vpeer(), Some(&ns))? {
        return Err(SlotValidationError::Missing(format!(
            "missing namespace interface {}",
            net.vpeer()
        )));
    }
    let tap_ownership = net::try_tap_ownership_in(net::TAP_DEVICE, Some(&ns))?;
    validate_tap_ownership(slot_id, tap_ownership, require_tap_ownership)?;
    let has_snat = crate::firewall::try_ns_has_snat(&ns).map_err(|source| {
        SlotValidationError::Probe(net::NetworkProbeError::Nft {
            detail: source.to_string(),
        })
    })?;
    let has_dnat = crate::firewall::try_ns_has_dnat(&ns).map_err(|source| {
        SlotValidationError::Probe(net::NetworkProbeError::Nft {
            detail: source.to_string(),
        })
    })?;
    if !has_snat || !has_dnat {
        return Err(SlotValidationError::Missing(
            "namespace sandbox nft rules are missing".to_string(),
        ));
    }
    // Only a new lease needs the current rules; see the reusable check.
    let validate_firewall = if require_tap_ownership {
        crate::firewall::validate_reusable_namespace_firewall_config
    } else {
        crate::firewall::validate_namespace_firewall_config
    };
    validate_firewall(&ns, &net.vpeer(), net::GUEST_IP).map_err(|error| match error {
        crate::firewall::FirewallValidationError::Inspect(source) => {
            SlotValidationError::Probe(net::NetworkProbeError::Nft {
                detail: source.to_string(),
            })
        }
        crate::firewall::FirewallValidationError::Missing(message) => {
            SlotValidationError::Invalid(message)
        }
        crate::firewall::FirewallValidationError::PackagedPolicy(source) => {
            SlotValidationError::PackagedPolicy(source)
        }
    })?;
    if !net::try_ns_sysctl_check(&ns, "net.ipv4.icmp_ratemask", net::NAMESPACE_ICMP_RATEMASK)? {
        return Err(SlotValidationError::Invalid(
            "namespace ICMP rate mask differs from packaged policy".to_string(),
        ));
    }
    if !net::try_ns_sysctl_check(&ns, "net.ipv4.ip_forward", "1")? {
        return Err(SlotValidationError::Invalid(
            "namespace IPv4 forwarding is not enabled".to_string(),
        ));
    }
    if !net::try_ns_sysctl_check(&ns, "net.ipv4.conf.tap0.rp_filter", "0")?
        || !net::try_ns_sysctl_check(&ns, "net.ipv4.conf.all.rp_filter", "0")?
    {
        return Err(SlotValidationError::Invalid(
            "namespace rp_filter is not disabled".to_string(),
        ));
    }
    if !net::try_ns_sysctl_check(&ns, "net.ipv4.conf.tap0.src_valid_mark", "0")?
        || !net::try_ns_sysctl_check(&ns, "net.ipv4.conf.all.src_valid_mark", "0")?
    {
        return Err(SlotValidationError::Invalid(
            "namespace src_valid_mark is not disabled".to_string(),
        ));
    }
    if !net::try_ns_sysctl_check(&ns, "net.mptcp.enabled", "0")? {
        return Err(SlotValidationError::Invalid(
            "namespace MPTCP is not disabled".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn validate_config(config: &NetworkPoolConfig) -> Result<(), String> {
    if config.max_slots == 0 {
        return Err("max_slots must be non-zero".to_string());
    }
    if config.max_slots > pplx_space_linux_ids::MAX_LINUX_NETWORK_SLOT + 1 {
        return Err("max_slots exceeds the six-digit slot namespace".to_string());
    }
    if config.max_slots > net::MAX_IPV4_NETWORK_SLOTS {
        return Err(format!(
            "max_slots exceeds IPv4 slot address capacity ({})",
            net::MAX_IPV4_NETWORK_SLOTS
        ));
    }
    if config.target_ready_slots > config.max_slots {
        return Err("network pool target must be <= max_slots".to_string());
    }
    if config.retained_ready_slots > config.max_slots {
        return Err("network pool retained_ready must be <= max_slots".to_string());
    }
    if config.retained_ready_slots < config.target_ready_slots {
        return Err("network pool retained_ready must be >= target".to_string());
    }
    if config.min_ready_slots > config.target_ready_slots {
        return Err("network pool min_ready must be <= target".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tap_ownership_tests {
    use super::*;

    #[test]
    fn ready_validation_requires_slot_uid_gid_while_live_lease_allows_ownerless_tap() {
        let slot_id = 42;
        let expected_uid = net::sandbox_uid_for_slot(slot_id);
        let ownerless = net::TapOwnership {
            owner: None,
            group: None,
        };
        let owned = net::TapOwnership {
            owner: Some(expected_uid),
            group: Some(expected_uid),
        };
        let wrong_group = net::TapOwnership {
            owner: Some(expected_uid),
            group: Some(expected_uid + 1),
        };

        assert!(matches!(
            validate_tap_ownership(slot_id, None, true),
            Err(SlotValidationError::Missing(_))
        ));
        assert!(matches!(
            validate_tap_ownership(slot_id, None, false),
            Err(SlotValidationError::Missing(_))
        ));
        assert!(matches!(
            validate_tap_ownership(slot_id, Some(ownerless), true),
            Err(SlotValidationError::Invalid(_))
        ));
        validate_tap_ownership(slot_id, Some(ownerless), false).unwrap();
        assert!(matches!(
            validate_tap_ownership(slot_id, Some(wrong_group), true),
            Err(SlotValidationError::Invalid(_))
        ));
        validate_tap_ownership(slot_id, Some(owned), true).unwrap();
        validate_tap_ownership(slot_id, Some(owned), false).unwrap();
    }
}
