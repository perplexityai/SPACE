//! The restore dispatch fence around a user restore's Wake: fencing the
//! claimed execution, renewing the fence while the owner lives, confirming
//! ownership as the Wake is sent, and taking over an expired fence.

use super::*;
use pplx_space_sandbox_store::restore_dispatch_fence;

use super::super::restore_dispatch_fence::{FENCE_RENEW_INTERVAL, FENCE_TTL};

fn fence_ttl_secs() -> i64 {
    i64::try_from(FENCE_TTL.as_secs()).expect("fence TTL seconds fit i64")
}

impl K8sStore {
    /// Fence the active execution for the user restore `restore_lease_token`
    /// owns, in the execution claim's transaction, when the switch is on.
    pub(super) async fn fence_unsent_user_restore_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
    ) -> Result<(), SubstrateError> {
        if !self.restore_dispatch_fence.is_enabled() {
            return Ok(());
        }
        restore_dispatch_fence::fence_unsent_user_restore(
            &mut *tx,
            sandbox_id,
            restore_lease_token,
            fence_ttl_secs(),
        )
        .await
        .db_context("failed to fence the restore's unsent Wake")?;
        Ok(())
    }

    /// Renew the fence `restore_lease_token` holds every
    /// [`FENCE_RENEW_INTERVAL`] until the returned guard drops, while the
    /// switch is on. Renewal stops once a fence it has renewed is gone or has
    /// expired (the owner cleared it to send its Wake, a fenced takeover
    /// cleared or rebound it, or the owner missed its renewals for the whole
    /// TTL, after which a re-drive may have taken over); until the execution
    /// claim writes the fence there is nothing to renew.
    pub(crate) fn renew_unsent_user_restore_fence_until_dropped(
        &self,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
    ) -> Option<tokio_util::sync::DropGuard> {
        if !self.restore_dispatch_fence.is_enabled() {
            return None;
        }
        let stop = tokio_util::sync::CancellationToken::new();
        let pool = self.pool.clone();
        let stopped = stop.clone();
        tokio::spawn(async move {
            let mut renewed_once = false;
            loop {
                tokio::select! {
                    () = stopped.cancelled() => return,
                    () = tokio::time::sleep(FENCE_RENEW_INTERVAL) => {}
                }
                match restore_dispatch_fence::renew_unsent_user_restore_fence(
                    &pool,
                    sandbox_id,
                    restore_lease_token,
                    fence_ttl_secs(),
                )
                .await
                {
                    Ok(true) => renewed_once = true,
                    Ok(false) if renewed_once => return,
                    Ok(false) => {}
                    Err(error) => tracing::warn!(
                        %sandbox_id,
                        %error,
                        "failed to renew the restore's dispatch fence"
                    ),
                }
            }
        });
        Some(stop.drop_guard())
    }

    /// Whether the user restore `restore_lease_token` owns holds the fence on
    /// the sandbox's active execution of `generation`, and so owns its pod
    /// create, when the switch is on.
    pub(crate) async fn holds_restore_dispatch_fence(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        restore_lease_token: Uuid,
    ) -> Result<bool, SubstrateError> {
        if !self.restore_dispatch_fence.is_enabled() {
            return Ok(false);
        }
        restore_dispatch_fence::holds_fence(&self.pool, sandbox_id, generation, restore_lease_token)
            .await
            .db_context("failed to read the restore's dispatch fence")
    }

    /// Confirm, as the owner sends its Wake, that the sandbox is still
    /// `restoring` under `restore_lease_token`, or that its restore already
    /// activated in place on the execution of `generation` it was sent for,
    /// and clear its fence. Returns [`RestoreDispatch::TakenOver`] when
    /// another restore took the row over or it left `restoring` some other
    /// way: the Wake must not be sent.
    ///
    /// Holds the sandbox row lock the takeover also takes, so the two
    /// serialize: a takeover that commits first changes the token this checks,
    /// and one that comes second finds no fence to take.
    pub(crate) async fn confirm_user_restore_dispatch(
        &self,
        sandbox_id: SandboxId,
        generation: Option<i64>,
        restore_lease_token: Uuid,
    ) -> Result<RestoreDispatch, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start restore dispatch transaction")?;
        let dispatch = match restore_dispatch_fence::lock_dispatch_ownership(
            &mut tx,
            sandbox_id,
            restore_lease_token,
        )
        .await
        .db_context("failed to lock sandbox for restore dispatch")?
        {
            None => return Ok(RestoreDispatch::TakenOver),
            Some(true) => RestoreDispatch::Owned,
            Some(false) => match generation {
                Some(generation)
                    if restore_dispatch_fence::activated_in_place(
                        &mut tx,
                        sandbox_id,
                        generation,
                        restore_lease_token,
                    )
                    .await
                    .db_context("failed to read whether the restore activated in place")? =>
                {
                    RestoreDispatch::ActivatedInPlace
                }
                _ => return Ok(RestoreDispatch::TakenOver),
            },
        };
        restore_dispatch_fence::clear_for_dispatch(&mut tx, sandbox_id)
            .await
            .db_context("failed to clear the restore's dispatch fence")?;
        tx.commit()
            .await
            .db_context("failed to commit restore dispatch")?;
        Ok(dispatch)
    }

    /// Expire the fence `restore_lease_token` holds, in the transaction that
    /// rolls its claim back to `suspended` with the execution left active,
    /// when the switch is on, so a re-drive may take the row over at once
    /// rather than wait out the execution-age window.
    pub(super) async fn release_reverted_user_restore_fence_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
        rotated_token: Option<Uuid>,
    ) -> Result<(), SubstrateError> {
        if !self.restore_dispatch_fence.is_enabled() {
            return Ok(());
        }
        restore_dispatch_fence::release_reverted_user_restore_fence(
            &mut *tx,
            sandbox_id,
            restore_lease_token,
            rotated_token,
        )
        .await
        .db_context("failed to release a reverted restore's dispatch fence")?;
        Ok(())
    }

    /// Expire the fence `restore_lease_token` holds on a restore that stays
    /// `restoring` and sends no Wake, when the switch is on, so the next
    /// re-drive may take the restore over at once. Does nothing when the row
    /// no longer carries the token.
    pub(crate) async fn expire_unsent_user_restore_fence(
        &self,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
    ) -> Result<(), SubstrateError> {
        if !self.restore_dispatch_fence.is_enabled() {
            return Ok(());
        }
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start restore fence transaction")?;
        let owned = restore_dispatch_fence::lock_dispatch_ownership(
            &mut tx,
            sandbox_id,
            restore_lease_token,
        )
        .await
        .db_context("failed to lock sandbox for its restore fence")?;
        if owned == Some(true) {
            self.release_reverted_user_restore_fence_in(
                &mut tx,
                sandbox_id,
                restore_lease_token,
                None,
            )
            .await?;
        }
        tx.commit()
            .await
            .db_context("failed to commit restore fence transaction")
    }

    /// Take over the user restore of a markerless `restoring` row whose owner
    /// let its fence expire without sending its Wake, when the switch is on.
    /// With [`UnsentRestore::RestoringOrReverted`], also one whose owner
    /// rolled it back to `suspended` before its Wake, leaving the execution
    /// active.
    pub(super) async fn take_over_unsent_user_restore(
        &self,
        sandbox_id: SandboxId,
        unsent: UnsentRestore,
        policy_check: Option<pplx_space_sandbox_store::restore_lease::ImplicitWakePolicyCheck>,
    ) -> Result<Option<pplx_space_sandbox_store::restore_lease::RestoreClaimRow>, SubstrateError>
    {
        if !self.restore_dispatch_fence.is_enabled() {
            return Ok(None);
        }
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start restore takeover transaction")?;
        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(None);
        }
        if let Some(policy_check) = policy_check {
            pplx_space_sandbox_store::restore_lease::check_implicit_wake_policy_in(
                &mut tx,
                sandbox_id,
                policy_check,
            )
            .await
            .map_err(|error| {
                restore_claim_error("failed to check implicit wake policy for takeover", error)
            })?;
        }
        let mut claim = restore_dispatch_fence::take_over_unsent_user_restore(
            &mut tx,
            sandbox_id,
            recovery_lease_ttl_secs(),
            Uuid::now_v7(),
        )
        .await
        .db_context("failed to take over an unsent restore")?;
        if claim.is_none() && unsent == UnsentRestore::RestoringOrReverted {
            claim = restore_dispatch_fence::take_over_reverted_user_restore(
                &mut tx,
                sandbox_id,
                recovery_lease_ttl_secs(),
                Uuid::now_v7(),
                fence_ttl_secs(),
            )
            .await
            .db_context("failed to take over a reverted unsent restore")?;
        }
        tx.commit()
            .await
            .db_context("failed to commit restore takeover")?;
        if let Some(claim) = &claim {
            tracing::info!(
                %sandbox_id,
                claimed_from = %claim.lifecycle,
                "took over a restore whose owner stopped renewing its unsent Wake's fence"
            );
        }
        Ok(claim)
    }
}

/// What [`K8sStore::confirm_user_restore_dispatch`] found as the owner of a
/// user restore came to send its Wake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RestoreDispatch {
    /// The row is still `restoring` under the owner's token.
    Owned,
    /// The node reported the runtime the owner's pod activated, which moved
    /// the row out of `restoring` and cleared its token; no other restore
    /// took it over. The Wake reaches that runtime.
    ActivatedInPlace,
    /// Another restore took the row over, or it left `restoring` some other
    /// way: the Wake must not be sent.
    TakenOver,
}

impl RestoreDispatch {
    /// Whether the owner may send its Wake.
    pub(crate) const fn may_send(self) -> bool {
        !matches!(self, Self::TakenOver)
    }
}

/// Which unsent user restores [`K8sStore::take_over_unsent_user_restore`]
/// may take over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnsentRestore {
    /// Only a row still `restoring`: the markerless lease claim, which keeps
    /// the lifecycle.
    Restoring,
    /// A row still `restoring`, or one its owner rolled back to `suspended`:
    /// the user restore claim, which takes either.
    RestoringOrReverted,
}
