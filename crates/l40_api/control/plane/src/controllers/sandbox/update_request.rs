//! The HTTP update path: `SandboxController::update` applies an
//! `UpdateSandboxRequest`, and `set_network_policy` writes its network policy
//! patch.

use super::{SandboxController, sandbox_store_db_error};
use crate::controllers::{ControllerError, db_contention_error};
use crate::models::{Sandbox, SandboxNetworkPolicyPatch, UpdateSandboxRequest};
use crate::reconcile_queue::{ReconcileRef, enqueue_sandbox_reconcile_and_trigger_tx};
#[cfg(test)]
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_auto_lifecycle::SandboxAutoLifecyclePatch;
use pplx_space_events::{SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventType};
use pplx_space_execution_spec::RuntimeKind;
use pplx_space_postgres_pool::Db;
use pplx_space_public_api_http::metrics::ErrorReason;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::{self as sandbox_store, FieldPatch};
use pplx_space_sbx_mgr_client::proto::UpdateRequest;
use pplx_space_state_reconciliation::{NetworkPolicyTarget, ReconcileReason};
#[cfg(test)]
use pplx_space_substrate::fetch_sandbox;

/// `UpdateSandboxRequest` has no spelling for "clear this override and
/// inherit the template default", so an absent field means *unchanged*.
/// `FieldPatch::Clear` becomes reachable when the request type grows an
/// `InheritTemplateDefault` arm for resources, as the network-policy and
/// auto-lifecycle patches already have.
fn to_field_patch(
    value: Option<u32>,
    field: &'static str,
) -> Result<FieldPatch<i32>, ControllerError> {
    Ok(
        super::lifecycle::requested_size_metrics::stored_resource(value, field)?
            .map_or(FieldPatch::Unchanged, FieldPatch::Set),
    )
}

impl SandboxController {
    pub async fn update(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
        req: UpdateSandboxRequest,
        expected_network_policy_generation: Option<u64>,
    ) -> Result<Option<u64>, ControllerError> {
        // Before any field is written, so a refused update changes nothing.
        if let Some(SandboxNetworkPolicyPatch::Set { policy }) = &req.network_policy {
            crate::controllers::ensure_no_egress_forward_rules(
                policy,
                ControllerError::bad_request,
            )?;
            crate::controllers::ensure_two_label_wildcard_domains_allowed(
                policy,
                ControllerError::bad_request,
            )?;
        }
        let mut network_policy_generation = None;
        if let Some(metadata) = req.metadata {
            sandbox_store::update_desired_state(
                db,
                id,
                sandbox_store::SandboxDesiredStatePatch {
                    metadata: Some(&metadata),
                    ..Default::default()
                },
            )
            .await
            .map_err(|err| {
                // `SandboxStoreError` wraps one transparent `DbError`, and
                // classifying that keeps the classification across the store
                // boundary.
                db_contention_error(
                    "failed to update sandbox metadata",
                    &sandbox_store_db_error(err),
                )
            })?;
        }

        if req.vcpu.is_some() || req.memory_mib.is_some() || req.pids_max.is_some() {
            let memory_mib = to_field_patch(req.memory_mib, "memory_mib")?;
            let mut client = self
                .control_runtime_client(db, sandbox, super::lifecycle::SandboxAction::Update)
                .await?;
            client
                .update_sandbox(UpdateRequest {
                    sandbox_id: id.to_string(),
                    vcpu: req.vcpu,
                    memory_mib: req.memory_mib,
                    pids_max: req.pids_max,
                    expected_current_owner: None,
                    owner: None,
                    process_env: Default::default(),
                    replace_process_env: false,
                })
                .await?;

            // vcpu on the row is the activation allocation. A live quota
            // reduction must not replace it and cap every later activation.
            // CPU quota and pids_max updates apply only to this execution.
            if req.memory_mib.is_some() {
                sandbox_store::update_desired_state(
                    db,
                    id,
                    sandbox_store::SandboxDesiredStatePatch {
                        memory_mib,
                        ..Default::default()
                    },
                )
                .await
                .map_err(|err| {
                    db_contention_error(
                        "failed to update sandbox resources",
                        &sandbox_store_db_error(err),
                    )
                })?;
            }
        }

        if let Some(patch) = req.auto_lifecycle {
            let policy = match patch {
                SandboxAutoLifecyclePatch::Set { policy } => policy,
                SandboxAutoLifecyclePatch::InheritTemplateDefault => {
                    let template = sandbox.template_id.as_deref().ok_or_else(|| {
                        ControllerError::bad_request(
                            "cannot inherit template auto lifecycle: sandbox has no template",
                        )
                    })?;
                    // `sandboxes` records no runtime, so this resolves as
                    // Firecracker, and a miss stays the plain not-found.
                    self.template_default_auto_lifecycle(
                        db,
                        template,
                        sandbox.content_hash.as_deref(),
                        RuntimeKind::Firecracker,
                        sandbox.org_id,
                    )
                    .await?
                }
            };
            self.set_auto_lifecycle_policy(db, sandbox, policy).await?;
        }

        if let Some(patch) = req.network_policy {
            network_policy_generation = Some(
                self.set_network_policy(db, sandbox, patch, expected_network_policy_generation)
                    .await?,
            );
        }

        if let Some(patch) = req.guest_config {
            self.set_guest_config(db, sandbox.id, patch).await?;
        }

        Ok(network_policy_generation)
    }

    pub async fn set_guest_config(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        patch: pplx_space_guest_config::GuestConfigPatch,
    ) -> Result<(), ControllerError> {
        use pplx_space_guest_config::{
            ObservedGuestCapabilities, PrivilegeElevation, SettingPatch::Set,
        };

        let mut tx = db
            .begin()
            .await
            .map_err(|err| db_contention_error("begin guest_config tx", &err))?;

        let locked = sandbox_store::row_locks::lock_lifecycle(&mut tx, sandbox_id)
            .await
            .map_err(|err| db_contention_error("lock sandbox row", &err))?;
        if locked.is_none() {
            return Err(ControllerError::not_found("sandbox not found"));
        }

        let existing = pplx_space_sandbox_store::guest_config::get(&mut tx, sandbox_id)
            .await
            .map_err(
                |pplx_space_sandbox_store::SandboxStoreError::Database(err)| {
                    db_contention_error("read guest_config", &err)
                },
            )?
            .ok_or_else(|| ControllerError::not_found("sandbox not found"))?;

        if let Some(profile) = &patch.confinement
            && !matches!(
                std::env::var("SPACE_POLICY_DISPATCH").as_deref(),
                Ok("1" | "drain")
            )
            && existing
                .sandbox_override
                .as_ref()
                .and_then(|c| c.confinement.as_ref())
                != Some(profile)
        {
            return Err(ControllerError::precondition_failed(
                "live confinement revisions require dispatch drain or enabled mode",
            ));
        }
        if let Some(profile) = &patch.confinement
            && !existing.sandbox_override.as_ref().is_some_and(|config| {
                config.maximum_confinement.is_some()
                    && config
                        .confinement
                        .as_ref()
                        .is_some_and(|old| profile.narrows(old))
            })
        {
            return Err(ControllerError::bad_request(
                "only bounded confinement reductions are allowed",
            ));
        }
        if existing
            .sandbox_override
            .as_ref()
            .is_some_and(pplx_space_guest_config::GuestConfigV1::has_confinement)
            && let Some(access) = &patch.access
            && (access.privilege_elevation.is_some_and(|p| {
                !matches!(
                    p,
                    Set {
                        value: PrivilegeElevation::Disabled,
                        ..
                    }
                )
            }) || access
                .ssh
                .is_some_and(|p| !matches!(p, Set { value, .. } if !value.state.is_enabled())))
        {
            return Err(ControllerError::bad_request(
                "confined sandboxes only accept explicit access revocations",
            ));
        }
        let capabilities = existing
            .guest_capabilities
            .clone()
            .unwrap_or_else(ObservedGuestCapabilities::default_hardware_vm_linux);
        pplx_space_guest_config::admit_guest_config_patch(&patch, capabilities.as_environment())
            .map_err(|err| ControllerError::bad_request(format!("guest_config rejected: {err}")))?;

        let mut next_override = existing.sandbox_override.clone().unwrap_or_default();
        next_override.apply_patch_at(patch, time::OffsetDateTime::now_utc());

        let persisted = (!next_override.is_empty()).then_some(&next_override);
        pplx_space_sandbox_store::guest_config::set_override(&mut tx, sandbox_id, persisted)
            .await
            .map_err(
                |pplx_space_sandbox_store::SandboxStoreError::Database(err)| {
                    db_contention_error("persist guest_config", &err)
                },
            )?
            .ok_or_else(|| ControllerError::not_found("sandbox not found"))?;

        crate::reconcile_queue::enqueue_sandbox_reconcile_and_trigger_tx(
            &mut tx,
            sandbox_id,
            &[crate::reconcile_queue::ReconcileRef::sandbox_desired_state(
                sandbox_id,
            )],
            crate::reconcile_queue::ReconcileReason::SandboxDesiredStateUpdated,
        )
        .await
        .map_err(|err| {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                error = %err,
                "failed to enqueue sandbox desired-state reconcile after guest_config update"
            );
            db_contention_error("enqueue guest_config reconcile", &err)
        })?;

        tx.commit()
            .await
            .map_err(|err| db_contention_error("commit guest_config tx", &err))?;

        Ok(())
    }

    pub async fn refresh_network_sources(
        &self,
        db: &Db,
        cursor: &mut Option<SandboxId>,
    ) -> Result<(), ControllerError> {
        if !self.live_network_policy {
            return Ok(());
        }
        let rows = sandbox_store::intent::policy_dependencies(
            db,
            *cursor,
            &self.egress_profiles.revisions()?,
            self.managed_by(),
        )
        .await
        .map_err(|e| db_contention_error("read network policy dependencies", &e))?;
        *cursor = rows.last().map(|row| row.id);
        for row in rows {
            let id = row.id;
            if let Err(error) = self.refresh_network_source(db, row).await {
                tracing::warn!(%id, %error, "network policy refresh deferred");
            }
        }
        Ok(())
    }

    async fn refresh_network_source(
        &self,
        db: &Db,
        row: sandbox_store::intent::PolicyDependency,
    ) -> Result<(), ControllerError> {
        let saved = row
            .sources
            .filter(|s| s.generation == row.network_policy_generation)
            .ok_or_else(|| {
                ControllerError::precondition_failed(
                    "network policy requires a fresh owner binding",
                )
            })?
            .0;
        let names =
            crate::egress_profiles::EgressProfileSelection::from_persisted(row.egress_profiles)
                .map_err(|e| ControllerError::internal(e.to_string()))?;
        let selected = self.egress_profiles.available(&names);
        let Some(sandbox) = sandbox_store::direct::sandbox_listing::by_id(db, row.id)
            .await
            .map_err(|e| db_contention_error("read dependent sandbox", &e))?
        else {
            return Ok(());
        };
        let patch = match saved.tenant {
            Some(policy) => SandboxNetworkPolicyPatch::Set { policy },
            None if sandbox.template_network_policy.is_some() => {
                SandboxNetworkPolicyPatch::InheritTemplateDefault
            }
            None => {
                return Err(ControllerError::precondition_failed(
                    "missing inherited template",
                ));
            }
        };
        let generation = u64::try_from(saved.generation)
            .map_err(|_| ControllerError::internal("invalid policy generation"))?;
        self.apply_network_policy(db, &sandbox, patch, Some(generation), &selected)
            .await?;
        Ok(())
    }

    pub async fn set_network_policy(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        patch: SandboxNetworkPolicyPatch,
        expected_generation: Option<u64>,
    ) -> Result<u64, ControllerError> {
        let profiles = crate::egress_profiles::load(db, sandbox.id).await?;
        let selected = self.egress_profiles.resolve(&profiles)?;
        self.apply_network_policy(db, sandbox, patch, expected_generation, &selected)
            .await
    }

    async fn apply_network_policy(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        patch: SandboxNetworkPolicyPatch,
        expected_generation: Option<u64>,
        selected: &crate::egress_profiles::EgressProfiles,
    ) -> Result<u64, ControllerError> {
        let policy_override = match patch {
            SandboxNetworkPolicyPatch::Set { policy } => Some(policy),
            SandboxNetworkPolicyPatch::InheritTemplateDefault => None,
        };
        let operation = if policy_override.is_some() {
            "set_override"
        } else {
            "inherit_template_default"
        };
        let sources = crate::egress_profiles::sources(
            policy_override.as_ref(),
            sandbox.template_network_policy_generation,
            selected,
        )?;
        let policy_override = crate::egress_profiles::compose_override(
            selected,
            policy_override,
            sandbox.template_network_policy.as_ref(),
        )?;
        let policy_override = crate::tls_interception_exemptions::compose(
            self.tls_interception_exemptions.as_ref(),
            policy_override,
            sandbox.template_network_policy.as_ref(),
        );
        if let Some(policy) = policy_override.as_ref() {
            crate::controllers::ensure_two_label_wildcard_domains_allowed(
                policy,
                ControllerError::bad_request,
            )?;
        }
        let base_details = || {
            let mut details = SandboxEventDetails::default()
                .operation(operation)
                .network_policy_source(if policy_override.is_some() {
                    "override"
                } else {
                    "template"
                });
            if let Some(expected_generation) = expected_generation {
                details =
                    details.expected_network_policy_generation(expected_generation.to_string());
            }
            details
        };
        SandboxEvent::new(
            sandbox.id,
            SandboxEventType::NetworkPolicyUpdateRequested,
            SandboxEventSource::Api,
        )
        .emit_with(base_details());
        let policy_override_json = policy_override
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| {
                let error = format!("failed to serialize network policy: {error}");
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::NetworkPolicyUpdateFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(base_details().error(error.clone()));
                ControllerError::internal(error)
            })?;

        let mut tx = db.begin().await.map_err(|err| {
            db_contention_error("failed to begin sandbox network policy update", &err)
        })?;
        let generation = sandbox_store::intent::set_network_policy_override(
            &mut tx,
            sandbox.id,
            policy_override_json,
            self.live_network_policy.then_some(&sources),
            expected_generation.map(|generation| generation as i64),
            self.managed_by(),
        )
        .await
        .map_err(|err| {
            let error = "failed to update sandbox network policy";
            let mapped = db_contention_error(error, &err);
            // Same rule as the enqueue arm below: the transaction has written
            // nothing on a lost race and the caller retries, so a
            // `NetworkPolicyUpdateFailed` event would record a transient
            // collision as a failed update on the sandbox's timeline.
            if !mapped.is_lock_contention() {
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::NetworkPolicyUpdateFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(base_details().error(error));
            }
            mapped
        })?;
        let Some(generation) = generation else {
            SandboxEvent::new(
                sandbox.id,
                SandboxEventType::NetworkPolicyUpdateFailed,
                SandboxEventSource::Api,
            )
            .emit_with(
                base_details()
                    .error("network policy generation conflict")
                    .routine(),
            );
            return Err(ControllerError::precondition_failed(
                "sandbox network_policy_generation does not match If-Match",
            )
            .with_error_reason(ErrorReason::GenerationMismatch));
        };

        let refs = [ReconcileRef::network_policy(NetworkPolicyTarget::sandbox(
            sandbox.id,
        ))];
        enqueue_sandbox_reconcile_and_trigger_tx(
            &mut tx,
            sandbox.id,
            &refs,
            ReconcileReason::SandboxNetworkPolicyUpdated,
        )
        .await
        .map_err(|error| {
            tracing::warn!(
                sandbox_id = %sandbox.id,
                %error,
                "failed to enqueue sandbox network policy reconcile"
            );
            // Classified like the `begin`, the `UPDATE`, and the `commit`
            // around it. This is an ordinary INSERT into a hot queue table, so
            // it takes a row lock and can lose the race like any other write —
            // and leaving it on a bare 500 made the *rest* of the
            // transaction's classification unreachable, which is the exact
            // failure `db_contention_error`'s own docs warn about.
            let mapped =
                db_contention_error("failed to enqueue sandbox network policy reconcile", &error);
            // No failure event on a lost race: nothing was written and the
            // caller retries, so `NetworkPolicyUpdateFailed` would misreport a
            // transient collision as a failed update. Matches the sibling
            // enqueue in `ports.rs`.
            if !mapped.is_lock_contention() {
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::NetworkPolicyUpdateFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(base_details().error(error.to_string()).logged_by_caller());
            }
            mapped
        })?;
        tx.commit().await.map_err(|error| {
            SandboxEvent::new(
                sandbox.id,
                SandboxEventType::NetworkPolicyUpdateFailed,
                SandboxEventSource::Api,
            )
            .emit_with(base_details().error(error.to_string()));
            db_contention_error("failed to commit sandbox network policy", &error)
        })?;
        SandboxEvent::new(
            sandbox.id,
            SandboxEventType::NetworkPolicyUpdateCompleted,
            SandboxEventSource::Api,
        )
        .emit_with(
            base_details()
                .network_policy_generation(generation.to_string())
                .result("desired_updated"),
        );

        Ok(u64::try_from(generation).unwrap_or(0))
    }
}

#[cfg(test)]
mod postgres_tests;
