//! Synthetic Postgres fixture for admission-time warm-pool claims: one org,
//! one template release, one enabled default-shape pool config, and a number
//! of ready slots, driven through the real Kubernetes substrate's pool store.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::{
    NewOrganization, NewUser, OrganizationPatch, UserRole, organizations, users,
};
use pplx_space_byte_size::MemorySize;
use pplx_space_cluster_pool::{ManualPoolConfigSpec, NewPoolSlot, WarmPoolStore};
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_db_test_fixtures::{TestDb, TestDbResult, pg_test_db_with_max_connections};
use pplx_space_execution_spec::VcpuCount;
use pplx_space_guest_process::IdempotencyKey;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::{CreateSandboxRequest, OperationId, SandboxOperationResponse};
use pplx_space_public_operation_store::operations;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_template_model::{
    TemplateDesiredState, TemplateId, TemplateName, TemplateTag, TemplateVisibility,
};
use pplx_space_template_release_store::registration;
use pplx_space_template_store::{
    release_tags,
    templates::{self, NewTemplate},
};
use uuid::Uuid;

use crate::controllers::{
    sandbox::SandboxController,
    substrate::{Substrate, kubernetes::KubernetesSubstrate},
};
use crate::public_sandbox_operations::CreateSandboxOperationPayload;
use crate::routes::public::error::PublicApiError;

/// The fixture's template. Unique, so no seeded release can shadow it.
pub(crate) const TEMPLATE: &str = "admission-pool";
pub(crate) const NAMESPACE: &str = "space";
pub(crate) const VCPU: u32 = 2;
pub(crate) const MEMORY_MIB: u32 = 1024;

/// A ready slot the fixture inserted.
pub(crate) struct FixtureSlot {
    pub(crate) id: Uuid,
    pub(crate) reserved_sandbox_id: SandboxId,
    pub(crate) pod_name: String,
    pub(crate) pod_uid: String,
    pub(crate) pod_ip: String,
    pub(crate) node_name: String,
}

pub(crate) struct AdmissionPoolFixture {
    pub(crate) db: TestDb,
    pub(crate) org_id: OrgId,
    pub(crate) user_id: UserId,
    pub(crate) release_id: Uuid,
    pub(crate) content_hash: ContentHash,
    pub(crate) slots: Vec<FixtureSlot>,
}

impl AdmissionPoolFixture {
    pub(crate) async fn new(ready_slots: usize) -> TestDbResult<Self> {
        Self::with_max_connections(ready_slots, 2).await
    }

    /// [`Self::new`] over a pool of `max_connections`, for tests that hold
    /// several transactions open at once.
    pub(crate) async fn with_max_connections(
        ready_slots: usize,
        max_connections: u32,
    ) -> TestDbResult<Self> {
        let db = pg_test_db_with_max_connections(max_connections).await?;
        let org_id = OrgId::new();
        let user_id = UserId::new();
        organizations::create_organization(
            &db.pool,
            NewOrganization {
                id: org_id,
                name: "Admission Pool Test".to_string(),
                slug: format!("admission-pool-{org_id}"),
                parent_id: None,
                theme_primary: None,
                theme_secondary: None,
                logo_url: None,
            },
        )
        .await?;
        users::create_user(
            &db.pool,
            NewUser {
                id: user_id,
                email: format!("admission-pool-{user_id}@example.com"),
                password_hash: "x".to_string(),
                display_name: "Admission Pool".to_string(),
                org_id,
                role: UserRole::Member,
            },
        )
        .await?;
        templates::insert_if_absent(
            &db.pool,
            NewTemplate {
                id: TemplateId::new(),
                name: TEMPLATE,
                description: None,
                org_id: None,
                visibility: TemplateVisibility::Generic,
                network_policy: &NetworkPolicyV1::deny_all(),
                desired_state: TemplateDesiredState::Present,
            },
        )
        .await?
        .ok_or("the fixture template is new")?;
        let content_hash = ContentHash::new(Digest::sha256([0x5a; 32]));
        let release_id = registration::insert_release(
            &mut *db.pool.acquire().await?,
            TEMPLATE,
            "fc",
            &content_hash.to_string(),
            None,
            None,
        )
        .await?
        .ok_or("the fixture release is new")?
        .id;
        release_tags::insert_if_absent(
            &db.pool,
            release_id,
            TEMPLATE,
            &TemplateTag::parse("latest")?,
        )
        .await?
        .then_some(())
        .ok_or("the fixture tag is new")?;
        let config_id = WarmPoolStore::upsert_manual_config(
            &mut *db.pool.acquire().await?,
            release_id,
            &ManualPoolConfigSpec {
                vcpu: VCPU as i32,
                memory_mib: MEMORY_MIB as i32,
                disk_mib: None,
                reset_disk_to_template_default: false,
                target_ready_slots: 4,
                refill_per_tick: 1,
                max_warming_slots: 1,
                namespace: NAMESPACE,
                enabled: true,
                encryptable: false,
            },
        )
        .await?;

        let store = WarmPoolStore::new(pplx_space_postgres_pool::Db::from(db.pool.clone()));
        let template_name = TemplateName::parse(TEMPLATE)?;
        let mut slots = Vec::with_capacity(ready_slots);
        for index in 0..ready_slots {
            let reserved_sandbox_id = SandboxId::new();
            let pod_name = format!("space-sbx-admission-{index}-g1");
            let pod_uid = format!("admission-pod-uid-{index}");
            let pod_ip = format!("10.90.0.{}", index + 10);
            let node_name = "admission-worker".to_string();
            let slot = store
                .insert_warming_slot(NewPoolSlot {
                    config_id,
                    template_release_id: release_id,
                    reserved_sandbox_id,
                    template_name: &template_name,
                    content_hash,
                    vcpu: VcpuCount::try_from_u32(VCPU)?,
                    memory: MemorySize::mib(u64::from(MEMORY_MIB))?,
                    pod_name: &pod_name,
                    pod_namespace: NAMESPACE,
                })
                .await?;
            store
                .mark_slot_ready(slot.id, &pod_uid, &pod_ip, &node_name)
                .await?;
            slots.push(FixtureSlot {
                id: slot.id,
                reserved_sandbox_id,
                pod_name,
                pod_uid,
                pod_ip,
                node_name,
            });
        }

        Ok(Self {
            db,
            org_id,
            user_id,
            release_id,
            content_hash,
            slots,
        })
    }

    /// A controller over the real Kubernetes substrate and this database.
    pub(crate) fn controller(&self) -> SandboxController {
        Self::controller_with(
            crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
                self.db.pool.clone(),
            ),
        )
    }

    pub(crate) fn controller_with(substrate: KubernetesSubstrate) -> SandboxController {
        SandboxController::new(Substrate::from_kubernetes(substrate))
    }

    /// A default-shape native create of the fixture template.
    pub(crate) fn request(&self) -> CreateSandboxRequest {
        CreateSandboxRequest {
            template: format!("{TEMPLATE}:latest")
                .parse()
                .expect("fixture template reference parses"),
            runtime: None,
            name: None,
            env: Default::default(),
            metadata: Default::default(),
            resources: None,
            network_policy: None,
            guest_config: None,
            auto_lifecycle: None,
            idle_timeout: None,
            idle_action: None,
        }
    }

    /// `POST /v1/sandboxes` as the route records it, with admission-time
    /// claiming on (`Some`) or off (`None`).
    pub(crate) async fn create(
        &self,
        pool_claims: Option<&SandboxController>,
        idempotency_key: &str,
        request: CreateSandboxRequest,
    ) -> Result<SandboxOperationResponse, PublicApiError> {
        self.create_with(
            pool_claims.map(|controller| super::NativeCreatePoolClaims {
                controller,
                inline: None,
            }),
            idempotency_key,
            request,
        )
        .await
    }

    /// [`Self::create`] with inline execution configured as given.
    pub(crate) async fn create_with(
        &self,
        pool_claims: Option<super::NativeCreatePoolClaims<'_>>,
        idempotency_key: &str,
        request: CreateSandboxRequest,
    ) -> Result<SandboxOperationResponse, PublicApiError> {
        super::create_native_sandbox_operation(
            &pplx_space_postgres_pool::Db::from(self.db.pool.clone()),
            self.org_id,
            self.user_id,
            &IdempotencyKey::parse(idempotency_key).expect("fixture idempotency key parses"),
            request,
            None,
            pplx_space_tenant::Tenant::Unset,
            pool_claims,
            None,
            None,
            pplx_space_public_api::limits::ResourceLimits::default(),
        )
        .await
    }

    /// `(state, claim_id)` of a fixture slot.
    pub(crate) async fn slot_state(&self, slot_id: Uuid) -> TestDbResult<(String, Option<Uuid>)> {
        let slot = self
            .slots
            .iter()
            .find(|slot| slot.id == slot_id)
            .ok_or("the slot is the fixture's")?;
        self.reserved_slot_state(slot.reserved_sandbox_id)
            .await?
            .ok_or_else(|| "the fixture slot exists".into())
    }

    /// The `(state, claim_id)` of the slot reserving `reserved_sandbox_id`.
    async fn reserved_slot_state(
        &self,
        reserved_sandbox_id: SandboxId,
    ) -> TestDbResult<Option<(String, Option<Uuid>)>> {
        let mut tx = self.db.pool.begin().await?;
        let slot = WarmPoolStore::lock_reserved_slot(&mut *tx, reserved_sandbox_id)
            .await?
            .map(|slot| (slot.state.as_str().to_string(), slot.claim_id));
        tx.commit().await?;
        Ok(slot)
    }

    /// How many of the release's slots are in `state`. The fixture inserted
    /// every slot of its release, which is its own, so these are all of them.
    pub(crate) async fn slot_count(&self, state: &str) -> TestDbResult<i64> {
        let mut count = 0;
        for slot in &self.slots {
            if let Some((slot_state, _)) =
                self.reserved_slot_state(slot.reserved_sandbox_id).await?
            {
                count += i64::from(slot_state == state);
            }
        }
        Ok(count)
    }

    /// The create's stored payload, read without claiming it: no read verb
    /// returns a create's payload, and production reads it only through the
    /// executors' claims.
    pub(crate) async fn payload(
        &self,
        operation_id: OperationId,
    ) -> TestDbResult<CreateSandboxOperationPayload> {
        let payload = pplx_space_public_operation_store::test_support::stored_payload(
            &self.db.pool,
            operation_id,
        )
        .await?
        .ok_or("the operation is recorded")?;
        Ok(serde_json::from_value(payload)?)
    }

    pub(crate) async fn target_id(&self, operation_id: OperationId) -> TestDbResult<String> {
        Ok(operations::fetch_admin(&self.db.pool, operation_id)
            .await?
            .ok_or("the operation is recorded")?
            .operation
            .target_id
            .ok_or("the operation has a target")?)
    }

    pub(crate) async fn create_operations(&self) -> TestDbResult<i64> {
        let recorded = operations::list_admin(
            &self.db.pool,
            operations::AdminOperationFilter {
                org_id: Some(self.org_id),
                state: None,
                kind: None,
                target_type: None,
                target_ids: None,
                limit: i64::MAX,
            },
        )
        .await?;
        Ok(i64::try_from(recorded.len())?)
    }

    pub(crate) async fn enable_org_encryption(&self) -> TestDbResult<()> {
        organizations::update_organization(
            &self.db.pool,
            self.org_id,
            OrganizationPatch {
                name: None,
                slug: None,
                theme_primary: None,
                theme_secondary: None,
                logo_url: None,
                snapshot_base_object_storage_uri: None,
                byok_enabled: Some(true),
            },
        )
        .await?
        .ok_or("the fixture org exists")?;
        Ok(())
    }
}
