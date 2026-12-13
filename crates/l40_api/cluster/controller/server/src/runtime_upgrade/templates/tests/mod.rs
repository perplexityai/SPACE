//! The template driver against a real Postgres, the compiled catalog's
//! initial environment (E0) and its certified upgrade target (E1), and an
//! in-memory object store.

use pplx_space_cluster_pool::{
    ManualPoolConfigSpec, PoolConfigOwner, ReleasePoolConfigWithCounts, WarmPoolStore,
};
use pplx_space_db_test_fixtures::{TestDb, try_pg_test_db_with_max_connections};
use pplx_space_execution_catalog::catalog::initial_environment_reference;
use pplx_space_postgres_pool::Db;
use pplx_space_runtime_environment_policy_store::{PolicyChange, PolicyChangeReason, set_default};
use pplx_space_runtime_upgrade_campaign_store::test_support::{CampaignSeed, insert_campaign};
use pplx_space_runtime_upgrade_campaign_store::{
    self as store, CampaignId, CampaignPhase, ItemCounts, PhaseChange,
};
use pplx_space_template_manifest::TemplateMetadata;
use pplx_space_template_release_store::test_support::MemoryReleaseObjects;
use pplx_space_template_test_fixtures::aged;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::super::{Drivers, Reconciler, ReconcilerConfig};
use super::*;

const BUCKET: &str = "templates-bucket";

/// The compiled catalog's initial environment and the target of its
/// certified upgrade edge.
fn environments() -> (
    Vec<CompiledEnvironment>,
    EnvironmentReference,
    EnvironmentReference,
) {
    let catalog = CompiledEnvironment::cached_for_architecture(Arch::X86_64)
        .expect("compiled catalog")
        .to_vec();
    let e0 = initial_environment_reference();
    let e1 = *catalog
        .iter()
        .find(|entry| entry.definition().reference() == e0)
        .expect("E0 is compiled")
        .upgrade_targets()
        .first()
        .expect("E0 has a certified upgrade target");
    (catalog, e0, e1)
}

/// A release for [`Fixture::releases`]: its template, the byte its hash is
/// made from, and its base's template and hash, if any.
type Build<'a> = (&'a str, u8, Option<(&'a str, &'a str)>);

/// The `sha256:` hash a release made from `byte` has.
fn release_hash(byte: u8) -> String {
    format!("sha256:{}", format!("{byte:02x}").repeat(32))
}

fn requirements(
    catalog: &[CompiledEnvironment],
    environment: EnvironmentReference,
) -> ExecutionMetadata {
    catalog
        .iter()
        .find(|entry| entry.definition().reference() == environment)
        .expect("compiled")
        .definition()
        .execution_requirements()
        .expect("requirements")
}

struct Fixture {
    db: TestDb,
    objects: Arc<MemoryReleaseObjects>,
    catalog: Vec<CompiledEnvironment>,
    e0: EnvironmentReference,
    e1: EnvironmentReference,
    /// The worker that reads twin metadata.
    worker: pplx_space_accounts::NodeId,
}

impl Fixture {
    async fn new() -> TestResult<Option<Self>> {
        let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
            return Ok(None);
        };
        // Twins need the `(template_name, hash)` index gone, as the contract
        // migration leaves the schema; a test that needs it recreates it.
        sqlx::query("DROP INDEX IF EXISTS idx_template_releases_template_name_hash_unique")
            .execute(&db.pool)
            .await?;
        // A worker that reads twin metadata, without which every campaign
        // holds (`nodes_dont_read_twins`).
        let worker = pplx_space_accounts::NodeId::new();
        pplx_space_node_test_fixtures::insert_ready_worker_node(&db.pool, worker).await?;
        let (catalog, e0, e1) = environments();
        worker_snapshot(
            &db.pool,
            worker,
            &[e0, e1],
            r#"{"reachable": true, "reads_twin_metadata": true}"#,
        )
        .await?;
        Ok(Some(Self {
            db,
            objects: Arc::new(MemoryReleaseObjects::default()),
            catalog,
            e0,
            e1,
            worker,
        }))
    }

    fn pool(&self) -> &PgPool {
        &self.db.pool
    }

    fn driver(&self) -> TemplateDriver {
        TemplateDriver::for_test(
            self.pool().clone(),
            Arc::clone(&self.objects) as Arc<dyn ReleaseObjects>,
            self.catalog.clone(),
        )
    }

    fn reconciler(&self) -> Reconciler {
        self.reconciler_with(Arc::clone(&self.objects) as Arc<dyn ReleaseObjects>)
    }

    /// A reconciler whose driver goes through `objects`.
    fn reconciler_with(&self, objects: Arc<dyn ReleaseObjects>) -> Reconciler {
        Reconciler::new(
            self.pool().clone(),
            Drivers::default().with(TemplateDriver::for_test(
                self.pool().clone(),
                objects,
                self.catalog.clone(),
            )),
            ReconcilerConfig {
                enabled: true,
                ..ReconcilerConfig::default()
            },
        )
    }

    async fn set_default(&self, environment: EnvironmentReference) -> TestResult {
        let mut tx = self.pool().begin().await?;
        set_default(
            &mut *tx,
            environment,
            &PolicyChange {
                actor: None,
                reason: PolicyChangeReason::new("test").expect("reason"),
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn template(&self, name: &str) -> TestResult {
        pplx_space_template_store::templates::insert_if_absent(
            self.pool(),
            pplx_space_template_store::templates::NewTemplate {
                id: pplx_space_template_model::TemplateId::new(),
                name,
                description: None,
                org_id: None,
                visibility: pplx_space_template_model::TemplateVisibility::Generic,
                network_policy: &Default::default(),
                desired_state: pplx_space_template_model::TemplateDesiredState::Present,
            },
        )
        .await?
        .ok_or_else(|| format!("template {name} is already registered"))?;
        Ok(())
    }

    /// [`Self::template`] of each of `names`.
    async fn templates(&self, names: &[String]) -> TestResult {
        for name in names {
            self.template(name).await?;
        }
        Ok(())
    }

    /// A release of `name` at a hash made from `byte`, bound to E0, with a
    /// storage location and its `metadata.json`, made from `base` when given.
    /// Its id is a [`Uuid::now_v7`], which ascends within one process, so
    /// releases are leased in the order they're made. The column default
    /// orders releases made in the same millisecond at random.
    async fn release(
        &self,
        name: &str,
        byte: u8,
        base: Option<(&str, &str)>,
    ) -> TestResult<(Uuid, String)> {
        self.release_at(name, release_hash(byte), base).await
    }

    /// [`Self::release`] of each of `builds`, the releases in one statement,
    /// with ids ascending in `builds`' order.
    async fn releases(&self, builds: &[Build<'_>]) -> TestResult<Vec<(Uuid, String)>> {
        let ids: Vec<Uuid> = builds.iter().map(|_| Uuid::now_v7()).collect();
        let names: Vec<&str> = builds.iter().map(|(name, _, _)| *name).collect();
        let hashes: Vec<String> = builds
            .iter()
            .map(|(_, byte, _)| release_hash(*byte))
            .collect();
        let execution = requirements(&self.catalog, self.e0);
        aged::releases_registered_in_order(
            self.pool(),
            &ids,
            &names,
            &hashes,
            &serde_json::to_value(&execution)?,
        )
        .await?;
        for ((id, (name, _, base)), hash) in ids.iter().zip(builds).zip(&hashes) {
            let location = self.publish(name, hash, *base)?;
            self.storage_location(*id, &location).await?;
        }
        Ok(ids.into_iter().zip(hashes).collect())
    }

    /// [`Self::release`] at `hash` as spelled, bare or `sha256:`.
    async fn release_at(
        &self,
        name: &str,
        hash: String,
        base: Option<(&str, &str)>,
    ) -> TestResult<(Uuid, String)> {
        let execution = requirements(&self.catalog, self.e0);
        let id = Uuid::now_v7();
        aged::release_registered_in_order(
            self.pool(),
            id,
            name,
            &hash,
            &serde_json::to_value(&execution)?,
        )
        .await?;
        let location = self.publish(name, &hash, base)?;
        self.storage_location(id, &location).await?;
        Ok((id, hash))
    }

    /// Register a release of `name` at `hash` as a build's registration
    /// does (`registration::insert_release`), recording `execution` as its
    /// execution metadata, and return its id. It has no storage location or
    /// documents yet. Its id is the column default's, so unlike
    /// [`Self::release`]'s it doesn't order the release among others made in
    /// the same millisecond.
    async fn register(
        &self,
        name: &str,
        hash: &str,
        execution: Option<&serde_json::Value>,
    ) -> TestResult<Uuid> {
        let mut tx = self.pool().begin().await?;
        let release = pplx_space_template_release_store::registration::insert_release(
            &mut *tx, name, "fc", hash, None, execution,
        )
        .await?
        .ok_or("the template exists and has no release at the hash")?
        .id;
        tx.commit().await?;
        Ok(release)
    }

    /// Record `location` as a storage location of `release`, owned as the
    /// release is.
    async fn storage_location(&self, release: Uuid, location: &str) -> TestResult<Uuid> {
        Ok(
            pplx_space_template_release_store::registration::insert_storage_location(
                self.pool(),
                release,
                None,
                location,
            )
            .await?
            .ok_or("the release exists")?
            .id,
        )
    }

    /// Put the `metadata.json` and `manifest.json` of `name` at `hash`, made
    /// from `base` when given, and return its storage location.
    fn publish(&self, name: &str, hash: &str, base: Option<(&str, &str)>) -> TestResult<String> {
        let execution = requirements(&self.catalog, self.e0);
        let prefix = format!("space/templates/{name}/{hash}");
        let mut document = TemplateMetadata {
            id: name.to_owned(),
            name: name.to_owned(),
            base: base.map_or_else(|| "scratch".to_owned(), |(base, _)| base.to_owned()),
            base_resolved: base.map(|(base, hash)| format!("{base}@{hash}")),
            ..TemplateMetadata::default()
        };
        document.set_execution_metadata(execution.clone());
        // Every pull reads the build's manifest.json too.
        let mut manifest = pplx_space_template_manifest::TemplateManifest::default();
        manifest.set_execution_metadata(execution);
        self.objects.put(
            BUCKET,
            &format!("{prefix}/manifest.json"),
            serde_json::to_vec(&manifest)?,
        );
        // A field this build doesn't model, as a newer builder might write.
        let mut document = serde_json::to_value(&document)?;
        document["carried_over"] = serde_json::json!({"by": "a newer builder"});
        self.objects.put(
            BUCKET,
            &format!("{prefix}/metadata.json"),
            serde_json::to_vec(&document)?,
        );
        Ok(format!("s3://{BUCKET}/{prefix}?region=us-east-1"))
    }

    async fn manual_pool(&self, release: Uuid) -> TestResult {
        self.manual_pool_of_shape(release, 2, 1024, 2).await
    }

    /// An enabled operator-managed pool of `release` in `space`, filling
    /// `target` slots of `vcpu` and `memory_mib`.
    async fn manual_pool_of_shape(
        &self,
        release: Uuid,
        vcpu: i32,
        memory_mib: i32,
        target: i32,
    ) -> TestResult {
        let mut tx = self.pool().begin().await?;
        WarmPoolStore::upsert_manual_config(
            &mut *tx,
            release,
            &ManualPoolConfigSpec {
                vcpu,
                memory_mib,
                disk_mib: None,
                reset_disk_to_template_default: false,
                target_ready_slots: target,
                refill_per_tick: 1,
                max_warming_slots: 1,
                namespace: "space",
                enabled: true,
                encryptable: false,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// The pool configs of `release`.
    async fn pools(&self, release: Uuid) -> TestResult<Vec<ReleasePoolConfigWithCounts>> {
        Ok(WarmPoolStore::new(Db::from(self.pool().clone()))
            .release_configs_with_counts(&[release])
            .await?)
    }

    async fn campaign(&self, phase: CampaignPhase, per_cluster: i64) -> TestResult<CampaignId> {
        Ok(insert_campaign(
            self.pool(),
            CampaignSeed {
                from: self.e0,
                to: self.e1,
                kind: CampaignKind::Templates,
                phase,
                per_node: 1,
                per_cluster,
                failure_budget: 2,
                include_running: false,
            },
        )
        .await?)
    }

    /// The twin of `name` at `hash` bound to E1, with its created_at.
    async fn twin(
        &self,
        name: &str,
        hash: &str,
    ) -> TestResult<Option<(Uuid, time::OffsetDateTime)>> {
        Ok(self
            .bound_to_e1(name, hash)
            .await?
            .map(|twin| (twin.id, twin.created_at)))
    }

    /// The release of `name` stored under exactly `hash` that is bound to E1.
    async fn bound_to_e1(
        &self,
        name: &str,
        hash: &str,
    ) -> TestResult<Option<pplx_space_template_release_store::registration::RegisteredRelease>>
    {
        Ok(
            pplx_space_template_release_store::registration::partition_release(
                self.pool(),
                name,
                hash,
                pplx_space_template_release_store::PartitionSelector {
                    environment: self.e1,
                    includes_unbound: false,
                },
                false,
            )
            .await?,
        )
    }

    async fn phase(&self, campaign: CampaignId) -> TestResult<String> {
        let record = store::get_record(self.pool(), campaign)
            .await?
            .ok_or("the campaign is readable")?;
        Ok(record.campaign.phase.as_str().to_owned())
    }

    async fn counts(&self, campaign: CampaignId) -> TestResult<ItemCounts> {
        Ok(store::item_counts(self.pool(), campaign).await?)
    }

    /// Ticks until every dispatch has finished.
    async fn tick(&self, reconciler: &Reconciler) {
        let _ = self.tick_report(reconciler).await;
    }

    /// Ticks until every dispatch has finished and returns the tick report.
    async fn tick_report(&self, reconciler: &Reconciler) -> super::super::TickReport {
        let report = reconciler.tick().await;
        reconciler.settle().await;
        report
    }
}

/// What [`HookedObjects`] does on a twin-metadata write of its template's
/// build.
enum OnWrite {
    /// Mark the template deleting, then write.
    MarkDeleting,
    /// Move the cluster default to this environment, then fail the write.
    MoveDefaultAndFail(EnvironmentReference),
    /// Register a worker that reports no twin support, then write.
    AddWorkerThatDoesntReadTwins,
}

/// The fixture's objects, with a race injected into the twin-metadata writes
/// of one template's build: the step between a twin's preparation and its
/// commit.
struct HookedObjects {
    inner: Arc<MemoryReleaseObjects>,
    pool: PgPool,
    template: &'static str,
    on_write: OnWrite,
}

#[async_trait]
impl ReleaseObjects for HookedObjects {
    async fn read_metadata(
        &self,
        target: &TwinMetadataTarget,
    ) -> Result<Vec<u8>, pplx_space_template_release_store::ObjectAccessError> {
        self.inner.read_metadata(target).await
    }

    async fn read_manifest(
        &self,
        target: &TwinMetadataTarget,
    ) -> Result<Vec<u8>, pplx_space_template_release_store::ObjectAccessError> {
        self.inner.read_manifest(target).await
    }

    async fn write_twin_metadata(
        &self,
        target: &TwinMetadataTarget,
        environment: EnvironmentReference,
        document: bytes::Bytes,
    ) -> Result<(), pplx_space_template_release_store::ObjectAccessError> {
        if !target
            .shared_metadata_key()
            .contains(&format!("/templates/{}/", self.template))
        {
            return self
                .inner
                .write_twin_metadata(target, environment, document)
                .await;
        }
        match self.on_write {
            OnWrite::MarkDeleting => {
                // A delete of the template is requested, as its operation
                // records it.
                let operation = pplx_space_public_api::OperationId::new();
                pplx_space_public_operation_store::operations::insert(
                    &self.pool,
                    pplx_space_public_operation_store::operations::NewOperation {
                        operation_id: operation,
                        org_id: pplx_space_accounts::OrgId::from_uuid(
                            pplx_space_db_test_fixtures::SEED_ORG_ID,
                        ),
                        actor_user_id: None,
                        api_product: "native",
                        kind: pplx_space_public_api::OperationKind::DeleteTemplate,
                        target_type: Some(&pplx_space_public_api::OperationTargetType::Template),
                        target_id: Some(self.template),
                        payload_json: serde_json::json!({}),
                        gc_after_days: 1,
                        traceparent: None,
                    },
                )
                .await
                .expect("request the template's delete");
                pplx_space_template_store::templates::mark_deleting(
                    &self.pool,
                    &pplx_space_template_model::TemplateName::parse(self.template)
                        .expect("a valid template name"),
                    None,
                    operation.as_uuid(),
                )
                .await
                .expect("mark the template deleting");
                self.inner
                    .write_twin_metadata(target, environment, document)
                    .await
            }
            OnWrite::MoveDefaultAndFail(to) => {
                let mut tx = self.pool.begin().await.expect("begin");
                set_default(
                    &mut *tx,
                    to,
                    &PolicyChange {
                        actor: None,
                        reason: PolicyChangeReason::new("roll back").expect("reason"),
                    },
                )
                .await
                .expect("move the default");
                tx.commit().await.expect("commit");
                Err(
                    pplx_space_template_release_store::ObjectAccessError::NotReleaseDirectory {
                        bucket: target.bucket().to_owned(),
                    },
                )
            }
            OnWrite::AddWorkerThatDoesntReadTwins => {
                pplx_space_node_test_fixtures::insert_ready_worker_node(
                    &self.pool,
                    pplx_space_accounts::NodeId::new(),
                )
                .await
                .expect("register a worker");
                self.inner
                    .write_twin_metadata(target, environment, document)
                    .await
            }
        }
    }
}

mod commit;
mod lineage;
mod storage;

/// Through the loop, a campaign gives each E0 release an E1 twin: the canary
/// moves one release and waits for an operator; resumed, it rolls through the
/// rest and completes. Each twin has its own E1 metadata.json, shares its
/// original's storage location, and has copies of its manual pools.
#[tokio::test(flavor = "multi_thread")]
async fn a_campaign_twins_every_release_canary_first() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let mut releases = Vec::new();
    for byte in 1..=3u8 {
        let release = fixture.release("seed", byte, None).await?;
        fixture.manual_pool(release.0).await?;
        releases.push(release);
    }
    let campaign = fixture.campaign(CampaignPhase::Canary, 2).await?;
    let reconciler = fixture.reconciler();

    // Held until E1 is the cluster default.
    fixture.tick(&reconciler).await;
    assert_eq!(fixture.counts(campaign).await?, ItemCounts::default());

    fixture.set_default(fixture.e1).await?;
    for _ in 0..3 {
        fixture.tick(&reconciler).await;
    }
    let counts = fixture.counts(campaign).await?;
    assert_eq!(
        (counts.done, counts.pending),
        (1, 2),
        "the canary moves one release"
    );
    assert_eq!(fixture.phase(campaign).await?, "canary");

    store::resume_campaign(
        &Db::from(fixture.pool().clone()),
        campaign,
        &PhaseChange::default(),
        false,
    )
    .await?;
    for _ in 0..4 {
        fixture.tick(&reconciler).await;
    }
    assert_eq!(fixture.counts(campaign).await?.done, 3);
    assert_eq!(fixture.phase(campaign).await?, "completed");

    for (original, hash) in &releases {
        let (twin, _) = fixture.twin("seed", hash).await?.expect("twin");
        let prefix = format!("space/templates/seed/{hash}");
        let document = fixture
            .objects
            .get(
                BUCKET,
                &format!("{prefix}/environments/{}/metadata.json", fixture.e1),
            )
            .expect("the twin's metadata.json");
        let raw: serde_json::Value = serde_json::from_slice(&document)?;
        assert_eq!(
            raw["carried_over"],
            serde_json::json!({"by": "a newer builder"}),
            "fields this build doesn't model carry over"
        );
        let document: TemplateMetadata = serde_json::from_slice(&document)?;
        assert_eq!(document.environment()?, Some(fixture.e1));
        assert_eq!(
            releases::storage_locations(fixture.pool(), twin).await?,
            releases::storage_locations(fixture.pool(), *original).await?
        );
        let pools = fixture
            .pools(twin)
            .await?
            .iter()
            .filter(|pool| pool.enabled && pool.managed_by == PoolConfigOwner::Manual)
            .count();
        assert_eq!(pools, 1, "the twin has its original's manual pool");
    }
    assert!(
        fixture
            .objects
            .writes()
            .iter()
            .all(|key| key.contains("/environments/")),
        "an original's metadata.json is never written"
    );
    Ok(())
}

/// A build registered under both hash spellings, each original with storage
/// and its own manual pools, gets one twin carrying each original's shapes,
/// with the newer original's settings for a shape both configure, whichever
/// original's item makes the twin.
#[tokio::test(flavor = "multi_thread")]
async fn a_twin_takes_the_pools_of_both_hash_spellings() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let hex = "07".repeat(32);
    // The older original, under the bare spelling, is leased first and makes
    // the twin.
    let (bare, _) = fixture.release_at("seed", hex.clone(), None).await?;
    let (canonical, _) = fixture
        .release_at("seed", format!("sha256:{hex}"), None)
        .await?;
    fixture.manual_pool_of_shape(bare, 2, 1024, 2).await?;
    fixture.manual_pool_of_shape(bare, 1, 512, 4).await?;
    fixture.manual_pool_of_shape(canonical, 2, 1024, 5).await?;
    fixture.manual_pool_of_shape(canonical, 4, 2048, 3).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    fixture.set_default(fixture.e1).await?;
    let reconciler = fixture.reconciler();
    for _ in 0..4 {
        fixture.tick(&reconciler).await;
    }
    assert_eq!(fixture.counts(campaign).await?.done, 2);
    assert_eq!(fixture.phase(campaign).await?, "completed");

    // The template's releases are stored under these two spellings only.
    let mut twins = Vec::new();
    for hash in [hex.clone(), format!("sha256:{hex}")] {
        twins.extend(
            fixture
                .bound_to_e1("seed", &hash)
                .await?
                .map(|twin| twin.id),
        );
    }
    assert_eq!(twins.len(), 1, "one twin serves both spellings");
    let mut pools: Vec<(i32, i32, i32)> = fixture
        .pools(twins[0])
        .await?
        .into_iter()
        .filter(|pool| pool.managed_by == PoolConfigOwner::Manual)
        .map(|pool| (pool.vcpu, pool.memory_mib, pool.target_ready_slots))
        .collect();
    pools.sort();
    assert_eq!(
        pools,
        vec![(1, 512, 4), (2, 1024, 5), (4, 2048, 3)],
        "each original's own shapes, and the newer one's settings where they share a shape"
    );
    Ok(())
}

/// A campaign paused mid-wave leases nothing more, however many ticks pass;
/// what was already done stays done.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_campaign_stays_paused() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    for byte in 1..=4u8 {
        fixture.release("seed", byte, None).await?;
    }
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;
    let before = fixture.counts(campaign).await?;
    assert!(before.done >= 1 && before.pending >= 1, "{before:?}");

    store::pause_campaign(
        &Db::from(fixture.pool().clone()),
        campaign,
        &PhaseChange::default(),
    )
    .await?;
    for _ in 0..4 {
        fixture.tick(&reconciler).await;
    }
    assert_eq!(fixture.phase(campaign).await?, "paused");
    assert_eq!(fixture.counts(campaign).await?, before);
    Ok(())
}

/// A rolling template campaign twins releases newest `version_created_at` first.
#[tokio::test(flavor = "multi_thread")]
async fn rolling_campaign_twins_newest_version_created_at_first() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("app").await?;
    let (r1, h1) = fixture.release("app", 1, None).await?;
    let (r2, h2) = fixture.release("app", 2, None).await?;
    let (r3, h3) = fixture.release("app", 3, None).await?;
    // Make r2 newest, r1 middle, r3 oldest (deliberately out of UUID order).
    for (id, secs_ago) in [(r2, 10.0_f64), (r1, 100.0), (r3, 200.0)] {
        sqlx::query(
            "UPDATE template_releases
             SET created_at = now() - make_interval(secs => $2)
             WHERE id = $1",
        )
        .bind(id)
        .bind(secs_ago)
        .execute(fixture.pool())
        .await?;
    }
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();

    // Tick 1 twins only r2 (newest).
    fixture.tick(&reconciler).await;
    assert!(fixture.twin("app", &h2).await?.is_some());
    assert!(fixture.twin("app", &h1).await?.is_none());
    assert!(fixture.twin("app", &h3).await?.is_none());

    // Tick 2 twins r1 (second newest).
    fixture.tick(&reconciler).await;
    assert!(fixture.twin("app", &h1).await?.is_some());
    assert!(fixture.twin("app", &h3).await?.is_none());

    // Tick 3 twins r3 (oldest).
    fixture.tick(&reconciler).await;
    assert!(fixture.twin("app", &h3).await?.is_some());
    assert_eq!(fixture.counts(campaign).await?.done, 3);
    Ok(())
}

/// Resumed and re-created template campaigns fast-complete or skip already-twinned
/// releases without consuming wave slots or burning reconciler ticks.
#[tokio::test(flavor = "multi_thread")]
async fn resumed_and_recreated_campaigns_skip_already_twinned_without_burning_ticks() -> TestResult
{
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("svc").await?;
    let mut all = Vec::new();
    for byte in 1..=4u8 {
        all.push(fixture.release("svc", byte, None).await?);
    }
    fixture.set_default(fixture.e1).await?;

    // 1. Resumed rolling campaign: run 1 tick (twins 1 release so done == 1),
    //    pause, pre-twin 2 of the remaining 3 pending releases into E1, then
    //    resume with per_cluster = 1.
    let resumed = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    let tick1 = fixture.tick_report(&reconciler).await;
    assert_eq!(tick1.leased, 1);
    assert_eq!(fixture.counts(resumed).await?.done, 1);
    store::pause_campaign(
        &Db::from(fixture.pool().clone()),
        resumed,
        &PhaseChange::default(),
    )
    .await?;
    let driver = fixture.driver();
    let helper = Campaign {
        id: resumed,
        from: fixture.e0,
        to: fixture.e1,
        kind: CampaignKind::Templates,
        phase: CampaignPhase::Rolling,
        max_in_flight_per_node: 1,
        max_in_flight_per_cluster: 1,
        failure_budget: 1,
        include_running: false,
        generation: 0,
    };
    // Pre-twin the 2 oldest pending releases (all[0], all[1]); leave all[2] untwinned
    // (all[3] was the newest and already twinned on tick 1).
    for (id, _) in &all[..2] {
        assert!(matches!(
            driver.move_release(&helper, *id).await,
            Ok(Moved::Done)
        ));
    }
    store::resume_campaign(
        &Db::from(fixture.pool().clone()),
        resumed,
        &PhaseChange::default(),
        false,
    )
    .await?;
    // One single tick fast-completes the 2 already-twinned pending items AND
    // leases & twins all[2] immediately!
    let report = fixture.tick_report(&reconciler).await;
    assert_eq!(
        report.leased, 1,
        "only the 1 untwinned release took a wave slot"
    );
    assert!(fixture.twin("svc", &all[2].1).await?.is_some());
    assert_eq!(fixture.counts(resumed).await?.done, 4);
    for (id, _) in &all[..2] {
        let item = store::test_support::item(fixture.pool(), resumed, *id)
            .await?
            .expect("item exists");
        assert_eq!((item.phase.as_str(), item.attempts), ("done", 0));
    }
    // Next tick completes the drained resumed campaign.
    fixture.tick(&reconciler).await;
    assert_eq!(fixture.phase(resumed).await?, "completed");

    // 2. Re-created campaign when ALL 4 releases are already twinned: completes
    //    on tick 1 without inserting or leasing any item (even in canary mode).
    let recreated_done = fixture.campaign(CampaignPhase::Canary, 1).await?;
    let report = fixture.tick_report(&reconciler).await;
    assert_eq!((report.inserted, report.leased), (0, 0));
    assert_eq!(fixture.phase(recreated_done).await?, "completed");

    // 3. Re-created canary campaign with 4 already-twinned + 1 new untwinned:
    //    tick 1 skips the 4 already-twinned releases and immediately twins the 1
    //    untwinned release as the canary.
    let (r5, h5) = fixture.release("svc", 5, None).await?;
    let recreated_canary = fixture.campaign(CampaignPhase::Canary, 1).await?;
    let report = fixture.tick_report(&reconciler).await;
    assert_eq!((report.inserted, report.leased), (1, 1));
    assert!(fixture.twin("svc", &h5).await?.is_some());
    assert_eq!(
        fixture.counts(recreated_canary).await?,
        ItemCounts {
            done: 1,
            ..ItemCounts::default()
        }
    );
    let _ = r5;
    Ok(())
}

/// A fresh, complete snapshot for `node` listing `usable`, with `node_ctl`
/// as its node-ctl document, as the node's publication records it.
async fn worker_snapshot(
    pool: &PgPool,
    node: pplx_space_accounts::NodeId,
    usable: &[EnvironmentReference],
    node_ctl: &str,
) -> TestResult {
    use pplx_space_node_status_store::{
        EnvironmentRefsWrite, LocalBackupReportedAt, NodeStatusPublication, upsert_from_publish,
    };
    let usable: Vec<String> = usable.iter().map(ToString::to_string).collect();
    let node_ctl: serde_json::Value = serde_json::from_str(node_ctl)?;
    upsert_from_publish(
        pool,
        &NodeStatusPublication {
            node_id: node,
            reported_window_secs: Some(60.0),
            scheduling_status: None,
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            node_ctl: Some(&node_ctl),
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at: LocalBackupReportedAt::Preserve,
            execution_inventory_status: Some("complete"),
            execution_policy: None,
            default_window_secs: 60.0,
            environment_refs: EnvironmentRefsWrite::Record {
                usable: &usable,
                known: &usable,
            },
        },
    )
    .await?;
    Ok(())
}
