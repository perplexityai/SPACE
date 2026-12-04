//! A release's storage locations and documents: which location serves,
//! encryption, and the execution metadata a build records.

use super::*;
use pplx_space_template_test_fixtures::{aged, other_release};

/// A release whose storage locations are encrypted under its owner's key is
/// still the campaign's to move but can't be yet: its item fails, counting
/// against the budget, rather than being skipped, so the campaign doesn't
/// complete as if it had moved it.
#[tokio::test(flavor = "multi_thread")]
async fn an_encrypted_release_fails_its_item() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let org = pplx_space_accounts_store::organizations::create_organization(
        fixture.pool(),
        pplx_space_accounts_store::NewOrganization {
            id: pplx_space_accounts::OrgId::new(),
            name: "owner".to_owned(),
            slug: "owner".to_owned(),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?
    .id
    .as_uuid();
    let master_key = pplx_space_byok_store::insert_active_master_key(
        fixture.pool(),
        pplx_space_accounts::OrgId::from_uuid(org),
        pplx_space_byok_model::KekProvider::InMemory,
        &pplx_space_byok_model::MasterKeyIdentifier::parse("owner-key")?,
    )
    .await?
    .ok_or("the organization already has an active master key")?;
    // The fixture's template is generic; it keeps that and takes the owner.
    pplx_space_template_store::templates::update_visibility(
        fixture.pool(),
        "seed",
        pplx_space_template_model::TemplateVisibility::Generic,
        Some(pplx_space_accounts::OrgId::from_uuid(org)),
    )
    .await?;
    // Registered once the template has its owner, so registration gives the
    // release that owner and its location takes the release's;
    // `Fixture::release` would leave both unowned.
    let hash = release_hash(1);
    let release = fixture
        .register(
            "seed",
            &hash,
            Some(&serde_json::to_value(requirements(
                &fixture.catalog,
                fixture.e0,
            ))?),
        )
        .await?;
    let connection_string = fixture.publish("seed", &hash, None)?;
    let location = pplx_space_template_release_store::registration::insert_storage_location(
        fixture.pool(),
        release,
        None,
        &connection_string,
    )
    .await?
    .ok_or("the release exists")?
    .id;
    // Registering the same location again, now naming the owner, returns the
    // existing location and keeps its owner, which the sidecar below must
    // share.
    let again = pplx_space_template_release_store::registration::insert_storage_location(
        fixture.pool(),
        release,
        Some(pplx_space_accounts::OrgId::from_uuid(org)),
        &connection_string,
    )
    .await?
    .ok_or("the release exists")?
    .id;
    assert_eq!(again, location);
    other_release::storage_location_encrypted_fields(
        fixture.pool(),
        location,
        pplx_space_accounts::OrgId::from_uuid(org),
        master_key,
    )
    .await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    let item = store::test_support::items(fixture.pool(), campaign)
        .await?
        .into_iter()
        .next()
        .ok_or("the campaign has an item")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "failed");
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("encrypted under its owner's key")),
        "{error:?}"
    );
    assert_eq!(fixture.twin("seed", &hash).await?, None);
    Ok(())
}

/// A release recording no execution metadata needs the build's
/// `manifest.json` too. When the location that served `metadata.json` lacks
/// it, a later location that has it serves it, as a pull would fall back.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_location_serves_the_manifest_the_first_lacks() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("legacy").await?;
    let hash = release_hash(3);
    let release = fixture.register("legacy", &hash, None).await?;
    // Older than the fixture's location, recorded before it: it serves
    // metadata.json, but no manifest.json.
    fixture
        .storage_location(
            release,
            &format!("s3://partial-bucket/space/templates/legacy/{hash}?region=us-east-1"),
        )
        .await?;
    let location = fixture.publish("legacy", &hash, None)?;
    fixture.storage_location(release, &location).await?;
    let prefix = format!("space/templates/legacy/{hash}");
    let document = serde_json::to_vec(&TemplateMetadata {
        id: "legacy".to_owned(),
        name: "legacy".to_owned(),
        base: "scratch".to_owned(),
        ..TemplateMetadata::default()
    })?;
    for bucket in ["partial-bucket", BUCKET] {
        fixture
            .objects
            .put(bucket, &format!("{prefix}/metadata.json"), document.clone());
    }
    fixture.objects.put(
        BUCKET,
        &format!("{prefix}/manifest.json"),
        b"{\"arch\": \"\"}".to_vec(),
    );
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    assert_eq!(fixture.counts(campaign).await?.done, 1);
    // The location without manifest.json can't serve a pull, so the twin
    // doesn't get it.
    let (twin, _) = fixture.twin("legacy", &hash).await?.expect("twin");
    assert_eq!(
        releases::storage_locations(fixture.pool(), twin).await?,
        vec![format!(
            "s3://{BUCKET}/space/templates/legacy/{hash}?region=us-east-1"
        )]
    );
    Ok(())
}

/// With the only location that serves the build's manifest.json refusing the
/// twin's write, no location can serve the twin: a location that serves
/// only metadata.json isn't enough, so no twin commits and the item retries.
#[tokio::test(flavor = "multi_thread")]
async fn no_twin_commits_without_a_location_serving_the_manifest() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (release, hash) = fixture.release("seed", 4, None).await?;
    fixture
        .storage_location(
            release,
            &format!("s3://partial-bucket/space/templates/seed/{hash}?region=us-east-1"),
        )
        .await?;
    let prefix = format!("space/templates/seed/{hash}");
    let document = fixture
        .objects
        .get(BUCKET, &format!("{prefix}/metadata.json"))
        .expect("the fixture's metadata.json");
    fixture.objects.put(
        "partial-bucket",
        &format!("{prefix}/metadata.json"),
        document,
    );
    fixture.objects.refuse_writes_to(BUCKET);
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;

    assert_eq!(fixture.twin("seed", &hash).await?, None);
    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "pending", "retried, not failed: {error:?}");
    let error = error.unwrap_or_default();
    assert!(
        error.contains("doesn't serve the build's manifest.json"),
        "{error}"
    );
    Ok(())
}

/// A location that accepts the twin's `metadata.json` but no longer serves
/// the build's own isn't given to the twin: a create resolved to the twin
/// would pull from it and find no build.
#[tokio::test(flavor = "multi_thread")]
async fn a_location_that_lost_the_build_isnt_the_twins() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (release, hash) = fixture.release("seed", 1, None).await?;
    let lost = format!("s3://lost-bucket/space/templates/seed/{hash}?region=us-east-1");
    fixture.storage_location(release, &lost).await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    assert_eq!(fixture.counts(campaign).await?.done, 1);
    let (twin, _) = fixture.twin("seed", &hash).await?.expect("twin");
    assert_eq!(
        releases::storage_locations(fixture.pool(), twin).await?,
        vec![format!(
            "s3://{BUCKET}/space/templates/seed/{hash}?region=us-east-1"
        )]
    );
    assert!(
        fixture
            .objects
            .get(
                "lost-bucket",
                &format!(
                    "space/templates/seed/{hash}/environments/{}/metadata.json",
                    fixture.e1
                ),
            )
            .is_none(),
        "nothing is written where the build is gone"
    );
    Ok(())
}

/// An unbound release counts as the initial environment's: a campaign from
/// E0 twins it, and one toward E0 finds it already there and adds no
/// initial-bound row beside it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unbound_release_is_the_initial_environments() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let hash = release_hash(1);
    let release = fixture.register("seed", &hash, None).await?;
    let location = fixture.publish("seed", &hash, None)?;
    fixture.storage_location(release, &location).await?;
    let driver = fixture.driver();
    let SubjectScan::Page(page) = driver
        .find_subjects(
            &Campaign {
                id: CampaignId(Uuid::now_v7()),
                from: fixture.e0,
                to: fixture.e1,
                kind: CampaignKind::Templates,
                phase: CampaignPhase::Rolling,
                max_in_flight_per_node: 1,
                max_in_flight_per_cluster: 1,
                failure_budget: 1,
                include_running: false,
                generation: 0,
            },
            ScanPlan {
                moves: true,
                inputs: 0,
            },
            None,
            10,
        )
        .await?
    else {
        panic!("expected a subject page");
    };
    assert_eq!(page.on_source, vec![release]);

    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;
    assert_eq!(fixture.counts(campaign).await?.done, 1);
    assert!(fixture.twin("seed", &hash).await?.is_some());

    let toward_e0 = Campaign {
        id: CampaignId(Uuid::now_v7()),
        from: fixture.e1,
        to: fixture.e0,
        kind: CampaignKind::Templates,
        phase: CampaignPhase::Rolling,
        max_in_flight_per_node: 1,
        max_in_flight_per_cluster: 1,
        failure_budget: 1,
        include_running: false,
        generation: 0,
    };
    let (twin, _) = fixture.twin("seed", &hash).await?.expect("twin");
    assert!(matches!(
        driver.move_release(&toward_e0, twin).await,
        Ok(Moved::Done)
    ));
    // Every release, summed over the population's groups.
    let rows: i64 = pplx_space_template_release_store::lookup::release_population(
        fixture.pool(),
        false,
        fixture.e0,
    )
    .await?
    .iter()
    .map(|group| group.template_releases)
    .sum();
    assert_eq!(rows, 2, "no initial-bound row beside the unbound one");
    Ok(())
}

/// A release whose oldest storage location doesn't serve its metadata.json is
/// read from the next one, as a pull would. The twin's document is written
/// beside every copy that takes it, and the twin gets only those locations: a
/// pull from any other, such as a copy that serves the build but refuses the
/// write, would find the source's document.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_storage_location_serves_when_the_first_doesnt() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let hash = release_hash(1);
    let release = fixture
        .register(
            "seed",
            &hash,
            Some(&serde_json::to_value(requirements(
                &fixture.catalog,
                fixture.e0,
            ))?),
        )
        .await?;
    // Older than the location that has the build, recorded before it, and
    // empty.
    fixture
        .storage_location(
            release,
            &format!("s3://empty-bucket/space/templates/seed/{hash}?region=us-east-1"),
        )
        .await?;
    let location = fixture.publish("seed", &hash, None)?;
    fixture.storage_location(release, &location).await?;
    // Newer, serving the build, and refusing the twin's document.
    fixture
        .storage_location(
            release,
            &format!("s3://read-only-bucket/space/templates/seed/{hash}?region=us-east-1"),
        )
        .await?;
    // It serves both of the build's documents, so only its refused write
    // keeps it from the twin.
    for document in ["metadata.json", "manifest.json"] {
        let shared = format!("space/templates/seed/{hash}/{document}");
        fixture.objects.put(
            "read-only-bucket",
            &shared,
            fixture
                .objects
                .get(BUCKET, &shared)
                .expect("the build's document"),
        );
    }
    fixture.objects.refuse_writes_to("read-only-bucket");
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    assert_eq!(fixture.counts(campaign).await?.done, 1);
    let (twin, _) = fixture.twin("seed", &hash).await?.expect("twin");
    assert_eq!(
        releases::storage_locations(fixture.pool(), twin).await?,
        vec![format!(
            "s3://{BUCKET}/space/templates/seed/{hash}?region=us-east-1"
        )],
        "the replica that refused the twin's document isn't the twin's"
    );
    assert!(
        fixture
            .objects
            .get(
                BUCKET,
                &format!(
                    "space/templates/seed/{hash}/environments/{}/metadata.json",
                    fixture.e1
                ),
            )
            .is_some()
    );
    Ok(())
}

/// A release recording no execution metadata anywhere, in its row or its
/// metadata.json, is resolved as template-manager resolves its architecture.
/// One recording none boots as x86_64 under the initial environment and gets
/// its twin; an aarch64 image fails rather than get an x86_64 binding it
/// can't boot.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_recording_no_execution_is_twinned_only_as_x86_64() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    let mut legacy = Vec::new();
    for (name, byte, arch) in [("plain", 1u8, None), ("arm", 2u8, Some("aarch64"))] {
        fixture.template(name).await?;
        let (release, hash) = fixture.release(name, byte, None).await?;
        aged::release_without_execution_metadata(fixture.pool(), release).await?;
        let prefix = format!("space/templates/{name}/{hash}");
        let document = TemplateMetadata {
            id: name.to_owned(),
            name: name.to_owned(),
            base: "scratch".to_owned(),
            arch: arch.map(str::to_owned),
            ..TemplateMetadata::default()
        };
        fixture.objects.put(
            BUCKET,
            &format!("{prefix}/metadata.json"),
            serde_json::to_vec(&document)?,
        );
        fixture.objects.put(
            BUCKET,
            &format!("{prefix}/manifest.json"),
            b"{\"arch\": \"\"}".to_vec(),
        );
        legacy.push((name, release, hash));
    }
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 2).await?;
    let reconciler = fixture.reconciler();
    for _ in 0..3 {
        fixture.tick(&reconciler).await;
    }

    let (_, plain, plain_hash) = &legacy[0];
    let (_, arm, arm_hash) = &legacy[1];
    assert!(fixture.twin("plain", plain_hash).await?.is_some());
    assert_eq!(fixture.twin("arm", arm_hash).await?, None);
    let pool = fixture.pool().clone();
    let outcome = |release: Uuid| {
        let pool = pool.clone();
        async move {
            let item = store::test_support::item(&pool, campaign, release)
                .await?
                .ok_or("the item is stored")?;
            TestResult::Ok((item.phase, item.last_error))
        }
    };
    assert_eq!(outcome(*plain).await?.0, "done");
    let (phase, error) = outcome(*arm).await?;
    assert_eq!(phase, "failed");
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("aarch64")),
        "{error:?}"
    );
    Ok(())
}

/// A build recording its execution metadata only in its `manifest.json` is
/// checked against that, as template-manager reads it, not against the
/// initial environment's: one whose manifest records an aarch64 guest fails
/// rather than be twinned as an x86_64 build.
#[tokio::test(flavor = "multi_thread")]
async fn a_build_recording_execution_only_in_its_manifest_is_checked_against_it() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let hash = release_hash(1);
    let release = fixture.register("seed", &hash, None).await?;
    let location = fixture.publish("seed", &hash, None)?;
    fixture.storage_location(release, &location).await?;
    let prefix = format!("space/templates/seed/{hash}");
    fixture.objects.put(
        BUCKET,
        &format!("{prefix}/metadata.json"),
        serde_json::to_vec(&TemplateMetadata {
            id: "seed".to_owned(),
            name: "seed".to_owned(),
            base: "scratch".to_owned(),
            ..TemplateMetadata::default()
        })?,
    );
    let mut execution = serde_json::to_value(requirements(&fixture.catalog, fixture.e0))?;
    execution["guest"]["architecture"] = serde_json::json!("aarch64");
    let mut manifest = pplx_space_template_manifest::TemplateManifest::default();
    manifest.set_execution_metadata(serde_json::from_value(execution)?);
    fixture.objects.put(
        BUCKET,
        &format!("{prefix}/manifest.json"),
        serde_json::to_vec(&manifest)?,
    );
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    assert_eq!(fixture.twin("seed", &hash).await?, None);
    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "failed", "{error:?}");
    // Refused by the cold-boot check against the manifest's execution, not
    // for some other reason a manifest-only build could fail.
    let error = error.unwrap_or_default();
    assert!(error.contains("doesn't cold boot under"), "{error}");
    Ok(())
}

/// An empty metadata.json is no metadata, as a node's pull reads it: the
/// build's execution metadata comes from its manifest, and the build is
/// twinned with a document carrying only the target's execution metadata.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_metadata_document_is_read_as_none() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let hash = release_hash(1);
    let release = fixture.register("seed", &hash, None).await?;
    let location = fixture.publish("seed", &hash, None)?;
    fixture.storage_location(release, &location).await?;
    let prefix = format!("space/templates/seed/{hash}");
    fixture
        .objects
        .put(BUCKET, &format!("{prefix}/metadata.json"), Vec::new());
    let mut manifest = pplx_space_template_manifest::TemplateManifest::default();
    manifest.set_execution_metadata(requirements(&fixture.catalog, fixture.e0));
    fixture.objects.put(
        BUCKET,
        &format!("{prefix}/manifest.json"),
        serde_json::to_vec(&manifest)?,
    );
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "done", "{error:?}");
    assert!(
        fixture.twin("seed", &hash).await?.is_some(),
        "the build gets its twin"
    );
    let document = fixture
        .objects
        .get(
            BUCKET,
            &format!("{prefix}/environments/{}/metadata.json", fixture.e1),
        )
        .expect("the twin's metadata.json");
    let document: TemplateMetadata = serde_json::from_slice(&document)?;
    assert_eq!(document.environment()?, Some(fixture.e1));
    Ok(())
}

/// A metadata.json whose schema version and execution metadata disagree, or
/// whose schema this build doesn't know, isn't rewritten for a twin.
#[test]
fn an_inconsistent_metadata_document_is_refused() {
    for document in [
        // Version 3 binds an environment, which this document lacks.
        serde_json::json!({"id": "seed", "name": "seed", "base": "scratch", "schema_version": 3}),
        serde_json::json!({"id": "seed", "name": "seed", "base": "scratch", "schema_version": 99}),
    ] {
        let parsed =
            super::metadata::TemplateDocument::parse(&serde_json::to_vec(&document).unwrap());
        assert!(matches!(parsed, Err(MoveError::Failed(_))), "{document}");
    }
}

/// A manifest is read as template-manager reads it: a legacy one, without a
/// `schema_version`, records no execution metadata; one whose
/// `schema_version` requires an `execution` block it lacks is refused rather
/// than taken as legacy.
#[test]
fn a_manifest_is_validated_before_its_execution_is_read() {
    assert!(matches!(
        metadata::manifest_execution(br#"{"arch": ""}"#),
        Ok(None)
    ));
    assert!(matches!(
        metadata::manifest_execution(br#"{"schema_version": 3, "arch": "x86_64"}"#),
        Err(MoveError::Failed(_))
    ));
    let mut manifest = pplx_space_template_manifest::TemplateManifest::default();
    manifest.set_execution_metadata(requirements(
        &environments().0,
        initial_environment_reference(),
    ));
    assert!(matches!(
        metadata::manifest_execution(&serde_json::to_vec(&manifest).expect("manifest")),
        Ok(Some(_))
    ));
}

/// A release recording the initial environment's runtime and guest but no
/// boot components, as builds did before components were recorded, is
/// twinned: its source stands for the initial environment's requirements, as
/// template-manager reads it, rather than failing the cold-boot check for the
/// components it never recorded.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_recorded_before_boot_components_is_twinned() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let mut execution = serde_json::to_value(requirements(&fixture.catalog, fixture.e0))?;
    let object = execution
        .as_object_mut()
        .expect("execution metadata is an object");
    object.remove("environment");
    object.insert("components".to_owned(), serde_json::json!([]));
    // Registered with that metadata, as a build recording no environment or
    // components registers it today; its documents are the fixture's.
    let hash = release_hash(1);
    let release = fixture.register("seed", &hash, Some(&execution)).await?;
    let location = fixture.publish("seed", &hash, None)?;
    fixture.storage_location(release, &location).await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "done", "{error:?}");
    assert!(fixture.twin("seed", &hash).await?.is_some());
    Ok(())
}

#[test]
fn a_custom_guest_kernel_release_requires_the_flag_and_preserves_its_kernel_on_e1() {
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::{ArtifactComponentKind, ArtifactComponentMetadata};

    let (catalog, _, e1_ref) = environments();
    let e0 = catalog.iter().find(|entry| entry.is_initial()).unwrap();
    let e1 = catalog
        .iter()
        .find(|entry| entry.definition().reference() == e1_ref)
        .unwrap();
    let stock_e0 = e0.definition().execution_requirements().unwrap();
    let custom_kernel = ArtifactComponentMetadata {
        kind: ArtifactComponentKind::Kernel,
        role: Some("boot".parse().unwrap()),
        version: Some("6.1.155-custom".parse().unwrap()),
        digest: Some(Digest::sha256([0x5a; 32])),
        format: Some("vmlinux".parse().unwrap()),
    };
    let custom_source = pplx_space_execution_spec::ExecutionMetadata::new(
        stock_e0.runtime().clone(),
        stock_e0.guest(),
        stock_e0.state_format().cloned(),
        vec![custom_kernel.clone()],
    )
    .unwrap();
    let mut source_meta = TemplateMetadata::default();
    source_meta.set_execution_metadata(custom_source.clone());
    let doc = metadata::TemplateDocument::parse(&serde_json::to_vec(&source_meta).unwrap())
        .ok()
        .unwrap();
    let Err(MoveError::Failed(disabled_err)) = doc.twin(e1, &custom_source, false) else {
        panic!("custom-kernel twinning must fail closed when disabled");
    };
    assert!(
        disabled_err.contains(crate::runtime_upgrade::CUSTOM_KERNEL_TWINS_ENABLED_ENV),
        "{disabled_err}"
    );
    assert!(matches!(
        doc.twin(e0, &custom_source, true),
        Err(MoveError::Failed(_))
    ));
    let twin = doc.twin(e1, &custom_source, true).ok().unwrap();
    let parsed = metadata::TemplateDocument::parse(&twin.document)
        .ok()
        .unwrap();
    let reread = parsed.execution().ok().flatten().unwrap();
    assert_eq!(reread.environment(), Some(e1_ref));
    assert_eq!(reread.runtime().version.as_str(), "1.17.0");
    assert_eq!(reread.components(), std::slice::from_ref(&custom_kernel));
}
