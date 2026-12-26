//! Derived builds and their bases: base-first order, deep lineages, cycles,
//! and a base that can't move or goes away.

use super::*;
use pplx_space_template_test_fixtures::aged;

/// A derived template's twin is made after its base's, even when the derived
/// release is leased first: its item makes the base's twin, and the base's own
/// item then finds it in place and ends done.
#[tokio::test(flavor = "multi_thread")]
async fn a_derived_template_is_twinned_after_its_base() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("base").await?;
    fixture.template("derived").await?;
    // Registered after its base, so it's newer and the canary leases it first.
    let (base, base_hash) = fixture.release("base", 0x0b, None).await?;
    let (derived, derived_hash) = fixture
        .release("derived", 0x0d, Some(("base", &base_hash)))
        .await?;
    assert!(base < derived);
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Canary, 1).await?;
    let reconciler = fixture.reconciler();
    for _ in 0..3 {
        fixture.tick(&reconciler).await;
    }

    let (_, base_created) = fixture.twin("base", &base_hash).await?.expect("base twin");
    let (_, derived_created) = fixture
        .twin("derived", &derived_hash)
        .await?
        .expect("derived twin");
    assert!(
        base_created < derived_created,
        "the base's twin comes first"
    );

    store::resume_campaign(
        &Db::from(fixture.pool().clone()),
        campaign,
        &PhaseChange::default(),
        false,
    )
    .await?;
    for _ in 0..3 {
        fixture.tick(&reconciler).await;
    }
    assert_eq!(fixture.counts(campaign).await?.done, 2);
    assert_eq!(fixture.phase(campaign).await?, "completed");
    let _ = base;
    Ok(())
}

/// Builds don't cap a lineage's depth, so a deep one moves too, even when its
/// deepest descendant is leased first: its item twins every base on the way,
/// and each base's own item then finds its twin in place.
#[tokio::test(flavor = "multi_thread")]
async fn a_deep_lineage_is_twinned_from_its_deepest_descendant() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    // Deeper than any real lineage: the walk is iterative, so depth costs
    // no stack.
    const DEPTH: u8 = 24;
    let name = |level: u8| format!("level-{level}");
    let hash = |level: u8| format!("sha256:{}", format!("{:02x}", level + 1).repeat(32));
    // Root first, deepest last so the deepest descendant is newest and leased first.
    let levels: Vec<u8> = (0..DEPTH).collect();
    let names: Vec<String> = levels.iter().map(|level| name(*level)).collect();
    fixture.templates(&names).await?;
    let bases: Vec<Option<(String, String)>> = levels
        .iter()
        .map(|level| level.checked_sub(1).map(|base| (name(base), hash(base))))
        .collect();
    let builds: Vec<Build<'_>> = levels
        .iter()
        .zip(&names)
        .zip(&bases)
        .map(|((level, name), base)| {
            (
                name.as_str(),
                level + 1,
                base.as_ref()
                    .map(|(name, hash)| (name.as_str(), hash.as_str())),
            )
        })
        .collect();
    for (level, (_, made)) in levels.iter().zip(fixture.releases(&builds).await?) {
        assert_eq!(made, hash(*level));
    }
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture
        .campaign(CampaignPhase::Canary, i64::from(DEPTH))
        .await?;
    let reconciler = fixture.reconciler();

    // The canary leases one item, the deepest descendant's, which makes
    // every twin.
    fixture.tick(&reconciler).await;
    let mut twins = Vec::new();
    let mut created = Vec::new();
    for level in 0..DEPTH {
        let (twin, at) = fixture
            .twin(&name(level), &hash(level))
            .await?
            .ok_or_else(|| format!("level {level} has no twin after the first lease"))?;
        twins.push(twin);
        created.push(at);
    }
    // Root first: each base's twin committed before its derived build's.
    for level in 1..usize::from(DEPTH) {
        assert!(
            created[level - 1] < created[level],
            "level {} was twinned before its base",
            level
        );
    }
    let counts = fixture.counts(campaign).await?;
    assert_eq!(
        (counts.done, counts.pending),
        (1, u64::from(DEPTH) - 1),
        "one item made the lineage's twins"
    );
    let written = fixture.objects.writes();
    assert_eq!(
        written.len(),
        usize::from(DEPTH),
        "each twin's metadata.json, once: {written:?}"
    );

    // The bases' own items need nothing of each other, so once resumed
    // the campaign leases them all at once rather than one a tick.
    store::resume_campaign(
        &Db::from(fixture.pool().clone()),
        campaign,
        &PhaseChange::default(),
        false,
    )
    .await?;
    let mut ticks = 0;
    while ticks < 3 * usize::from(DEPTH) && fixture.phase(campaign).await? != "completed" {
        fixture.tick(&reconciler).await;
        ticks += 1;
    }
    assert_eq!(fixture.phase(campaign).await?, "completed");
    assert!(
        ticks <= 3,
        "the resumed campaign took {ticks} ticks to complete"
    );
    let counts = fixture.counts(campaign).await?;
    assert_eq!(
        (counts.done, counts.failed, counts.skipped),
        (u64::from(DEPTH), 0, 0)
    );
    // Only the deepest descendant took a lease; the 23 bases fast-completed
    // without consuming a wave slot or lease attempt.
    let leases: i64 = store::test_support::items(fixture.pool(), campaign)
        .await?
        .iter()
        .map(|item| item.attempts)
        .sum();
    assert_eq!(leases, 1);
    // Each found the twin the first item made, and wrote no metadata of its
    // own.
    // Every release is a level's, stored under either spelling of its digest.
    let mut on_target = 0;
    for level in 0..DEPTH {
        let hash = hash(level);
        let bare = hash.trim_start_matches("sha256:").to_owned();
        for spelling in [hash, bare] {
            if fixture
                .bound_to_e1(&name(level), &spelling)
                .await?
                .is_some()
            {
                on_target += 1;
            }
        }
    }
    assert_eq!(on_target, DEPTH, "one twin per level");
    for level in 0..DEPTH {
        let (twin, _) = fixture
            .twin(&name(level), &hash(level))
            .await?
            .ok_or_else(|| format!("level {level} lost its twin"))?;
        assert_eq!(twin, twins[usize::from(level)], "level {level}");
    }
    assert_eq!(
        fixture.objects.writes(),
        written,
        "the bases' own items wrote no metadata"
    );
    Ok(())
}

/// A build whose `base_resolved` names its own release is a corrupt lineage,
/// like a longer cycle: its item fails on the first lease, with no twin.
#[tokio::test(flavor = "multi_thread")]
async fn a_build_naming_itself_as_its_base_fails() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("selfie").await?;
    let own_hash = format!("sha256:{}", "11".repeat(32));
    let (release, hash) = fixture
        .release("selfie", 0x11, Some(("selfie", &own_hash)))
        .await?;
    assert_eq!(hash, own_hash);
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, attempts) = (item.phase, item.attempts);
    assert_eq!((phase.as_str(), attempts), ("failed", 1));
    assert_eq!(fixture.twin("selfie", &hash).await?, None);
    Ok(())
}

/// A base that can't be moved fails its derived build's item, which names the
/// base: no later lease moves the base either.
#[tokio::test(flavor = "multi_thread")]
async fn a_base_that_cant_move_fails_its_derived_item() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("child").await?;
    fixture.template("base").await?;
    // The base first (older) and child second (newer), so the child is leased first.
    // The base records no execution metadata and is an aarch64 image, which
    // the target can't run.
    let (base, base_hash) = fixture.release("base", 1, None).await?;
    aged::release_without_execution_metadata(fixture.pool(), base).await?;
    let (child, child_hash) = fixture
        .release("child", 2, Some(("base", &base_hash)))
        .await?;
    let prefix = format!("space/templates/base/{base_hash}");
    fixture.objects.put(
        BUCKET,
        &format!("{prefix}/metadata.json"),
        serde_json::to_vec(&TemplateMetadata {
            id: "base".to_owned(),
            name: "base".to_owned(),
            base: "scratch".to_owned(),
            arch: Some("aarch64".to_owned()),
            ..TemplateMetadata::default()
        })?,
    );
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

    let item = store::test_support::item(fixture.pool(), campaign, child)
        .await?
        .ok_or("the item is stored")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "failed");
    let error = error.unwrap_or_default();
    assert!(
        error.contains(&format!("the base base@{base_hash} can't be moved:"))
            && error.contains("aarch64"),
        "{error}"
    );
    assert_eq!(fixture.twin("child", &child_hash).await?, None);
    assert_eq!(fixture.twin("base", &base_hash).await?, None);
    Ok(())
}

/// A base whose template is marked for deletion between its twin's
/// preparation and its commit gets no twin, so its derived build mustn't get
/// one in that lease: the item is retried, to resolve the base again, rather
/// than committing the derived twin over a base with none.
#[tokio::test(flavor = "multi_thread")]
async fn a_base_skipped_at_its_commit_holds_back_its_derived_twin() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("child").await?;
    fixture.template("base").await?;
    let (_, base_hash) = fixture.release("base", 1, None).await?;
    let (child, child_hash) = fixture
        .release("child", 2, Some(("base", &base_hash)))
        .await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler_with(Arc::new(HookedObjects {
        inner: Arc::clone(&fixture.objects),
        pool: fixture.pool().clone(),
        template: "base",
        on_write: OnWrite::MarkDeleting,
    }));
    // One lease: the next resolves the base again, and finds it no longer
    // the campaign's to move.
    fixture.tick(&reconciler).await;

    let item = store::test_support::item(fixture.pool(), campaign, child)
        .await?
        .ok_or("the item is stored")?;
    let (phase, attempts, error) = (item.phase, item.attempts, item.last_error);
    assert_eq!(fixture.twin("base", &base_hash).await?, None);
    assert_eq!(fixture.twin("child", &child_hash).await?, None);
    assert_eq!((phase.as_str(), attempts), ("pending", 1), "retried");
    let error = error.unwrap_or_default();
    assert!(
        error.contains(&format!("the base base@{base_hash}: the base was skipped")),
        "{error}"
    );
    Ok(())
}

/// A derived build that can't run under the target fails its item before its
/// base moves: the base's twin would take the base's creates as soon as it
/// committed, for a build that never gets one.
#[tokio::test(flavor = "multi_thread")]
async fn a_derived_build_the_target_cant_run_leaves_its_base_alone() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("child").await?;
    fixture.template("base").await?;
    let (_, base_hash) = fixture.release("base", 1, None).await?;
    // The child after its base, so it's newer and leased first: an aarch64
    // image that records no execution metadata, which the target can't run.
    let (child, child_hash) = fixture
        .release("child", 2, Some(("base", &base_hash)))
        .await?;
    aged::release_without_execution_metadata(fixture.pool(), child).await?;
    let prefix = format!("space/templates/child/{child_hash}");
    let document = TemplateMetadata {
        id: "child".to_owned(),
        name: "child".to_owned(),
        base: "base".to_owned(),
        base_resolved: Some(format!("base@{base_hash}")),
        arch: Some("aarch64".to_owned()),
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
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    // Until the child's item has its outcome. One item at a time, so the
    // base's own item hasn't been leased yet.
    let child_outcome = || store::test_support::item(fixture.pool(), campaign, child);
    for _ in 0..5 {
        fixture.tick(&reconciler).await;
        if child_outcome()
            .await?
            .is_some_and(|item| item.phase != "pending" && item.phase != "in_flight")
        {
            break;
        }
    }

    let item = store::test_support::item(fixture.pool(), campaign, child)
        .await?
        .ok_or("the item is stored")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "failed");
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("aarch64")),
        "{error:?}"
    );
    assert_eq!(fixture.twin("child", &child_hash).await?, None);
    assert_eq!(
        fixture.twin("base", &base_hash).await?,
        None,
        "the base's twin waits for the base's own item"
    );
    Ok(())
}

/// Two builds naming each other as their base are a corrupt lineage, not one
/// a later lease can order: each item fails on its first lease rather than
/// spend its attempts retrying.
#[tokio::test(flavor = "multi_thread")]
async fn a_cycle_of_bases_fails_without_retrying() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("left").await?;
    fixture.template("right").await?;
    let right_hash = format!("sha256:{}", "0e".repeat(32));
    let left_hash = format!("sha256:{}", "0f".repeat(32));
    let (left, _) = fixture
        .release("left", 0x0f, Some(("right", &right_hash)))
        .await?;
    let (right, _) = fixture
        .release("right", 0x0e, Some(("left", &left_hash)))
        .await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 2).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    for release in [left, right] {
        let item = store::test_support::item(fixture.pool(), campaign, release)
            .await?
            .ok_or("the item is stored")?;
        let (phase, attempts) = (item.phase, item.attempts);
        assert_eq!((phase.as_str(), attempts), ("failed", 1));
    }
    assert_eq!(fixture.twin("left", &left_hash).await?, None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn base_twin_commit_pins_canary_across_default_change() -> TestResult {
    let Some(fx) = Fixture::new().await? else {
        return Ok(());
    };
    for n in ["base", "other", "derived"] {
        fx.template(n).await?;
    }
    let (_, bh) = fx.release("base", 0x1b, None).await?;
    let (_, oh) = fx.release("other", 0x1c, None).await?;
    let (_, dh) = fx.release("derived", 0x1d, Some(("base", &bh))).await?;
    fx.set_default(fx.e1).await?;
    let cid = fx.campaign(CampaignPhase::Canary, 1).await?;
    let trig = "CREATE FUNCTION flip_def() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN          IF NEW.template_name='base' THEN          UPDATE runtime_environment_policy SET default_environment_ref=NULL WHERE singleton;          END IF; RETURN NEW; END $$;          CREATE TRIGGER flip_def AFTER INSERT ON template_releases FOR EACH ROW EXECUTE FUNCTION flip_def();";
    sqlx::raw_sql(trig).execute(fx.pool()).await?;
    let rec = fx.reconciler();
    for _ in 0..2 {
        fx.tick(&rec).await;
    }
    assert!(fx.twin("base", &bh).await?.is_some() && fx.twin("derived", &dh).await?.is_none());
    sqlx::raw_sql("DROP TRIGGER flip_def ON template_releases; DROP FUNCTION flip_def();")
        .execute(fx.pool())
        .await?;
    fx.set_default(fx.e1).await?;
    for _ in 0..2 {
        fx.tick(&rec).await;
    }
    assert!(fx.twin("derived", &dh).await?.is_some() && fx.twin("other", &oh).await?.is_none());
    assert_eq!(fx.counts(cid).await?.done, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn existing_base_twin_pool_copy_pins_canary_and_lost_lease_rolls_back() -> TestResult {
    // (a) Lost lease during base twin commit rolls back the base twin and releases derived for retry.
    let Some(fx) = Fixture::new().await? else {
        return Ok(());
    };
    for n in ["base", "derived"] {
        fx.template(n).await?;
    }
    let (_, bh) = fx.release("base", 0x2b, None).await?;
    let (derived, dh) = fx.release("derived", 0x2d, Some(("base", &bh))).await?;
    fx.set_default(fx.e1).await?;
    let cid = fx.campaign(CampaignPhase::Canary, 1).await?;
    let expire = format!(
        "CREATE FUNCTION exp_l() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN          IF NEW.template_name='base' THEN          UPDATE runtime_upgrade_items SET lease_expires_at = clock_timestamp() - interval '1 second'          WHERE campaign_id='{cid}' AND subject_id='{derived}' AND phase='in_flight'; END IF; RETURN NEW; END $$;          CREATE TRIGGER exp_l AFTER INSERT ON template_releases FOR EACH ROW EXECUTE FUNCTION exp_l();"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(expire))
        .execute(fx.pool())
        .await?;
    let rec = fx.reconciler();
    fx.tick(&rec).await;
    assert!(fx.twin("base", &bh).await?.is_none() && fx.twin("derived", &dh).await?.is_none());
    assert_eq!(fx.counts(cid).await?.pending, 2);
    let der_item = store::test_support::item(fx.pool(), cid, derived)
        .await?
        .expect("derived item");
    assert_eq!((der_item.phase.as_str(), der_item.attempts), ("pending", 0));
    assert!(
        der_item
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("lease")),
        "expected lease-loss release, got {:?}",
        der_item.last_error
    );

    // (b) Existing base twin + copied manual pool config (new=false, copied>0) pins derived across default hold.
    let Some(fx2) = Fixture::new().await? else {
        return Ok(());
    };
    for n in ["base", "other", "derived"] {
        fx2.template(n).await?;
    }
    let (base2, bh2) = fx2.release("base", 0x3b, None).await?;
    fx2.manual_pool(base2).await?;
    let (der2, dh2) = fx2.release("derived", 0x3d, Some(("base", &bh2))).await?;
    let (_, oh2) = fx2.release("other", 0x3c, None).await?;
    fx2.set_default(fx2.e1).await?;
    let cid2 = fx2.campaign(CampaignPhase::Canary, 1).await?;
    let db2 = Db::from(fx2.pool().clone());
    store::insert_pending(
        &db2,
        cid2,
        store::SubjectKind::TemplateRelease,
        &[base2, der2],
        5,
    )
    .await?;
    let leased =
        store::lease_selected_items(&db2, cid2, &[der2], std::time::Duration::from_secs(60), 1)
            .await?;
    let cmp2 = store::list_unfinished(&db2)
        .await?
        .into_iter()
        .find(|c| c.id == cid2)
        .expect("campaign");
    let drv2 = fx2.driver();
    let Ok(Prepared::Ready(level, _)) = drv2.prepare_twin(&cmp2, base2).await else {
        panic!("expected ready");
    };
    // Simulate registration winning the base twin insert before commit_twin runs.
    assert!(drv2.move_release(&cmp2, base2).await.is_ok());
    sqlx::query("DELETE FROM kubernetes_pool_configs WHERE template_release_id <> $1")
        .bind(base2)
        .execute(fx2.pool())
        .await?;
    assert!(
        drv2.commit_twin(&cmp2, Some(&leased[0]), true, level)
            .await
            .is_ok()
    );
    assert!(
        store::finish_item(
            &db2,
            &leased[0],
            &store::ItemOutcome::Release(store::ItemError::new("default moved"))
        )
        .await?
    );
    let rec2 = fx2.reconciler();
    for _ in 0..3 {
        fx2.tick(&rec2).await;
    }
    assert!(fx2.twin("derived", &dh2).await?.is_some() && fx2.twin("other", &oh2).await?.is_none());
    assert_eq!(fx2.counts(cid2).await?.done, 1);
    Ok(())
}
