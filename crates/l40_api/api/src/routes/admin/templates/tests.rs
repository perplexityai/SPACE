use pplx_space_accounts::NodeId;
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_template_model::BuildRunId;

use super::*;
use crate::routes::admin::test_fixtures::template_delete_fixtures::{
    claimed_delete_operation, insert_policy, insert_pool_config, insert_pool_slot, insert_release,
};
use pplx_space_cluster_pool::{PoolConfigOwner, PoolSlotState};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_sql_locator::sql;

use pplx_space_test_env::TestResult;

use crate::routes::admin::test_fixtures::{managing_org_admin, seed_k8s_node, seed_node};

mod native_build;
mod substrate_scope;

const KERNEL_VERSION: &str = "vmlinux-6.1.200-custom";
const KERNEL_DIGEST: &str =
    "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const EXACT_SEED_BASE: &str = "seed-bk-smoke-contract@sha256:1111111111111111111111111111111111111111111111111111111111111111";

fn scratch_template_build_request_json(version: &str, digest: &str) -> serde_json::Value {
    serde_json::json!({
        "recipe": {
            "metadata": {},
            "origin": {
                "from_scratch": {
                    "source": {
                        "ubuntu_minimal_cloud_squashfs": {
                            "release": "resolute",
                            "version": "26.04",
                            "date": "release"
                        }
                    },
                    "guest_kernel": {
                        "version": version,
                        "digest": digest
                    }
                }
            },
            "steps": []
        }
    })
}

async fn insert_template(pool: &sqlx::PgPool, template: &TemplateName) -> TestResult {
    insert_template_owned_by(pool, template, None).await
}

/// A `generic` template owned by `org_id`, or by no organization. Release
/// registration would make an owned template `org_specific`; these tests
/// keep the generic owned row they always seeded.
async fn insert_template_owned_by(
    pool: &sqlx::PgPool,
    template: &TemplateName,
    org_id: Option<OrgId>,
) -> TestResult {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: template.as_str(),
            description: None,
            org_id,
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("a template of that name exists")?;
    Ok(())
}

async fn insert_node(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    role: pplx_space_node_model::NodeRole,
) -> TestResult {
    seed_node(
        pool,
        node_id,
        "10.0.0.10",
        role,
        pplx_space_node_model::SubstrateKind::Space,
        "ready",
    )
    .await
}

/// A node's publication of `template` built at `content_hash` on
/// `runtime_version`, with a base snapshot.
async fn insert_base_snapshot_inventory(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    template: &TemplateName,
    content_hash: &str,
    runtime_version: &str,
) -> TestResult {
    let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
        pool,
        node_id,
        &serde_json::json!([{
            "template_name": template.as_str(),
            "content_hash": content_hash,
            "runtime": "fc",
            "arch": "aarch64",
            "runtime_version": runtime_version,
            "has_base_snapshot": true,
            "base_snapshot_size_bytes": 4096,
            "snapshots": [],
            "built_at": "2026-06-01T00:00:00Z",
        }]),
    )
    .await?;
    if accepted.is_empty() {
        return Err("the inventory did not accept the template".into());
    }
    Ok(())
}

/// Give Direct node `node_id` a live registration at `node_api_endpoint`,
/// with no metadata.
async fn seed_direct_registration(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    name: Option<&str>,
    node_api_endpoint: &str,
) -> TestResult {
    pplx_space_direct_store::nodes::register(
        pool,
        node_id,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name,
            node_api_endpoint,
            metadata: &serde_json::json!({}),
        },
    )
    .await?;
    Ok(())
}

/// The release `template`'s `tag` points at, if any.
async fn tagged_release(
    pool: &sqlx::PgPool,
    template: &TemplateName,
    tag: &str,
) -> TestResult<Option<Uuid>> {
    let mut tx = pool.begin().await?;
    let release = pplx_space_template_store::release_tags::current_release_locked(
        &mut *tx,
        template.as_str(),
        tag,
    )
    .await?;
    tx.rollback().await?;
    Ok(release)
}

/// Register a release of `template` at `hash`, owned by `org_id` or by the
/// template's owner; its id.
async fn register_release(
    pool: &sqlx::PgPool,
    template: &TemplateName,
    hash: &str,
    org_id: Option<OrgId>,
) -> TestResult<Uuid> {
    Ok(
        pplx_space_template_release_store::registration::insert_release(
            &mut *pool.acquire().await?,
            template.as_str(),
            "fc",
            hash,
            org_id,
            None,
        )
        .await?
        .ok_or("the release was not registered")?
        .id,
    )
}

/// Point `tag` of `template` at `release`.
async fn insert_tag<C>(tx: &mut C, release: Uuid, template: &TemplateName, tag: &str) -> TestResult
where
    for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
{
    let tag = pplx_space_template_model::TemplateTag::parse(tag)?;
    if !pplx_space_template_store::release_tags::insert_if_absent(
        &mut *tx,
        release,
        template.as_str(),
        &tag,
    )
    .await?
    {
        return Err(format!("{template} already has tag {}", tag.as_str()).into());
    }
    Ok(())
}

#[test]
fn api_error_uses_public_error_envelope() {
    let (status, Json(body)) = api_error(StatusCode::NOT_FOUND, "Template not found");

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body.code, PublicErrorCode::NotFound);
    assert_eq!(body.message, "Template not found");
    assert!(!body.retryable);
    assert!(body.details.is_empty());
}

#[tokio::test]
async fn template_rows_include_observed_base_snapshot_inventory() -> TestResult {
    let db = pg_test_db().await?;
    let template = TemplateName::parse("seed")?;
    insert_template(&db.pool, &template).await?;

    let builder_id = NodeId::new();
    insert_node(
        &db.pool,
        builder_id,
        pplx_space_node_model::NodeRole::Builder,
    )
    .await?;
    insert_base_snapshot_inventory(&db.pool, builder_id, &template, "sha256:current", "1.15.1")
        .await?;

    let worker_id = NodeId::new();
    insert_node(&db.pool, worker_id, pplx_space_node_model::NodeRole::Worker).await?;
    insert_base_snapshot_inventory(&db.pool, worker_id, &template, "sha256:current", "1.14.0")
        .await?;

    let templates = pplx_space_template_store::templates::list_admin(&db.pool, None).await?;
    let response = templates
        .into_iter()
        .map(template_response)
        .find(|template| template.name == "seed")
        .expect("seed template should be listed");

    assert_eq!(response.content_hash.as_deref(), Some("sha256:current"));
    assert_eq!(response.runtime_version.as_deref(), Some("1.15.1"));
    assert_eq!(response.has_base_snapshot, Some(true));
    assert_eq!(response.base_snapshot_size_bytes, Some(4096));

    Ok(())
}

#[tokio::test]
async fn named_release_tag_moves_existing_release_into_warm_retention() -> TestResult {
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let managing_org_id = actor.org_id;
    let template = TemplateName::parse("named-retag")?;
    let republished_hash =
        "sha256:1414141414141414141414141414141414141414141414141414141414141414";
    let newer_hash = "sha256:1515151515151515151515151515151515151515151515151515151515151515";
    insert_template_owned_by(&db.pool, &template, Some(managing_org_id)).await?;
    // Registered in this order and tagged after both, so the newer release
    // is the one published last until the retag moves `prod`.
    let republished_release_id =
        register_release(&db.pool, &template, republished_hash, Some(managing_org_id)).await?;
    let newer_release_id =
        register_release(&db.pool, &template, newer_hash, Some(managing_org_id)).await?;
    insert_tag(
        &mut *db.pool.acquire().await?,
        newer_release_id,
        &template,
        "prod",
    )
    .await?;
    pplx_space_cluster_pool::upsert_fc_warm_pool_policy(
        &db.pool,
        &pplx_space_cluster_pool::WarmPoolPolicyUpsert {
            template_name: template.as_str(),
            vcpu: 2,
            memory_mib: 1024,
            disk_mib: None,
            min_ready_slots: 1,
            max_ready_slots: 10,
            refill_per_tick: 5,
            max_warming_slots: 10,
            retain_releases: 1,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            enabled: true,
            reset_disk_to_template_default: false,
            reset_disk_io_to_default: false,
        },
    )
    .await?;

    let response = tag_template_release(
        State(state),
        Extension(AuthUser(actor)),
        Path(republished_release_id),
        Json(TemplateReleaseTagRequest {
            tag: "prod".to_string(),
            expected_current_release_id: None,
        }),
    )
    .await
    .into_response();
    let protected = pplx_space_cluster_pool::WarmPoolStore::new(
        pplx_space_postgres_pool::Db::from(db.pool.clone()),
    )
    .protected_template_releases()
    .await?;

    assert_eq!(response.status(), StatusCode::OK);
    assert!(protected.iter().any(|release| {
        release.template_name == template.as_str() && release.content_hash == republished_hash
    }));
    assert!(!protected.iter().any(|release| {
        release.template_name == template.as_str() && release.content_hash == newer_hash
    }));

    Ok(())
}

#[tokio::test]
async fn a_release_tag_move_honours_its_expected_current_release() -> TestResult {
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let template = TemplateName::parse("cas-retag")?;
    insert_template_owned_by(&db.pool, &template, Some(actor.org_id)).await?;
    let older = register_release(
        &db.pool,
        &template,
        "sha256:1616161616161616161616161616161616161616161616161616161616161616",
        Some(actor.org_id),
    )
    .await?;
    let newer = register_release(
        &db.pool,
        &template,
        "sha256:1717171717171717171717171717171717171717171717171717171717171717",
        Some(actor.org_id),
    )
    .await?;
    insert_tag(&mut *db.pool.acquire().await?, newer, &template, "prod").await?;
    let tag_release = |release_id: Uuid, body: serde_json::Value| {
        let state = state.clone();
        let actor = actor.clone();
        async move {
            let request: TemplateReleaseTagRequest = serde_json::from_value(body)?;
            let response = tag_template_release(
                State(state),
                Extension(AuthUser(actor)),
                Path(release_id),
                Json(request),
            )
            .await
            .into_response();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 1_000_000).await?;
            TestResult::Ok((status, serde_json::from_slice::<serde_json::Value>(&body)?))
        }
    };
    let prod_release = || async {
        TestResult::Ok(
            tagged_release(&db.pool, &template, "prod")
                .await?
                .ok_or("no prod tag")?,
        )
    };

    // A stale expectation, and an expectation that the tag is absent, are
    // both refused without moving it, naming where it points now.
    for expected in [serde_json::json!(older), serde_json::Value::Null] {
        let (status, body) = tag_release(
            older,
            serde_json::json!({ "tag": "prod", "expected_current_release_id": expected }),
        )
        .await?;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{expected}");
        assert_eq!(body["code"], "failed_precondition");
        assert_eq!(
            body["details"],
            serde_json::json!([{ "key": "current_release_id", "value": newer.to_string() }])
        );
        assert_eq!(prod_release().await?, newer);
    }

    let (status, _) = tag_release(
        older,
        serde_json::json!({ "tag": "prod", "expected_current_release_id": newer }),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(prod_release().await?, older);

    // `null` creates a tag that does not exist yet, and only once.
    let canary = serde_json::json!({ "tag": "canary", "expected_current_release_id": null });
    let (status, _) = tag_release(newer, canary.clone()).await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = tag_release(older, canary).await?;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);

    // Omitted, the move stays unconditional.
    let (status, _) = tag_release(newer, serde_json::json!({ "tag": "prod" })).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(prod_release().await?, newer);

    // A tag that other writers keep creating and removing under the move is
    // a race lost, which the caller may retry. A trigger that discards the
    // insert stands in for them: each attempt sees the insert do nothing and
    // the tag still absent on the re-read.
    sqlx::query(sql!(
        "CREATE FUNCTION discard_tag_insert() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER discard_tag_insert BEFORE INSERT ON template_release_tags
         FOR EACH ROW WHEN (NEW.tag = 'raced') EXECUTE FUNCTION discard_tag_insert()"
    ))
    .execute(&db.pool)
    .await?;
    let (status, body) = tag_release(newer, serde_json::json!({ "tag": "raced" })).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["retryable"], true, "{body}");
    Ok(())
}

#[test]
fn template_build_request_converts_to_build_proto() -> TestResult {
    let request: TemplateBuildRequest = serde_json::from_value(serde_json::json!({
        "force": true,
        "publish_tags": [],
        "recipe": {
            "metadata": { "description": "demo" },
            "build_config": {
                "vcpu": 2,
                "memory_bytes": 2147483648u64,
                "disk_bytes": 10737418240u64
            },
            "origin": {
                "from_template": { "base": EXACT_SEED_BASE }
            },
            "steps": [
                {
                    "display_name": "install",
                    "env_refs": ["APT_TOKEN"],
                    "package_install": {
                        "manager": "apt",
                        "packages": ["curl"],
                        "extra_args": ["--no-install-recommends"]
                    }
                },
                {
                    "copy": {
                        "inline_bytes_base64": "aGVsbG8=",
                        "dest": "/tmp/hello.txt",
                        "source_path": "payload/hello.txt"
                    }
                }
            ]
        }
    }))?;

    let tags = normalize_publish_tags(request.publish_tags)?;
    let proto = template_build_recipe_proto(request.recipe)?;

    assert!(tags.is_empty());
    assert_eq!(
        proto
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.description.as_deref()),
        Some("demo")
    );
    assert_eq!(proto.steps.len(), 2);
    assert!(matches!(
        proto.origin.as_ref().and_then(|origin| origin.kind.as_ref()),
        Some(build_proto::recipe::origin::Kind::FromTemplate(from_template))
            if from_template.base == EXACT_SEED_BASE
    ));
    assert!(matches!(
        proto.steps[0].body.as_ref(),
        Some(build_proto::recipe::step::Body::PackageInstall(step))
            if step.manager == build_proto::recipe::PackageManager::Apt as i32
                && step.packages == ["curl"]
    ));
    assert_eq!(proto.steps[0].env_refs, ["APT_TOKEN"]);
    assert!(matches!(
        proto.steps[1].body.as_ref(),
        Some(build_proto::recipe::step::Body::Copy(step))
            if matches!(
                step.payload.as_ref(),
                Some(build_proto::recipe::copy::Payload::InlineBytes(bytes))
                    if bytes == b"hello"
            ) && step.source_path.as_deref() == Some("payload/hello.txt")
    ));

    Ok(())
}

#[test]
fn scratch_template_build_request_preserves_exact_guest_kernel() -> TestResult {
    let request: TemplateBuildRequest = serde_json::from_value(
        scratch_template_build_request_json(KERNEL_VERSION, KERNEL_DIGEST),
    )?;

    let proto = template_build_recipe_proto(request.recipe)?;

    assert!(matches!(
        proto.origin.and_then(|origin| origin.kind),
        Some(build_proto::recipe::origin::Kind::PinnedFromScratch(from_scratch))
            if matches!(
                from_scratch.guest_kernel.as_ref(),
                Some(guest_kernel)
                    if guest_kernel.version == KERNEL_VERSION
                        && guest_kernel.digest == KERNEL_DIGEST
            )
    ));

    Ok(())
}

#[test]
fn unpinned_scratch_template_build_request_uses_legacy_wire_variant() -> TestResult {
    let mut request_json = scratch_template_build_request_json(KERNEL_VERSION, KERNEL_DIGEST);
    request_json["recipe"]["origin"]["from_scratch"]
        .as_object_mut()
        .expect("from_scratch should be an object")
        .remove("guest_kernel");
    let request: TemplateBuildRequest = serde_json::from_value(request_json)?;

    let proto = template_build_recipe_proto(request.recipe)?;

    assert!(matches!(
        proto.origin.and_then(|origin| origin.kind),
        Some(build_proto::recipe::origin::Kind::FromScratch(_))
    ));

    Ok(())
}

fn oci_template_build_request(
    origin: serde_json::Value,
) -> serde_json::Result<TemplateBuildRequest> {
    serde_json::from_value(serde_json::json!({
        "recipe": { "metadata": {}, "origin": origin }
    }))
}

#[test]
fn oci_template_build_request_normalizes_the_image_and_defaults_the_base() -> TestResult {
    for (origin, expected_base, expected_reference) in [
        (
            serde_json::json!({ "from_oci_image": { "image": "python:3.15-slim" } }),
            "seed",
            "docker.io/library/python:3.15-slim",
        ),
        (
            serde_json::json!({
                "from_oci_image": { "image": "ghcr.io/acme/app:v1", "base": EXACT_SEED_BASE }
            }),
            EXACT_SEED_BASE,
            "ghcr.io/acme/app:v1",
        ),
    ] {
        let proto = template_build_recipe_proto(oci_template_build_request(origin)?.recipe)?;

        assert_eq!(
            proto.origin.and_then(|origin| origin.kind),
            Some(build_proto::recipe::origin::Kind::FromOciImage(
                build_proto::recipe::origin::FromOciImage {
                    base: expected_base.to_string(),
                    reference: expected_reference.to_string(),
                }
            ))
        );
    }

    Ok(())
}

#[test]
fn rejected_oci_image_is_not_echoed_in_the_error() -> TestResult {
    for image in ["not a reference leak-marker", "ACME/leak-marker"] {
        let invalid = oci_template_build_request(serde_json::json!({
            "from_oci_image": { "image": image }
        }))?;
        let error = template_build_recipe_proto(invalid.recipe).expect_err("invalid image");
        assert!(error.to_string().contains("from_oci_image.image"));
        assert!(!error.to_string().contains("leak-marker"));
    }
    Ok(())
}

#[test]
fn malformed_oci_base_is_a_recipe_error() -> TestResult {
    let request = oci_template_build_request(serde_json::json!({
        "from_oci_image": { "image": "python:3.15-slim", "base": "custom:bad/tag" }
    }))?;
    let error = template_build_recipe_proto(request.recipe).expect_err("invalid base");
    assert!(error.to_string().contains("from_oci_image.base"));
    Ok(())
}

#[test]
fn oci_template_build_rejects_nondefault_stock_seed_selectors() -> TestResult {
    for base in [
        "seed:stable".to_owned(),
        format!("seed@sha256:{}", "1".repeat(64)),
    ] {
        let request = oci_template_build_request(serde_json::json!({
            "from_oci_image": { "image": "python:3.15-slim", "base": base }
        }))?;
        let error = template_build_recipe_proto(request.recipe).expect_err("stock seed selector");
        assert!(error.to_string().contains("from_oci_image.base"));
    }
    Ok(())
}

#[test]
fn template_build_request_rejects_ambiguous_origins() -> TestResult {
    for origin in [
        serde_json::json!({}),
        serde_json::json!({
            "from_template": { "base": "seed" },
            "from_oci_image": { "image": "python:3.15-slim" }
        }),
    ] {
        let request = oci_template_build_request(origin)?;
        assert!(matches!(
            template_build_recipe_proto(request.recipe),
            Err(TemplateBuildRequestError::OriginOneof)
        ));
    }

    Ok(())
}

#[test]
fn scratch_template_build_request_rejects_malformed_guest_kernel() {
    for (version, digest) in [
        ("bad/version", KERNEL_DIGEST),
        (KERNEL_VERSION, "sha256:not-a-full-digest"),
    ] {
        let request = serde_json::from_value::<TemplateBuildRequest>(
            scratch_template_build_request_json(version, digest),
        );

        assert!(
            request.is_err(),
            "malformed guest kernel should fail JSON deserialization: version={version:?}, digest={digest:?}"
        );
    }
}

/// The template surface's envelope must not contradict the disposition it
/// carries, and its wrappers must forward the scope.
///
/// `api_error` derives `retryable` from the status, and 409 is absent from
/// that set, so all seven other 409s this module returns render
/// `retryable: false` — see `contention_envelope`'s own doc for the list and
/// for the caveat that a couple of them do clear on their own. What matters
/// here is that a contention 409's message tells the caller to retry, so
/// `contention_envelope` sets the flag rather than inheriting it; without that
/// an SDK branching on `retryable` gives up on the one 409 that is certain to
/// resolve.
///
/// The SQLSTATE table itself lives once in
/// `routes::admin::tests::a_read_only_statement_is_never_blamed_for_a_write_interleave`,
/// including the store-wrapped arm; the scope assertions below cover only that
/// this module's two wrappers forward what they are given.
#[tokio::test]
async fn a_contention_conflict_is_advertised_as_retryable() -> TestResult {
    let db = pg_test_db().await?;

    // The default this overrides, asserted first: without it, the `retryable`
    // assertion below would pass whether or not the override exists.
    let (_, Json(permanent)) = api_error(StatusCode::CONFLICT, "Template already registered");
    assert!(
        !permanent.retryable,
        "an ordinary template 409 stays permanent"
    );

    let deadlock = pplx_space_postgres_pool::DbError::from(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "40P01").await,
    );
    let (status, Json(contended)) = contention_response(ContentionScope::Writing, &deadlock)
        .expect("a deadlock on a template write is contention");
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(contended.code, PublicErrorCode::Conflict);
    assert!(
        contended.retryable,
        "a lost lock race is the one retryable 409 on this surface"
    );
    // Same error, other scope: the wrapper forwards it rather than pinning one,
    // and a read takes the generic retryable 503 instead of the 409.
    assert_eq!(
        contention_response(ContentionScope::ReadOnly, &deadlock).map(|(status, _)| status),
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "a template read is not the caller's write losing a race"
    );

    // The store-backed arm reaches the same envelope as the bare `DbError` arms.
    let wrapped = PublicOperationStoreError::Sql(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "55P03")
            .await
            .into(),
    );
    let (status, Json(contended)) = store_contention_response(ContentionScope::Writing, &wrapped)
        .expect("a lock timeout through the store is contention");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(contended.retryable);

    // Closed explicitly because nextest reports this test as leaky otherwise:
    // `raise_sqlstate` deliberately fails a statement on each connection it
    // borrows, and the pool's are still outstanding at drop. Cosmetic rather
    // than load-bearing — `DatabaseCleanup::drop` issues
    // `DROP DATABASE … WITH (FORCE)`, which terminates any leftover backend —
    // so the sibling tests that do not close are not thereby wrong.
    db.pool.close().await;
    Ok(())
}

/// A post-commit failure must not advertise a retry, in the envelope any more
/// than in the status.
///
/// `update_template`'s reload and `tag_template_release`'s hydrate both run
/// after `tx.commit()` returned, so the write landed and a replay is wrong. The
/// contention disposition is withheld from them for that reason — but
/// `api_error` marks *every* 500 `retryable: true`, so withholding the status
/// alone left the envelope inviting exactly the replay the exemption exists to
/// prevent: on the `If-Match` path the caller's generation has already been
/// incremented, so the replay answers 412 and reads as "your update did not
/// apply" for an update that did.
///
/// Asserts `post_commit_error` itself, not the two arms that call it, so it
/// does not catch either call being dropped — reverting both to plain
/// `api_error` leaves this and every sibling test green. Closing that needs a
/// driven test on the pattern of
/// `routes::debug::sandbox::tests::the_debug_handler_answers_a_contended_read_with_a_503`.
#[test]
fn a_post_commit_failure_does_not_advertise_a_retry() {
    // The default this overrides, asserted first: without it the assertion
    // below would pass whether or not `post_commit_error` exists.
    let (status, Json(default_500)) = api_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "failed to update template",
    );
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        default_500.retryable,
        "this module marks every ordinary 500 retryable, which is what makes \
         the post-commit override load-bearing"
    );

    let (status, Json(post_commit)) = post_commit_error("failed to update template");
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        !post_commit.retryable,
        "the write already landed; replaying it answers 412 on the If-Match path"
    );
}

/// A `PATCH` carrying no field reaches the reconcile fanout having written
/// nothing, which is why `update_template` classifies by what the request has
/// done rather than by the handler it sits in.
///
/// All three `UpdateTemplateRequest` fields are `Option` with a serde default,
/// so `{}` deserializes with none set and every write between the preflight
/// `SELECT` and the fanout is skipped. The transaction still runs the fanout's
/// node-discovery read, so that read executes having written nothing — the
/// input `ContentionScope::ReadOnly` exists for. One `Writing` for the whole
/// block would answer a `40001`/`40P01` there with the 409's "conflicted with a
/// concurrent admin write", about a write the request never made.
///
/// Two phases. The first pins that the write-free path exists and runs the
/// fanout: a 200 is only reachable through the enqueue and the commit, the
/// queue and trigger rows show both enqueue writes executed, and the template
/// and its policy table are untouched — so the request wrote nothing of its
/// own on the way there. A seeded node is load-bearing for that; with none, the
/// discovery read comes back empty and the enqueue returns before writing.
/// The second phase holds `nodes` under `ACCESS EXCLUSIVE` so the discovery
/// read aborts, and pins that the abort is answered rather than reported as an
/// internal failure.
///
/// **What this does not pin, precisely, because the distinction is easy to
/// misread:** not the 409-versus-503 choice, and not the scope this handler
/// passes. `55P03` is the only contention SQLSTATE a held lock raises
/// deterministically, and `contention_disposition` gates the 409 on the error
/// *not* being a lock wait — so both scopes answer this abort 503, and phase
/// two stays green if the discovery read's scope is changed back to `Writing`.
/// It catches the arm dropping classification altogether, which is the state
/// before this series, not the scope wiring within it. Pinning that needs a
/// `40001`/`40P01` on the read, which a held lock cannot produce on demand.
/// The scope-to-status table is asserted once, over both scopes and every
/// SQLSTATE, in
/// `routes::admin::tests::a_read_only_statement_is_never_blamed_for_a_write_interleave`.
#[tokio::test]
async fn a_fieldless_template_update_reaches_the_fanout_without_writing()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_db_test_fixtures::SEED_ORG_ID;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let template = TemplateName::parse("fieldless-update-probe").expect("valid template name");
    insert_template(&db.pool, &template).await?;
    // A migrated database has no `nodes` rows, and without one the discovery
    // read returns empty and `enqueue_template_refs_for_nodes_tx` returns
    // before either write — so the fanout assertion below would hold with the
    // enqueue call deleted. `managed_by = 'k8s'` satisfies the discovery
    // predicate's `!= 'space'` branch without needing a `node_direct` row.
    let node_id = NodeId::new();
    seed_k8s_node(
        &db.pool,
        node_id,
        "127.0.0.1",
        pplx_space_node_model::NodeRole::Worker,
    )
    .await?;

    // The role-level bound, so the blocked read aborts instead of waiting out
    // the lock.
    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(
            db.database_url
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .options([("lock_timeout", "50ms")]),
        )
        .await?;
    let state = crate::routes::test_app_state_from_pool(bounded)
        .await
        .expect("app state from the test pool");

    let actor = User {
        id: UserId::new(),
        email: "fieldless-update-probe@example.test".to_string(),
        password_hash: String::new(),
        display_name: "fieldless update probe".to_string(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        role: crate::user_role::UserRole::OrganizationAdmin,
        owner_source: pplx_space_accounts::SandboxOwnerSource::Local,
        created_at: OffsetDateTime::now_utc(),
        updated_at: OffsetDateTime::now_utc(),
    };
    let fieldless = || UpdateTemplateRequest {
        description: None,
        default_auto_lifecycle: None,
        network_policy: None,
        guest_config: None,
    };

    let response = update_template(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        Path(template.clone()),
        HeaderMap::new(),
        Json(fieldless()),
    )
    .await
    .into_response();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a fieldless update still runs the fanout and commits"
    );

    // No builder publishes the template, so the listed default is the
    // template's own policy row or nothing.
    let policy = listed_template(&db.pool, &template)
        .await?
        .default_auto_lifecycle;
    assert!(
        policy.is_none(),
        "no field was sent, so the policy write must have been skipped"
    );
    let description = listed_description(&db.pool, &template).await?;
    assert!(
        description.is_none(),
        "no field was sent, so the template row must be untouched"
    );

    // The fanout's writes really ran, on a request that wrote nothing of its
    // own. Without this the test would pass with the enqueue call deleted.
    // `node_id` is the database's only node, so every queued ref is its.
    let queued: i64 = pplx_space_cluster_trigger_queue::reconcile_queue_depth(&db.pool)
        .await?
        .iter()
        .map(|depth| depth.count)
        .sum();
    assert!(
        queued > 0,
        "the fieldless update must still enqueue the reconcile fanout"
    );
    let triggers = pplx_space_cluster_trigger_queue::queued_triggers(&db.pool, &[node_id]).await?;
    assert!(
        !triggers.is_empty(),
        "the fieldless update must still enqueue the reconcile trigger"
    );

    // The same handler, one field set, so the two absences above are a write
    // this request withheld rather than a fixture that cannot write at all.
    let response = update_template(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        Path(template.clone()),
        HeaderMap::new(),
        Json(UpdateTemplateRequest {
            description: Some("written on purpose".to_string()),
            default_auto_lifecycle: None,
            network_policy: None,
            guest_config: None,
        }),
    )
    .await
    .into_response();
    assert_eq!(response.status(), StatusCode::OK);
    let description = listed_description(&db.pool, &template).await?;
    assert_eq!(
        description.as_deref(),
        Some("written on purpose"),
        "the write path works, so the fieldless run above really did skip it"
    );

    // `ACCESS EXCLUSIVE` is what DDL takes and conflicts with the discovery
    // read's `ACCESS SHARE`, so that read blocks and then aborts.
    let mut blocker = db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE nodes IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *blocker)
        .await?;

    let response = update_template(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        Path(template.clone()),
        HeaderMap::new(),
        Json(fieldless()),
    )
    .await
    .into_response();

    blocker.rollback().await?;

    assert_eq!(
        response.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "a contended discovery read on the write-free path is retryable, not internal"
    );

    db.pool.close().await;
    Ok(())
}

/// `reconcile_base_snapshot_policy`'s discovery read is answered as the read it
/// is, not as an internal failure.
///
/// This is the other handler the scope split changes, and the one where the
/// change is unconditional: it writes nothing before its fanout, so its
/// discovery read is `ReadOnly` on every request rather than only on a
/// fieldless one. It had no test at all.
///
/// `nodes` is held under `ACCESS EXCLUSIVE` — what DDL takes — so the read
/// blocks and aborts against the pool's `lock_timeout`. Reverting the arm to
/// log-and-500 fails this.
///
/// The same limit as
/// `a_fieldless_template_update_reaches_the_fanout_without_writing` applies: a
/// held lock raises `55P03`, which takes the 503 under either scope, so this
/// pins that the read is classified, not that it is classified `ReadOnly`.
#[tokio::test]
async fn a_contended_base_snapshot_reconcile_read_is_retryable()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_db_test_fixtures::SEED_ORG_ID;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let template = TemplateName::parse("reconcile-read-probe").expect("valid template name");
    insert_template(&db.pool, &template).await?;

    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(
            db.database_url
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .options([("lock_timeout", "50ms")]),
        )
        .await?;
    let state = crate::routes::test_app_state_from_pool(bounded)
        .await
        .expect("app state from the test pool");
    let actor = User {
        id: UserId::new(),
        email: "reconcile-read-probe@example.test".to_string(),
        password_hash: String::new(),
        display_name: "reconcile read probe".to_string(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        role: crate::user_role::UserRole::OrganizationAdmin,
        owner_source: pplx_space_accounts::SandboxOwnerSource::Local,
        created_at: OffsetDateTime::now_utc(),
        updated_at: OffsetDateTime::now_utc(),
    };

    let mut blocker = db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE nodes IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *blocker)
        .await?;

    let response = reconcile_base_snapshot_policy(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        Path(template.clone()),
    )
    .await
    .into_response();

    blocker.rollback().await?;

    assert_eq!(
        response.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "a contended discovery read is retryable, not internal"
    );

    db.pool.close().await;
    Ok(())
}

#[test]
fn system_code_runtime_uses_embedded_steps_and_requested_seed() -> TestResult {
    let base = format!("seed@{KERNEL_DIGEST}");

    let recipe = system_template_recipe(SystemTemplate::CodeRuntime, Some(&base))?;

    assert!(matches!(recipe.origin.and_then(|origin| origin.kind),
        Some(build_proto::recipe::origin::Kind::FromTemplate(origin)) if origin.base == base));
    assert!(
        !recipe.steps.is_empty(),
        "code-runtime must install its runtime"
    );
    Ok(())
}

#[test]
fn native_runtime_http_steps_preserve_required_wire_variants() {
    let declaration = serde_json::json!({"schema_version":1,"apps":[{"name":"app","command":["/bin/sleep","infinity"],
        "user":"root","working_directory":"/","env":{},"readiness":{"type":"launch"},"startup_timeout_secs":10}]});
    let step: TemplateBuildStep =
        serde_json::from_value(serde_json::json!({"set_runtime":declaration})).unwrap();
    let wire = template_build_step_proto(1, step).unwrap();
    let Some(build_proto::recipe::step::Body::SetRuntime(runtime)) = wire.body else {
        panic!("native runtime body missing")
    };
    pplx_space_build_mgr_client::runtime::decode(runtime).unwrap();
    let step: TemplateBuildStep =
        serde_json::from_value(serde_json::json!({"clear_runtime":{}})).unwrap();
    assert!(matches!(
        template_build_step_proto(1, step).unwrap().body,
        Some(build_proto::recipe::step::Body::ClearRuntime(_))
    ));
    let ambiguous: TemplateBuildStep =
        serde_json::from_value(serde_json::json!({"set_runtime":declaration,"clear_runtime":{}}))
            .unwrap();
    template_build_step_proto(1, ambiguous).unwrap_err();
    serde_json::from_value::<TemplateBuildStep>(
        serde_json::json!({"clear_runtime":{"unexpected":true}}),
    )
    .unwrap_err();
}

/// A template left in `deleting` by a delete operation that already failed
/// must accept a new delete request. Before the fix the handler returned the
/// failed operation's id for every later request, so the template could never
/// leave `deleting` through the API.
#[tokio::test]
async fn a_delete_after_a_failed_delete_operation_starts_a_replacement()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let template = TemplateName::parse("failed-delete-retry-probe").expect("valid template name");
    insert_template(&db.pool, &template).await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone())
        .await
        .expect("app state from the test pool");
    let actor = User {
        id: UserId::from_uuid(SEED_USER_ID),
        email: "failed-delete-retry-probe@example.test".to_string(),
        password_hash: String::new(),
        display_name: "failed delete retry probe".to_string(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        role: crate::user_role::UserRole::OrganizationAdmin,
        owner_source: pplx_space_accounts::SandboxOwnerSource::Local,
        created_at: OffsetDateTime::now_utc(),
        updated_at: OffsetDateTime::now_utc(),
    };
    let delete = |key: &'static str| {
        let state = state.clone();
        let actor = actor.clone();
        let template = template.clone();
        async move {
            let mut headers = HeaderMap::new();
            headers.insert(IDEMPOTENCY_KEY_HEADER, key.parse().expect("header value"));
            let response = delete_template(
                State(state),
                Extension(AuthUser(actor)),
                headers,
                Path(template),
            )
            .await
            .into_response();
            assert_eq!(
                response.status(),
                StatusCode::ACCEPTED,
                "delete with key {key}"
            );
            let body: serde_json::Value = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), 100_000)
                    .await
                    .expect("response body"),
            )
            .expect("json response");
            body["operation_id"]
                .as_str()
                .expect("operation id in response")
                .to_string()
        }
    };
    let recorded_operation = || async {
        pplx_space_template_store::templates::delete_state(&db.pool, &template)
            .await
            .expect("template row read")
            .expect("template row")
            .delete_operation_id
            .expect("delete operation recorded")
    };

    let first = delete("failed-delete-retry-first").await;
    let first_id = recorded_operation().await;
    assert_eq!(
        first,
        pplx_space_public_api::OperationId::from_uuid(first_id).to_string()
    );

    // While the first operation is active, a new request joins it.
    assert_eq!(
        delete("failed-delete-retry-join").await,
        first,
        "an active delete is joined, not replaced"
    );

    // The dispatcher fails the operation, e.g. after exhausting its retry
    // budget while a sandbox still used the template on a node.
    fail_delete_operation(
        &db.pool,
        pplx_space_public_api::OperationId::from_uuid(first_id),
    )
    .await?;

    let second = delete("failed-delete-retry-second").await;
    assert_ne!(second, first, "a failed delete must be replaced");
    let second_id = recorded_operation().await;
    assert_eq!(
        second,
        pplx_space_public_api::OperationId::from_uuid(second_id).to_string()
    );
    let desired_state = template_desired_state(&db.pool, &template).await?;
    let operation_state = stored_operation_state(&db.pool, second_id).await?;
    assert_eq!(desired_state, TemplateDesiredState::Deleting.as_str());
    assert_eq!(operation_state, "queued", "the replacement is dispatchable");

    // Replaying any key joins the active replacement rather than reviving
    // the failed operation.
    assert_eq!(delete("failed-delete-retry-first").await, second);
    assert_eq!(recorded_operation().await, second_id);

    // The replacement fails too. Replaying the first key answers with its
    // original, failed operation and must not reinstall it as the current
    // delete; a fresh key then starts a dispatchable third attempt.
    fail_delete_operation(
        &db.pool,
        pplx_space_public_api::OperationId::from_uuid(second_id),
    )
    .await?;
    assert_eq!(delete("failed-delete-retry-first").await, first);
    assert_eq!(
        recorded_operation().await,
        second_id,
        "a terminal replayed operation leaves the current delete untouched"
    );
    let third = delete("failed-delete-retry-third").await;
    assert_ne!(third, first);
    assert_ne!(third, second);
    let third_id = recorded_operation().await;
    assert_eq!(
        third,
        pplx_space_public_api::OperationId::from_uuid(third_id).to_string()
    );
    let third_state = stored_operation_state(&db.pool, third_id).await?;
    assert_eq!(third_state, "queued", "the third attempt is dispatchable");
    Ok(())
}

/// A delete is refused up front while anything still uses the template: its
/// operation could never delete releases that warm pools hold, and would
/// retry until its budget ran out. Each use is named in the message and the
/// details, the advice matches how that use clears, and the refusal leaves
/// no operation and no `deleting` state behind.
#[tokio::test]
async fn delete_is_refused_while_the_template_is_in_use() -> TestResult {
    enum Use {
        EnabledPoolConfig,
        EnabledPolicy,
        OpenSlot,
        ClaimedSlot,
        SandboxHeldSlot,
        ManySandboxHeldSlots,
    }
    const DRAIN: &str = "wait for their open slots to drain; a slot claimed by a create \
                         still in flight settles within minutes, when the create finishes \
                         or the stale claim is swept";
    const RETIRE: &str = "clears when that sandbox's pod is retired, for example when the \
                          sandbox is deleted or suspended";
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let uses = [
        Use::EnabledPoolConfig,
        Use::EnabledPolicy,
        Use::OpenSlot,
        Use::ClaimedSlot,
        Use::SandboxHeldSlot,
        Use::ManySandboxHeldSlots,
    ];
    for (index, template_use) in (0_u8..).zip(uses) {
        let template = TemplateName::parse(format!("in-use-{index}"))?;
        insert_template(&db.pool, &template).await?;
        let release = insert_release(&db.pool, &template, 0x30 + index).await?;
        let (expected, details, advice) = match template_use {
            Use::EnabledPoolConfig => {
                let id =
                    insert_pool_config(&db.pool, release, PoolConfigOwner::Manual, true).await?;
                (
                    format!("enabled warm-pool configs {id} (manual)"),
                    vec![("enabled_pool_config_ids", id.to_string())],
                    DRAIN,
                )
            }
            Use::EnabledPolicy => {
                insert_policy(&db.pool, &template, true).await?;
                (
                    "enabled warm-pool policies 2 vCPU/4096 MiB".to_string(),
                    vec![("enabled_pool_policies", "2 vCPU/4096 MiB".to_string())],
                    DRAIN,
                )
            }
            Use::OpenSlot => {
                let config =
                    insert_pool_config(&db.pool, release, PoolConfigOwner::Manual, false).await?;
                insert_pool_slot(&db.pool, config, release, &template, PoolSlotState::Ready)
                    .await?;
                (
                    "1 open warm-pool slot".to_string(),
                    vec![("open_pool_slots", "1".to_string())],
                    DRAIN,
                )
            }
            // A claim has no sandbox row until its bind commits, so there is
            // no sandbox to name or delete: the slot settles on its own.
            Use::ClaimedSlot => {
                let config =
                    insert_pool_config(&db.pool, release, PoolConfigOwner::Manual, false).await?;
                insert_pool_slot(&db.pool, config, release, &template, PoolSlotState::Claimed)
                    .await?;
                (
                    "1 open warm-pool slot".to_string(),
                    vec![("open_pool_slots", "1".to_string())],
                    DRAIN,
                )
            }
            Use::SandboxHeldSlot => {
                let config =
                    insert_pool_config(&db.pool, release, PoolConfigOwner::Manual, false).await?;
                let sandbox =
                    insert_pool_slot(&db.pool, config, release, &template, PoolSlotState::Bound)
                        .await?;
                (
                    format!(
                        "1 warm-pool slot held by a sandbox created from the pool \
                         (sandbox {sandbox})"
                    ),
                    vec![
                        ("sandbox_held_pool_slots", "1".to_string()),
                        ("pool_slot_sandbox_ids", sandbox.to_string()),
                    ],
                    RETIRE,
                )
            }
            Use::ManySandboxHeldSlots => {
                let config =
                    insert_pool_config(&db.pool, release, PoolConfigOwner::Manual, false).await?;
                let mut sandboxes = Vec::new();
                for _ in 0..6 {
                    sandboxes.push(
                        insert_pool_slot(
                            &db.pool,
                            config,
                            release,
                            &template,
                            PoolSlotState::Bound,
                        )
                        .await?,
                    );
                }
                // With no claim times the store names the lowest ids.
                sandboxes.sort_unstable();
                let named = sandboxes[..5]
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>();
                (
                    format!(
                        "6 warm-pool slots held by sandboxes created from the pool \
                         (including sandboxes {})",
                        named.join(", ")
                    ),
                    vec![
                        ("sandbox_held_pool_slots", "6".to_string()),
                        ("pool_slot_sandbox_ids", named.join(",")),
                    ],
                    RETIRE,
                )
            }
        };

        let (status, body) = request_template_delete(&state, &template, "in-use").await?;

        assert_eq!(status, StatusCode::CONFLICT, "{expected}: {body}");
        let message = body["message"].as_str().unwrap_or_default();
        assert!(message.contains(&expected), "{expected}: {message}");
        for remedy in [DRAIN, RETIRE] {
            assert_eq!(
                message.contains(remedy),
                remedy == advice,
                "{remedy}: {message}"
            );
        }
        let mut expected_details = vec![serde_json::json!({
            "key": "reason",
            "value": "template_in_use",
        })];
        expected_details.extend(
            details
                .into_iter()
                .map(|(key, value)| serde_json::json!({ "key": key, "value": value })),
        );
        assert_eq!(
            body["details"],
            serde_json::Value::Array(expected_details),
            "{expected}"
        );
        let operations = operations_on(&db.pool, &template).await?;
        assert_eq!(operations, 0, "{expected}");
        assert_eq!(
            template_desired_state(&db.pool, &template).await?,
            TemplateDesiredState::Present.as_str(),
            "{expected}"
        );
    }
    Ok(())
}

/// The use check reads on the delete's idempotency admission transaction, so
/// a refused delete needs one connection: on a one-connection pool it still
/// answers 409 instead of waiting for a second connection.
#[tokio::test]
async fn an_in_use_refusal_needs_one_connection() -> TestResult {
    let db = pg_test_db().await?;
    let template = TemplateName::parse("in-use-one-connection")?;
    insert_template(&db.pool, &template).await?;
    insert_release(&db.pool, &template, 0x50).await?;
    insert_policy(&db.pool, &template, true).await?;
    let one_connection = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect(&db.database_url)
        .await?;
    let state = crate::routes::test_app_state_from_pool(one_connection).await?;

    let (status, body) = request_template_delete(&state, &template, "one-connection").await?;

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["details"][0]["value"], "template_in_use", "{body}");
    Ok(())
}

/// A use that appears after the delete was accepted fails its operation for
/// good with the same refusal instead of retrying, and the template stays
/// `deleting`. An enabled policy holds no release key, so only the
/// operation's own re-check catches it. While the use remains, a replay of
/// the first key still answers with its operation and a new key is refused.
/// Once the use is gone, a new delete replaces the failed one and completes.
#[tokio::test]
async fn a_use_added_after_the_delete_was_accepted_fails_the_operation() -> TestResult {
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let template = TemplateName::parse("late-policy")?;
    insert_template(&db.pool, &template).await?;
    insert_release(&db.pool, &template, 0x40).await?;
    let executor =
        crate::public_template_operations::DeleteTemplateOperationExecutor::new(db.pool.clone());

    let (status, body) = request_template_delete(&state, &template, "late-policy-first").await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let first = recorded_delete_operation(&db.pool, &template).await?;
    insert_policy(&db.pool, &template, true).await?;
    let result = executor
        .execute(&claimed_delete_operation(first, &template))
        .await;

    assert_eq!(
        result.state,
        pplx_space_public_api::OperationState::Failed,
        "{}",
        result.progress_message
    );
    assert_eq!(result.terminal_error_code, Some(PublicErrorCode::Conflict));
    assert!(
        result
            .progress_message
            .contains("enabled warm-pool policies 2 vCPU/4096 MiB"),
        "{}",
        result.progress_message
    );
    assert_eq!(
        template_desired_state(&db.pool, &template).await?,
        TemplateDesiredState::Deleting.as_str()
    );

    // The dispatcher records the failure; the operator disables the policy.
    fail_delete_operation(&db.pool, first).await?;

    // While the use remains, replaying the first key answers with its
    // original, failed operation, as any replay does, and a new key is
    // refused without recording an operation.
    let (status, body) = request_template_delete(&state, &template, "late-policy-first").await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["operation_id"], first.to_string(), "{body}");
    let (status, body) = request_template_delete(&state, &template, "late-policy-refused").await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["details"][0]["value"], "template_in_use", "{body}");
    assert_eq!(recorded_delete_operation(&db.pool, &template).await?, first);
    let operations = operations_on(&db.pool, &template).await?;
    assert_eq!(operations, 1, "neither request recorded an operation");

    // The admin warm-pool route's write, the policy `insert_policy` made
    // turned off.
    let disabled = pplx_space_cluster_pool::upsert_fc_warm_pool_policy(
        &db.pool,
        &pplx_space_cluster_pool::WarmPoolPolicyUpsert {
            template_name: template.as_str(),
            vcpu: 2,
            memory_mib: 4096,
            disk_mib: None,
            min_ready_slots: 1,
            max_ready_slots: 2,
            refill_per_tick: 5,
            max_warming_slots: 10,
            retain_releases: 2,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            enabled: false,
            reset_disk_to_template_default: false,
            reset_disk_io_to_default: false,
        },
    )
    .await?;
    if disabled.created_at == disabled.updated_at {
        return Err("the policy to disable was not there".into());
    }

    let (status, body) = request_template_delete(&state, &template, "late-policy-second").await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let second = recorded_delete_operation(&db.pool, &template).await?;
    assert_ne!(second, first, "the failed delete is replaced");
    let result = executor
        .execute(&claimed_delete_operation(second, &template))
        .await;
    assert_eq!(
        result.state,
        pplx_space_public_api::OperationState::Succeeded,
        "{}",
        result.progress_message
    );
    assert_eq!(
        template_desired_state(&db.pool, &template).await?,
        TemplateDesiredState::Deleted.as_str()
    );
    Ok(())
}

/// Fail delete operation `operation_id` as the dispatcher does: claim it,
/// then record its terminal failure.
async fn fail_delete_operation(
    pool: &sqlx::PgPool,
    operation_id: pplx_space_public_api::OperationId,
) -> TestResult {
    use crate::public_operations::{
        ClaimLimits, ClaimPublicOperations, FailClaimedPublicOperation, PublicOperationStore,
    };

    let store = PublicOperationStore::new(pool.clone());
    let mut claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: crate::public_operation_driver::DEFAULT_CLAIM_STALE_AFTER,
            claimable_kinds: &[OperationKind::DeleteTemplate],
        })
        .await?;
    let claimed = claim
        .operations
        .pop()
        .ok_or("no delete operation is claimable")?;
    if claimed.id != operation_id {
        return Err(format!("claimed {} rather than {operation_id}", claimed.id).into());
    }
    let failed = store
        .fail_claimed_operation(FailClaimedPublicOperation {
            claim_token: claim.claim_token,
            operation_id,
            progress_message: "synthetic delete failure".to_string(),
            terminal_error_code: PublicErrorCode::OperationFailed,
            terminal_error_json: serde_json::json!({}),
        })
        .await?;
    if !failed {
        return Err(format!("the claim on {operation_id} was lost").into());
    }
    Ok(())
}

fn template_admin() -> User {
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};

    User {
        id: UserId::from_uuid(SEED_USER_ID),
        email: "template-admin@example.test".to_string(),
        password_hash: String::new(),
        display_name: "template admin".to_string(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        role: crate::user_role::UserRole::OrganizationAdmin,
        owner_source: pplx_space_accounts::SandboxOwnerSource::Local,
        created_at: OffsetDateTime::now_utc(),
        updated_at: OffsetDateTime::now_utc(),
    }
}

async fn request_template_delete(
    state: &AppState,
    template: &TemplateName,
    idempotency_key: &str,
) -> TestResult<(StatusCode, serde_json::Value)> {
    let mut headers = HeaderMap::new();
    headers.insert(IDEMPOTENCY_KEY_HEADER, idempotency_key.parse()?);
    let response = delete_template(
        State(state.clone()),
        Extension(AuthUser(template_admin())),
        headers,
        Path(template.clone()),
    )
    .await
    .into_response();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 100_000).await?;
    Ok((status, serde_json::from_slice(&body)?))
}

async fn recorded_delete_operation(
    pool: &sqlx::PgPool,
    template: &TemplateName,
) -> TestResult<pplx_space_public_api::OperationId> {
    let id = pplx_space_template_store::templates::delete_state(pool, template)
        .await?
        .ok_or("no template row")?
        .delete_operation_id;
    Ok(pplx_space_public_api::OperationId::from_uuid(
        id.ok_or("no delete operation recorded")?,
    ))
}

async fn template_desired_state(
    pool: &sqlx::PgPool,
    template: &TemplateName,
) -> TestResult<String> {
    Ok(
        pplx_space_template_store::templates::desired_state(pool, template)
            .await?
            .ok_or("no template row")?,
    )
}

/// The stored state of operation `operation_id`.
async fn stored_operation_state(pool: &sqlx::PgPool, operation_id: Uuid) -> TestResult<String> {
    Ok(pplx_space_public_operation_store::operations::fetch_admin(
        pool,
        pplx_space_public_api::OperationId::from_uuid(operation_id),
    )
    .await?
    .ok_or("no operation row")?
    .operation
    .state
    .as_str()
    .to_owned())
}

/// How many operations target `template`, in any state and organization.
async fn operations_on(pool: &sqlx::PgPool, template: &TemplateName) -> TestResult<usize> {
    Ok(pplx_space_public_operation_store::operations::list_admin(
        pool,
        pplx_space_public_operation_store::operations::AdminOperationFilter {
            org_id: None,
            state: None,
            kind: None,
            target_type: None,
            target_ids: Some(vec![template.as_str().to_owned()]),
            limit: i64::MAX,
        },
    )
    .await?
    .len())
}

/// `template` as the admin listing reads it.
async fn listed_template(
    pool: &sqlx::PgPool,
    template: &TemplateName,
) -> TestResult<pplx_space_template_store::templates::AdminTemplate<serde_json::Value>> {
    Ok(
        pplx_space_template_store::templates::list_admin::<serde_json::Value>(pool, Some(template))
            .await?
            .into_iter()
            .next()
            .ok_or("the template is not listed")?,
    )
}

/// `template`'s description, as the admin listing reads it.
async fn listed_description(
    pool: &sqlx::PgPool,
    template: &TemplateName,
) -> TestResult<Option<String>> {
    Ok(listed_template(pool, template).await?.description)
}

/// Template delete takes the same `Idempotency-Key` rule as the native routes.
#[test]
fn template_delete_idempotency_key_is_header_text_within_the_cap() {
    let with_key = |value: &[u8]| {
        let mut headers = HeaderMap::new();
        headers.insert(
            IDEMPOTENCY_KEY_HEADER,
            axum::http::HeaderValue::from_bytes(value).unwrap(),
        );
        headers
    };
    let max = "k".repeat(1024);
    assert_eq!(
        template_delete_idempotency_key(&with_key(max.as_bytes()))
            .unwrap()
            .as_str(),
        max
    );

    for (headers, message) in [
        (HeaderMap::new(), "Idempotency-Key header is required"),
        (
            with_key(format!("{max}k").as_bytes()),
            "Idempotency-Key exceeds 1024 bytes",
        ),
        (
            with_key("clé".as_bytes()),
            "Idempotency-Key must contain only printable ASCII characters, spaces and tabs",
        ),
    ] {
        let error = template_delete_idempotency_key(&headers).unwrap_err();
        assert_eq!(error.0, StatusCode::BAD_REQUEST, "{message}");
        assert_eq!(error.1.message, message);
    }
}

/// The peer address of each status call a fake builder served: one entry per
/// call, and one distinct address per client connection.
type BuilderCalls = std::sync::Arc<std::sync::Mutex<Vec<std::net::SocketAddr>>>;

/// Serve a builder's `GetBuildTemplateStatus` for the given jobs, recording
/// each call's connection. A job it does not know answers gRPC `NOT_FOUND`.
async fn spawn_status_builder(
    jobs: HashMap<String, build_proto::GetBuildStatusResponse>,
    calls: BuilderCalls,
    shutdown: tokio_util::sync::CancellationToken,
) -> TestResult<std::net::SocketAddr> {
    use axum::body::{Body, Bytes};
    use axum::http::{HeaderMap, header};
    use http_body_util::StreamBody;
    use hyper::body::Frame;
    use prost::Message as _;

    let builder = axum::Router::new().route(
        "/space.node.api.v1.BuilderApi/GetBuildTemplateStatus",
        axum::routing::post(
            move |axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<
                std::net::SocketAddr,
            >,
                  body: Bytes| {
                let jobs = jobs.clone();
                let calls = calls.clone();
                async move {
                    calls.lock().unwrap().push(peer);
                    let request = build_proto::GetBuildStatusRequest::decode(&body[5..]).unwrap();
                    let mut trailers = HeaderMap::new();
                    let mut frames = Vec::new();
                    match jobs.get(&request.job_id) {
                        Some(response) => {
                            let response = response.encode_to_vec();
                            let mut frame = vec![0];
                            frame.extend_from_slice(
                                &u32::try_from(response.len()).unwrap().to_be_bytes(),
                            );
                            frame.extend_from_slice(&response);
                            frames.push(Ok::<_, std::convert::Infallible>(Frame::data(
                                Bytes::from(frame),
                            )));
                            trailers.insert("grpc-status", "0".parse().unwrap());
                        }
                        None => {
                            trailers.insert("grpc-status", "5".parse().unwrap());
                            trailers.insert("grpc-message", "build job not found".parse().unwrap());
                        }
                    }
                    frames.push(Ok(Frame::trailers(trailers)));
                    (
                        [(header::CONTENT_TYPE, "application/grpc")],
                        Body::new(StreamBody::new(tokio_stream::iter(frames))),
                    )
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(async move {
        axum::serve(
            listener,
            builder.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
        .unwrap();
    });
    Ok(address)
}

/// A Direct builder that unpinned discovery can pick: registered, routed to
/// `endpoint`, with a fresh ready status snapshot.
async fn insert_direct_builder(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    endpoint: std::net::SocketAddr,
) -> TestResult {
    seed_node(
        pool,
        node_id,
        "127.0.0.1",
        pplx_space_node_model::NodeRole::Builder,
        pplx_space_node_model::SubstrateKind::Space,
        "registered",
    )
    .await?;
    seed_direct_registration(
        pool,
        node_id,
        Some(&format!("builder-{node_id}")),
        &endpoint.to_string(),
    )
    .await?;
    publish_ready_status(pool, node_id).await
}

/// Publish a ready, healthy status for registered node `node_id`, fresh for
/// an hour, as a node-state publication writes it.
async fn publish_ready_status(pool: &sqlx::PgPool, node_id: NodeId) -> TestResult {
    use pplx_space_node_status_store::{
        EnvironmentRefsWrite, LocalBackupReportedAt, NodeStatusPublication,
    };

    pplx_space_node_status_store::upsert_from_publish(
        pool,
        &NodeStatusPublication {
            node_id,
            reported_window_secs: Some(3600.0),
            scheduling_status: Some("ready"),
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            // Any node-ctl status records the node healthy.
            node_ctl: Some(&serde_json::json!({})),
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at: LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy: None,
            default_window_secs: 3600.0,
            environment_refs: EnvironmentRefsWrite::Preserve,
        },
    )
    .await?;
    let published = pplx_space_node_status_store::status_summaries::<
        serde_json::Value,
        serde_json::Value,
    >(pool, &[node_id])
    .await?;
    if published.is_empty() {
        return Err(format!("node {node_id} is not registered").into());
    }
    Ok(())
}

/// The builds listing reads the recorded jobs newest first, bounded by
/// `limit`, and reports what each job's builder answers: success with its
/// content hash, failure with its error, and a status for another template as
/// a `status_error`. A builder that cannot be reached stamps one error on each
/// of its jobs without a call, a job with no pinned builder is asked through
/// unpinned discovery, and the reachable builder gets one call per job. A template
/// with no builds lists none; an unknown template is a 404.
#[tokio::test]
async fn template_builds_list_reports_each_jobs_builder_status() -> TestResult {
    // The fake builder speaks plaintext gRPC and ignores the bearer token.
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("synthetic-test-token")),
        ),
    ]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let managing_org_id =
        pplx_space_accounts_store::clusters::cluster_managing_org_id(&db.pool).await?;
    let actor = User {
        id: UserId::new(),
        email: "builds-test@example.invalid".into(),
        password_hash: String::new(),
        display_name: "Builds test".into(),
        org_id: managing_org_id,
        role: crate::user_role::UserRole::OrganizationAdmin,
        owner_source: pplx_space_accounts::SandboxOwnerSource::Local,
        created_at: time::OffsetDateTime::UNIX_EPOCH,
        updated_at: time::OffsetDateTime::UNIX_EPOCH,
    };
    let built = TemplateName::parse("synthetic-built")?;
    let unbuilt = TemplateName::parse("synthetic-unbuilt")?;
    insert_template(&db.pool, &built).await?;
    insert_template(&db.pool, &unbuilt).await?;

    let [succeeded, failed, foreign, down_a, down_b, unpinned] =
        std::array::from_fn(|_| BuildRunId::new());
    let status = |template: &str, state: build_proto::BuildState, hash: &str, error: &str| {
        build_proto::GetBuildStatusResponse {
            state: state as i32,
            template_id: template.to_string(),
            template_version: String::new(),
            content_hash: hash.to_string(),
            error: error.to_string(),
        }
    };
    let hash = "blake3:1111111111111111111111111111111111111111111111111111111111111111";
    let jobs = HashMap::from([
        (
            succeeded.to_string(),
            status(built.as_str(), build_proto::BuildState::Succeeded, hash, ""),
        ),
        (
            failed.to_string(),
            status(
                built.as_str(),
                build_proto::BuildState::Failed,
                "",
                "step 1 failed",
            ),
        ),
        (
            foreign.to_string(),
            status(
                "synthetic-other",
                build_proto::BuildState::Succeeded,
                hash,
                "",
            ),
        ),
        (
            unpinned.to_string(),
            status(built.as_str(), build_proto::BuildState::Running, "", ""),
        ),
    ]);
    let calls = BuilderCalls::default();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let _stop = shutdown.clone().drop_guard();
    let reachable = NodeId::new();
    insert_direct_builder(
        &db.pool,
        reachable,
        spawn_status_builder(jobs, calls.clone(), shutdown).await?,
    )
    .await?;
    // A builder row with no route, so resolving its client fails.
    let unreachable = NodeId::new();
    insert_node(
        &db.pool,
        unreachable,
        pplx_space_node_model::NodeRole::Builder,
    )
    .await?;

    // Newest first: (job, builder). Each is recorded in its own statement,
    // oldest first, so each is newer than the last; the oldest only has its
    // spec, as a build not yet submitted.
    let recorded: [(Option<BuildRunId>, Option<NodeId>); 7] = [
        (Some(succeeded), Some(reachable)),
        (Some(failed), Some(reachable)),
        (Some(foreign), Some(reachable)),
        (Some(down_a), Some(unreachable)),
        (Some(down_b), Some(unreachable)),
        (Some(unpinned), None),
        (None, None),
    ];
    for (index, (job, builder)) in recorded.into_iter().enumerate().rev() {
        let build_id = format!("build-{index}");
        let recorded = match job {
            Some(daemon_job_id) => {
                pplx_space_template_store::build_jobs::record_accepted(
                    &db.pool,
                    pplx_space_template_store::build_jobs::AcceptedBuild {
                        template: &built,
                        build_id: &build_id,
                        daemon_job_id,
                        builder_node_id: builder,
                        org_id: managing_org_id,
                    },
                )
                .await?
            }
            None => {
                pplx_space_template_store::build_jobs::record_spec(
                    &db.pool,
                    &built,
                    &build_id,
                    managing_org_id,
                    pplx_space_template_store::build_jobs::BuildSpec {
                        tags: &[],
                        cpu_count: None,
                        memory_mb: None,
                    },
                )
                .await?
            }
        };
        if !recorded {
            return Err(format!("{build_id} was not recorded").into());
        }
    }

    let list = |template: &TemplateName, limit: Option<u32>| {
        list_template_builds(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(template.clone()),
            axum::extract::Query(ListTemplateBuildsQuery { limit }),
        )
    };
    let read = |response: axum::response::Response| async move {
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 100_000).await?;
        TestResult::Ok((status, serde_json::from_slice::<serde_json::Value>(&body)?))
    };

    let (status, body) = read(list(&built, None).await.into_response()).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let entries: Vec<TemplateBuildListEntry> = serde_json::from_value(body)?;
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.job_id.clone())
            .collect::<Vec<_>>(),
        [succeeded, failed, foreign, down_a, down_b, unpinned].map(|job| job.to_string())
    );
    let reported: Vec<_> = entries
        .iter()
        .map(|entry| {
            (
                entry.builder_node_id,
                entry.state,
                entry.content_hash.as_deref(),
                entry.error.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        reported,
        vec![
            (
                Some(reachable),
                Some(TemplateBuildStateResponse::Succeeded),
                Some(hash),
                None
            ),
            (
                Some(reachable),
                Some(TemplateBuildStateResponse::Failed),
                None,
                Some("step 1 failed")
            ),
            (Some(reachable), None, None, None),
            (Some(unreachable), None, None, None),
            (Some(unreachable), None, None, None),
            (None, Some(TemplateBuildStateResponse::Running), None, None),
        ],
        "{entries:#?}"
    );
    assert_eq!(
        entries[2].status_error.as_deref(),
        Some("builder reported the job for another template")
    );
    let down_error = entries[3]
        .status_error
        .clone()
        .expect("unreachable builder");
    assert_eq!(
        entries[4].status_error.as_deref(),
        Some(down_error.as_str())
    );
    for entry in [&entries[0], &entries[1], &entries[5]] {
        assert_eq!(entry.status_error, None, "{entry:?}");
    }
    // Four jobs reached the reachable builder: three pinned to it, and the
    // unpinned one through discovery. The unreachable builder's two got none.
    // They arrived over one connection per resolved client: one for the
    // three pinned jobs, one for discovery's.
    let calls = calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 4);
    assert_eq!(
        calls.iter().collect::<std::collections::HashSet<_>>().len(),
        2,
        "{calls:?}"
    );

    let (_, body) = read(list(&built, Some(1)).await.into_response()).await?;
    assert_eq!(body.as_array().map(Vec::len), Some(1));
    assert_eq!(body[0]["job_id"], succeeded.to_string());

    let (status, body) = read(list(&unbuilt, None).await.into_response()).await?;
    assert_eq!((status, body), (StatusCode::OK, serde_json::json!([])));

    for limit in [0, MAX_TEMPLATE_BUILDS_LIMIT + 1] {
        let (status, _) = read(list(&built, Some(limit)).await.into_response()).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "limit {limit}");
    }
    let missing = TemplateName::parse("synthetic-missing")?;
    let (status, _) = read(list(&missing, None).await.into_response()).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}

/// An admin can't tag a twin (tags resolve to the original) or delete an
/// original that has twins (a twin would become the original); deleting the
/// twin, then the original, works. The twin is inserted as a runtime upgrade
/// campaign inserts one.
#[tokio::test]
async fn admin_tags_and_deletes_keep_the_original_release() -> TestResult {
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let template = TemplateName::parse("twin-admin")?;
    insert_template_owned_by(&db.pool, &template, Some(actor.org_id)).await?;
    let original = register_release(
        &db.pool,
        &template,
        "sha256:1818181818181818181818181818181818181818181818181818181818181818",
        Some(actor.org_id),
    )
    .await?;
    // A twin shares its original's storage locations; give it one.
    let location = "s3://synthetic-bucket/twin-admin".to_owned();
    pplx_space_template_release_store::registration::insert_storage_location(
        &db.pool, original, None, &location,
    )
    .await?
    .ok_or("the original is gone")?;
    let environment = format!("sha256:{}", "7".repeat(64));
    let mut campaign = pplx_space_postgres_pool::Db::from(db.pool.clone())
        .begin()
        .await?;
    let twin = match pplx_space_template_release_store::insert_twin(
        &mut campaign,
        original,
        pplx_space_template_release_store::PartitionSelector {
            environment: environment.parse::<pplx_space_execution_spec::EnvironmentReference>()?,
            includes_unbound: false,
        },
        &serde_json::json!({ "environment": environment }),
        std::slice::from_ref(&location),
    )
    .await?
    {
        pplx_space_template_release_store::InsertTwin::Inserted(twin) => twin,
        other => return Err(format!("the twin wasn't inserted: {other:?}").into()),
    };
    campaign.commit().await?;

    let tag = |release_id: Uuid| {
        let state = state.clone();
        let actor = actor.clone();
        async move {
            tag_template_release(
                State(state),
                Extension(AuthUser(actor)),
                Path(release_id),
                Json(TemplateReleaseTagRequest {
                    tag: "prod".to_string(),
                    expected_current_release_id: None,
                }),
            )
            .await
            .into_response()
            .status()
        }
    };
    let delete = |release_id: Uuid| {
        let state = state.clone();
        let actor = actor.clone();
        async move {
            delete_template_release(State(state), Extension(AuthUser(actor)), Path(release_id))
                .await
                .into_response()
                .status()
        }
    };

    assert_eq!(
        tag(twin).await,
        StatusCode::CONFLICT,
        "a twin can't be tagged"
    );
    assert_eq!(tag(original).await, StatusCode::OK);
    pplx_space_template_store::release_tags::delete_for_release(&db.pool, original).await?;
    assert_eq!(
        delete(original).await,
        StatusCode::CONFLICT,
        "an original with twins can't be deleted"
    );
    assert_eq!(delete(twin).await, StatusCode::NO_CONTENT);
    assert_eq!(delete(original).await, StatusCode::NO_CONTENT);
    Ok(())
}

/// A digest stored under both spellings: an admin can tag only its original
/// (`pplx_space_template_release_original::digest_original`), the release the
/// internal API's tag writer and every lookup without an environment resolve.
/// The other spelling's original and every twin are refused, and so is
/// deleting the digest original while any tag on the other spelling's
/// original serves it.
#[rstest::rstest]
#[case::without_twins(false)]
#[case::with_twins(true)]
#[tokio::test]
async fn admin_tags_only_the_digest_original(#[case] twins: bool) -> TestResult {
    use pplx_space_template_release_store::spelling_pairs::seed_spelling_pairs;
    use pplx_space_template_store::test_support::tag_release;
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let template = TemplateName::parse("spelling-pairs")?;
    insert_template_owned_by(&db.pool, &template, Some(actor.org_id)).await?;
    let twin_metadata = twins.then_some(r#"{"environment": "fixture-twin"}"#);
    let pairs = seed_spelling_pairs(&db.pool, template.as_str(), twin_metadata).await?;

    for pair in &pairs {
        for release_id in pair.releases() {
            let status = tag_template_release(
                State(state.clone()),
                Extension(AuthUser(actor.clone())),
                Path(release_id),
                Json(TemplateReleaseTagRequest {
                    tag: "prod".to_string(),
                    expected_current_release_id: None,
                }),
            )
            .await
            .into_response()
            .status();
            let expected = if release_id == pair.original {
                StatusCode::OK
            } else {
                StatusCode::CONFLICT
            };
            assert_eq!(status, expected, "{release_id} of {pair:?}");
        }
        // A tag left on the other spelling's original, as one written before
        // the shared rule can be, serves the digest original, so deleting
        // the digest original is refused: the tag would outlive it and
        // resolve to another release.
        tag_release(&db.pool, template.as_str(), pair.other(), "legacy").await?;
        let delete = || {
            delete_template_release(
                State(state.clone()),
                Extension(AuthUser(actor.clone())),
                Path(pair.original),
            )
        };
        let status = delete().await.into_response().status();
        assert_eq!(status, StatusCode::CONFLICT, "delete {pair:?}");
        if !twins {
            // Once nothing else serves it, its own `prod` tag goes with it.
            pplx_space_template_store::release_tags::delete_for_release(&db.pool, pair.other())
                .await?;
            let status = delete().await.into_response().status();
            assert_eq!(status, StatusCode::NO_CONTENT, "delete {pair:?}");
        }
    }
    Ok(())
}

/// Deleting a digest original waits for a tag insert on the other spelling,
/// as a writer that predates the shared rule makes without the template
/// lock, and then refuses: the tag it waited for serves the digest original.
#[tokio::test]
async fn deleting_a_digest_original_waits_for_a_tag_on_the_other_spelling() -> TestResult {
    use pplx_space_template_release_store::spelling_pairs::seed_spelling_pairs;
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let template = TemplateName::parse("spelling-delete-lock")?;
    insert_template_owned_by(&db.pool, &template, Some(actor.org_id)).await?;
    let pair = seed_spelling_pairs(&db.pool, template.as_str(), None)
        .await?
        .into_iter()
        .next()
        .ok_or("no spelling pair seeded")?;

    // The older writer's uncommitted tag insert on the other spelling.
    let mut writer = db.pool.begin().await?;
    insert_tag(&mut *writer, pair.other(), &template, "legacy").await?;

    let original = pair.original;
    let delete = tokio::spawn(async move {
        delete_template_release(State(state), Extension(AuthUser(actor)), Path(original))
            .await
            .into_response()
            .status()
    });
    crate::test_support::wait_until_blocked_by(&mut *writer).await?;
    assert!(!delete.is_finished(), "the delete waits for the tag insert");
    writer.commit().await?;
    assert_eq!(delete.await?, StatusCode::CONFLICT);
    let tagged = if pplx_space_template_release_store::release_subject(&db.pool, original)
        .await?
        .is_some()
    {
        tagged_release(&db.pool, &template, "legacy").await?
    } else {
        None
    };
    assert_eq!(tagged, Some(pair.other()), "the original and its tag stay");
    Ok(())
}

/// Deleting a release waits for the parent template's row lock, which a
/// release registration holds while it inserts, so the twin check and the
/// delete can't interleave with a registration adding the release's first
/// twin.
#[tokio::test]
async fn deleting_a_release_waits_for_a_registration_holding_the_template() -> TestResult {
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let template = TemplateName::parse("twin-delete-lock")?;
    insert_template_owned_by(&db.pool, &template, Some(actor.org_id)).await?;
    let release = register_release(
        &db.pool,
        &template,
        "sha256:1919191919191919191919191919191919191919191919191919191919191919",
        Some(actor.org_id),
    )
    .await?;

    // A registration's publication lock.
    let mut registration = db.pool.begin().await?;
    pplx_space_template_store::templates::lock_publication_owner(&mut *registration, &template)
        .await?
        .ok_or("the template is gone")?;

    let delete = tokio::spawn(async move {
        delete_template_release(State(state), Extension(AuthUser(actor)), Path(release))
            .await
            .into_response()
            .status()
    });
    crate::test_support::wait_until_blocked_by(&mut *registration).await?;
    assert!(
        !delete.is_finished(),
        "the delete waits for the template lock"
    );
    registration.commit().await?;
    assert_eq!(delete.await?, StatusCode::NO_CONTENT);
    Ok(())
}

/// Tagging a release takes the template row before the release row, as
/// deleting one does, so the two queue instead of deadlocking: while a tag
/// waits for the release row, it already holds the template.
#[tokio::test]
async fn tagging_a_release_locks_the_template_before_the_release() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(6).await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let template = TemplateName::parse("tag-lock-order")?;
    insert_template_owned_by(&db.pool, &template, Some(actor.org_id)).await?;
    let release = register_release(
        &db.pool,
        &template,
        "sha256:2020202020202020202020202020202020202020202020202020202020202020",
        Some(actor.org_id),
    )
    .await?;

    // A registration's metadata check and fill holds the release row alone.
    let mut holder = db.pool.begin().await?;
    pplx_space_template_release_store::registration::lock_execution_metadata(&mut *holder, release)
        .await?;
    let tag = tokio::spawn(async move {
        tag_template_release(
            State(state),
            Extension(AuthUser(actor)),
            Path(release),
            Json(TemplateReleaseTagRequest {
                tag: "prod".to_string(),
                expected_current_release_id: None,
            }),
        )
        .await
        .into_response()
        .status()
    });
    crate::test_support::wait_until_blocked_by(&mut *holder).await?;
    assert!(!tag.is_finished(), "the tag waits for the release row");
    let mut probe = db.pool.begin().await?;
    let template_lock = sqlx::query(sql!(
        "SELECT 1 FROM templates WHERE name = $1 FOR NO KEY UPDATE NOWAIT"
    ))
    .bind(template.as_str())
    .execute(&mut *probe)
    .await;
    assert!(
        template_lock.is_err(),
        "the waiting tag already holds the template row"
    );
    probe.rollback().await?;
    holder.commit().await?;
    assert_eq!(tag.await?, StatusCode::OK);
    Ok(())
}

/// An admin release delete and the template delete's final mark, run at
/// once, both finish. The admin delete takes the template row, then the
/// release's tags, storage locations and row; the mark has to take the
/// template row before any of those, or each ends up waiting on a row the
/// other holds. A third session holds the release's tag row so the two meet
/// in that order every run.
#[tokio::test]
async fn an_admin_release_delete_and_the_template_mark_queue_rather_than_deadlock() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(6).await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let template = TemplateName::parse("delete-lock-order")?;
    insert_template(&db.pool, &template).await?;
    let release = insert_release(&db.pool, &template, 0x21).await?;
    insert_tag(&mut *db.pool.acquire().await?, release, &template, "prod").await?;
    pplx_space_template_release_store::registration::insert_storage_location(
        &db.pool,
        release,
        None,
        "s3://synthetic-bucket/delete-lock-order",
    )
    .await?
    .ok_or("the release is gone")?;

    let operation =
        crate::routes::admin::test_fixtures::template_delete_fixtures::create_delete_operation(
            &db.pool, &template,
        )
        .await?;

    // The release's only tag, `prod`, locked as a tag move locks it.
    let mut holder = db.pool.begin().await?;
    let tagged = pplx_space_template_store::release_tags::current_release_locked(
        &mut *holder,
        template.as_str(),
        "prod",
    )
    .await?;
    if tagged != Some(release) {
        return Err(format!("prod names {tagged:?}, not {release}").into());
    }

    let admin = tokio::spawn({
        let actor = actor.clone();
        async move {
            delete_template_release(State(state), Extension(AuthUser(actor)), Path(release))
                .await
                .into_response()
                .status()
        }
    });
    wait_until_sessions_wait_on_locks(&db.pool, 1).await?;
    let mark = tokio::spawn({
        let pool = db.pool.clone();
        let template = template.clone();
        async move {
            crate::public_template_operations::mark_template_deleted(
                &pplx_space_postgres_pool::Db::from(pool.clone()),
                &template,
                operation.id.as_uuid(),
            )
            .await
        }
    });
    wait_until_sessions_wait_on_locks(&db.pool, 2).await?;
    holder.commit().await?;

    let admin = admin.await?;
    let mark = mark.await?;
    assert_eq!(admin, StatusCode::NO_CONTENT, "the admin delete");
    assert!(
        matches!(
            mark,
            Ok(crate::public_template_operations::MarkTemplateDeleted::Deleted)
        ),
        "the template mark: {:?}",
        mark.as_ref().err()
    );
    Ok(())
}

/// Wait until at least `sessions` sessions wait on a lock.
async fn wait_until_sessions_wait_on_locks(pool: &sqlx::PgPool, sessions: i64) -> TestResult {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let waiting: i64 = sqlx::query_scalar(sql!(
            "SELECT COUNT(*) FROM pg_stat_activity
              WHERE datname = current_database()
                AND wait_event_type = 'Lock'"
        ))
        .fetch_one(pool)
        .await?;
        if waiting >= sessions {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!("{waiting} of {sessions} sessions waited on a lock").into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

fn template_named<'a>(
    templates: &'a [crate::models::TemplateResponse],
    name: &str,
) -> Option<&'a crate::models::TemplateResponse> {
    templates.iter().find(|template| template.name == name)
}

#[tokio::test]
async fn create_template_rejects_egress_forward_rules() -> TestResult {
    let db = pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone())
        .await
        .expect("app state from the test pool");
    let actor = managing_org_admin(&db.pool).await?;
    let request: CreateTemplateRequest = serde_json::from_value(serde_json::json!({
        "name": "forward-rules-probe",
        "network_policy": crate::test_support::policy_with_egress_forward_rule(),
    }))?;

    let response = create_template(State(state), Extension(AuthUser(actor)), Json(request))
        .await
        .into_response();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let templates = pplx_space_template_store::templates::list_admin(&db.pool, None)
        .await?
        .into_iter()
        .map(template_response)
        .collect::<Vec<_>>();
    assert!(template_named(&templates, "forward-rules-probe").is_none());
    Ok(())
}

#[tokio::test]
async fn update_template_rejects_egress_forward_rules() -> TestResult {
    let db = pg_test_db().await?;
    let template = TemplateName::parse("forward-rules-update-probe")?;
    insert_template(&db.pool, &template).await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone())
        .await
        .expect("app state from the test pool");
    let actor = managing_org_admin(&db.pool).await?;
    let read = || async {
        let templates = pplx_space_template_store::templates::list_admin(&db.pool, None)
            .await?
            .into_iter()
            .map(template_response)
            .collect::<Vec<_>>();
        let found = template_named(&templates, template.as_str()).map(|found| {
            (
                found.network_policy.clone(),
                found.network_policy_generation,
            )
        });
        TestResult::Ok(found)
    };
    let before = read().await?;

    let response = update_template(
        State(state),
        Extension(AuthUser(actor)),
        Path(template.clone()),
        HeaderMap::new(),
        Json(UpdateTemplateRequest {
            description: None,
            default_auto_lifecycle: None,
            network_policy: Some(crate::test_support::policy_with_egress_forward_rule()),
            guest_config: None,
        }),
    )
    .await
    .into_response();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(read().await?, before);
    Ok(())
}

#[tokio::test]
async fn admin_template_writes_reject_two_label_wildcard_when_flag_is_off() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
        None,
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let existing = TemplateName::parse("two-label-update-off")?;
    insert_template(&db.pool, &existing).await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone())
        .await
        .expect("app state from the test pool");
    let actor = managing_org_admin(&db.pool).await?;
    let before = pplx_space_template_store::templates::list_admin(&db.pool, None)
        .await?
        .into_iter()
        .map(template_response)
        .collect::<Vec<_>>();
    let before_existing = template_named(&before, existing.as_str())
        .expect("existing template present")
        .network_policy
        .clone();
    let policy = crate::test_support::policy_with_two_label_wildcard_domain();

    let create_request: CreateTemplateRequest = serde_json::from_value(serde_json::json!({
        "name": "two-label-create-off",
        "network_policy": policy,
    }))?;
    let create_response = create_template(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        Json(create_request),
    )
    .await
    .into_response();
    assert_eq!(create_response.status(), StatusCode::BAD_REQUEST);

    let update_response = update_template(
        State(state),
        Extension(AuthUser(actor)),
        Path(existing.clone()),
        HeaderMap::new(),
        Json(UpdateTemplateRequest {
            description: None,
            default_auto_lifecycle: None,
            network_policy: Some(policy),
            guest_config: None,
        }),
    )
    .await
    .into_response();
    assert_eq!(update_response.status(), StatusCode::BAD_REQUEST);

    let templates = pplx_space_template_store::templates::list_admin(&db.pool, None)
        .await?
        .into_iter()
        .map(template_response)
        .collect::<Vec<_>>();
    assert!(template_named(&templates, "two-label-create-off").is_none());
    let stored = template_named(&templates, existing.as_str()).expect("existing template present");
    assert_eq!(stored.network_policy, before_existing);
    Ok(())
}

#[tokio::test]
async fn admin_template_writes_accept_two_label_wildcard_when_flag_is_on() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
        Some(std::ffi::OsStr::new("true")),
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let existing = TemplateName::parse("two-label-update-on")?;
    insert_template(&db.pool, &existing).await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone())
        .await
        .expect("app state from the test pool");
    let actor = managing_org_admin(&db.pool).await?;
    let policy = crate::test_support::policy_with_two_label_wildcard_domain();

    let create_request: CreateTemplateRequest = serde_json::from_value(serde_json::json!({
        "name": "two-label-create-on",
        "network_policy": policy,
    }))?;
    let create_response = create_template(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        Json(create_request),
    )
    .await
    .into_response();
    assert_eq!(create_response.status(), StatusCode::CREATED);

    let update_response = update_template(
        State(state),
        Extension(AuthUser(actor)),
        Path(existing.clone()),
        HeaderMap::new(),
        Json(UpdateTemplateRequest {
            description: None,
            default_auto_lifecycle: None,
            network_policy: Some(policy),
            guest_config: None,
        }),
    )
    .await
    .into_response();
    assert_eq!(update_response.status(), StatusCode::OK);

    let templates = pplx_space_template_store::templates::list_admin(&db.pool, None)
        .await?
        .into_iter()
        .map(template_response)
        .collect::<Vec<_>>();
    assert!(
        template_named(&templates, "two-label-create-on")
            .and_then(|t| t.network_policy.as_ref())
            .is_some_and(pplx_space_net_common::NetworkPolicyV1::has_two_label_wildcard_domains)
    );
    assert!(
        template_named(&templates, existing.as_str())
            .and_then(|t| t.network_policy.as_ref())
            .is_some_and(pplx_space_net_common::NetworkPolicyV1::has_two_label_wildcard_domains)
    );
    Ok(())
}
