//! Each [`crate::other_release`] scenario writes the other release's row it
//! names, read back through the stores.

use pplx_space_accounts::OrgId;
use pplx_space_byok_model::{KekProvider, MasterKeyIdentifier};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, pg_test_db};
use pplx_space_template_model::TemplateName;
use pplx_space_template_store::build_blobs;

use super::*;
use crate::other_release;

#[tokio::test(flavor = "current_thread")]
async fn release_hash_spelled_bare_stores_the_bare_spelling() -> TestResult {
    let db = pg_test_db().await?;
    template(&db.pool, "private-base", None).await?;
    let before = register(&db.pool, "private-base", &hash(1), None).await?;

    other_release::release_hash_spelled_bare(&db.pool, "private-base", &hash(1)).await?;
    // The prefixed spelling is gone.
    assert_not_found(
        other_release::release_hash_spelled_bare(&db.pool, "private-base", &hash(1)).await,
    );

    let bare = hash(1)
        .strip_prefix("sha256:")
        .ok_or("a prefixed hash")?
        .to_owned();
    assert_eq!(
        original(&db.pool, "private-base", &hash(1)).await?,
        RegisteredRelease {
            hash: bare,
            ..before
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unowned_build_blob_is_anyones_until_an_owner_claims_it() -> TestResult {
    let db = pg_test_db().await?;
    let template = TemplateName::parse("build-inputs")?;
    let (owner, other) = (OrgId::from_uuid(SEED_ORG_ID), OrgId::new());

    other_release::unowned_build_blob(&db.pool, template.as_str(), "files", "legacy").await?;

    for org in [owner, other] {
        assert_eq!(
            build_blobs::blob_sha256(&db.pool, &template, "files", org).await?,
            Some("legacy".to_owned())
        );
    }
    assert!(build_blobs::record(&db.pool, &template, "files", "retry", owner).await?);
    assert_eq!(
        build_blobs::blob_sha256(&db.pool, &template, "files", other).await?,
        None
    );
    Ok(())
}

/// The seed org's active master key.
async fn master_key(pool: &PgPool) -> TestResult<Uuid> {
    Ok(pplx_space_byok_store::insert_active_master_key(
        pool,
        OrgId::from_uuid(SEED_ORG_ID),
        KekProvider::InMemory,
        &MasterKeyIdentifier::parse("template-fixture-key")?,
    )
    .await?
    .ok_or("the seed org already has an active master key")?)
}

#[tokio::test(flavor = "current_thread")]
async fn template_encrypted_fields_mark_the_template_owner_encrypted() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    template(&db.pool, "encrypted", Some(org)).await?;
    template(&db.pool, "plain", Some(org)).await?;
    let key = master_key(&db.pool).await?;

    other_release::template_encrypted_fields(&db.pool, "encrypted", org, key).await?;

    for (name, encrypted) in [("encrypted", true), ("plain", false)] {
        assert_eq!(
            pplx_space_template_release_store::template_has_owner_encryption(&db.pool, name)
                .await?,
            encrypted,
            "{name}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn storage_location_encrypted_fields_mark_the_release_encrypted() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    template(&db.pool, "encrypted", Some(org)).await?;
    let encrypted = register(&db.pool, "encrypted", &hash(1), None).await?.id;
    let plain = register(&db.pool, "encrypted", &hash(2), None).await?.id;
    let location = registration::insert_storage_location(&db.pool, encrypted, None, "s3://a/b")
        .await?
        .ok_or("the release exists")?
        .id;
    let key = master_key(&db.pool).await?;

    other_release::storage_location_encrypted_fields(&db.pool, location, org, key).await?;

    for (release, expected) in [(encrypted, true), (plain, false)] {
        assert_eq!(
            pplx_space_template_release_store::has_encrypted_storage_locations(&db.pool, release)
                .await?,
            expected
        );
    }
    assert!(
        pplx_space_template_release_store::template_has_owner_encryption(&db.pool, "encrypted")
            .await?
    );
    Ok(())
}
