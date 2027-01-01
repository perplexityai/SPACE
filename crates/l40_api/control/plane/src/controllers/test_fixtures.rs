use std::time::Duration;

use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::TestDbResult;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_template_model::{TemplateDesiredState, TemplateId, TemplateVisibility};
use pplx_space_template_store::templates::NewTemplate;
use pplx_space_template_test_fixtures::{DbTime, aged};
use sqlx::PgPool;
use uuid::Uuid;

pub(super) async fn insert_org_specific_template(
    pool: &PgPool,
    name: &str,
    owner_org: Uuid,
) -> TestDbResult<()> {
    insert_template(
        pool,
        name,
        Some(OrgId::from_uuid(owner_org)),
        TemplateVisibility::OrgSpecific,
        TemplateDesiredState::Present,
    )
    .await
}

/// Register `name` through the template store's insert, with no description
/// and the default (deny-all) network policy. A template of that name already
/// registered fails the call.
async fn insert_template(
    pool: &PgPool,
    name: &str,
    org_id: Option<OrgId>,
    visibility: TemplateVisibility,
    desired_state: TemplateDesiredState,
) -> TestDbResult<()> {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        NewTemplate {
            id: TemplateId::new(),
            name,
            description: None,
            org_id,
            visibility,
            network_policy: &NetworkPolicyV1::default(),
            desired_state,
        },
    )
    .await?
    .ok_or_else(|| format!("template {name} is already registered"))?;
    Ok(())
}

pub(super) const RESOLVER_TEMPLATE: &str = "resolver-fixture";
pub(super) const RESOLVER_PRIVATE_TEMPLATE: &str = "resolver-fixture-private";
pub(super) const RESOLVER_UNTAGGED_TEMPLATE: &str = "resolver-fixture-untagged";
pub(super) const RESOLVER_DELETING_TEMPLATE: &str = "resolver-fixture-deleting";
/// Owns `RESOLVER_PRIVATE_TEMPLATE`.
pub(super) const RESOLVER_OWNER_ORG: Uuid = pplx_space_db_test_fixtures::SEED_ORG_ID;
/// A caller that owns nothing; it needs no `organizations` row.
pub(super) const RESOLVER_OTHER_ORG: Uuid = Uuid::from_u128(0x5e50_1e00);

const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// 64 copies of `c`: a synthetic digest body.
pub(super) fn hex(c: char) -> String {
    c.to_string().repeat(64)
}

/// Release ids of the shared template release resolver world.
///
/// `RESOLVER_TEMPLATE` (generic), all Firecracker, with `created_at` ages:
/// `bare` (`aa…`, 5d, tag `legacy` modified 30s ago), `prefixed`
/// (`sha256:bb…`, 4d), `blake3` (`blake3:cc…`, 3d), `latest_holder`
/// (`sha256:dd…`, 6d), and `newest_created` (`sha256:ee…`, 1h). `latest` was
/// first written on `newest_created` and then moved to `latest_holder`
/// (modified 1m ago), so `legacy`, not `latest`, is the most recently modified
/// tag. Two digests are stored in both forms, laid out opposite ways:
/// `dual_prefixed` (`sha256:99…`, 8d) is inserted before `dual_bare` (`99…`,
/// 7d), and `early_bare` (`88…`, 9d) before `late_prefixed` (`sha256:88…`,
/// 2d). Neither pair owns a storage location, so the shared original-release
/// rule picks each pair's older row, which is also the one inserted first
/// and with the smaller id: the prefixed one in the first pair, the bare one
/// in the second. Newest first and a preference for either spelling each
/// miss it in one pair.
/// `RESOLVER_PRIVATE_TEMPLATE` is org-specific to `RESOLVER_OWNER_ORG` with
/// `private` (`sha256:ff…`) tagged `latest`. `RESOLVER_UNTAGGED_TEMPLATE` has
/// no tags and three releases in insertion order: `untagged_older`
/// (`sha256:11…`, 2d), `untagged_newest` (`sha256:22…`, 1d) and
/// `sha256:33…` (3d), so the newest by `created_at` is neither first nor last
/// by insertion, id or hash. `RESOLVER_DELETING_TEMPLATE` is generic with
/// `desired_state = 'deleting'` and `deleting` (`sha256:77…`) tagged `latest`.
///
/// `template_releases_type_check` admits only `fc`, so no Cloud Hypervisor
/// release can be stored beside these; runtime is exercised on the request.
#[cfg_attr(
    not(feature = "kubernetes"),
    allow(dead_code, reason = "only `kubernetes` tests read the fields")
)]
pub(super) struct ResolverWorld {
    pub(super) bare: Uuid,
    pub(super) prefixed: Uuid,
    pub(super) blake3: Uuid,
    pub(super) latest_holder: Uuid,
    pub(super) dual_prefixed: Uuid,
    pub(super) early_bare: Uuid,
    pub(super) private: Uuid,
    pub(super) untagged_older: Uuid,
    pub(super) untagged_newest: Uuid,
    pub(super) deleting: Uuid,
}

pub(super) async fn seed_resolver_world(pool: &PgPool) -> TestDbResult<ResolverWorld> {
    async fn release(
        pool: &PgPool,
        template: &str,
        hash: String,
        age: Duration,
        org: Option<Uuid>,
    ) -> TestDbResult<Uuid> {
        let id = Uuid::now_v7();
        aged::release_registered_with_id(
            pool,
            id,
            template,
            &hash,
            org.map(OrgId::from_uuid),
            DbTime::Ago(age),
        )
        .await?;
        Ok(id)
    }
    async fn retag(
        pool: &PgPool,
        template: &str,
        release: Uuid,
        tag: &str,
        age: Duration,
    ) -> TestDbResult<()> {
        aged::tag_moved(pool, template, tag, release, DbTime::Ago(age)).await?;
        Ok(())
    }

    for name in [RESOLVER_TEMPLATE, RESOLVER_UNTAGGED_TEMPLATE] {
        insert_template(
            pool,
            name,
            None,
            TemplateVisibility::Generic,
            TemplateDesiredState::Present,
        )
        .await?;
    }
    insert_org_specific_template(pool, RESOLVER_PRIVATE_TEMPLATE, RESOLVER_OWNER_ORG).await?;
    insert_template(
        pool,
        RESOLVER_DELETING_TEMPLATE,
        None,
        TemplateVisibility::Generic,
        TemplateDesiredState::Deleting,
    )
    .await?;

    let t = RESOLVER_TEMPLATE;
    let newest_created = release(pool, t, format!("sha256:{}", hex('e')), HOUR, None).await?;
    let dual_prefixed = release(pool, t, format!("sha256:{}", hex('9')), 8 * DAY, None).await?;
    let early_bare = release(pool, t, hex('8'), 9 * DAY, None).await?;
    let untagged_older = release(
        pool,
        RESOLVER_UNTAGGED_TEMPLATE,
        format!("sha256:{}", hex('1')),
        2 * DAY,
        None,
    )
    .await?;
    let world = ResolverWorld {
        bare: release(pool, t, hex('a'), 5 * DAY, None).await?,
        prefixed: release(pool, t, format!("sha256:{}", hex('b')), 4 * DAY, None).await?,
        blake3: release(pool, t, format!("blake3:{}", hex('c')), 3 * DAY, None).await?,
        latest_holder: release(pool, t, format!("sha256:{}", hex('d')), 6 * DAY, None).await?,
        dual_prefixed,
        early_bare,
        private: release(
            pool,
            RESOLVER_PRIVATE_TEMPLATE,
            format!("sha256:{}", hex('f')),
            DAY,
            Some(RESOLVER_OWNER_ORG),
        )
        .await?,
        untagged_newest: release(
            pool,
            RESOLVER_UNTAGGED_TEMPLATE,
            format!("sha256:{}", hex('2')),
            DAY,
            None,
        )
        .await?,
        untagged_older,
        deleting: release(
            pool,
            RESOLVER_DELETING_TEMPLATE,
            format!("sha256:{}", hex('7')),
            DAY,
            None,
        )
        .await?,
    };
    // The other spelling of each both-forms digest, inserted after the first.
    release(pool, t, hex('9'), 7 * DAY, None).await?;
    release(pool, t, format!("sha256:{}", hex('8')), 2 * DAY, None).await?;
    release(
        pool,
        RESOLVER_UNTAGGED_TEMPLATE,
        format!("sha256:{}", hex('3')),
        3 * DAY,
        None,
    )
    .await?;
    crate::test_support::insert_tag(pool, t, world.bare, "legacy").await?;
    retag(pool, t, world.bare, "legacy", 30 * SECOND).await?;
    crate::test_support::insert_tag(pool, t, newest_created, "latest").await?;
    retag(pool, t, world.latest_holder, "latest", MINUTE).await?;
    crate::test_support::insert_tag(pool, RESOLVER_PRIVATE_TEMPLATE, world.private, "latest")
        .await?;
    crate::test_support::insert_tag(pool, RESOLVER_DELETING_TEMPLATE, world.deleting, "latest")
        .await?;
    Ok(world)
}
