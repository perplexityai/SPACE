//! The Kubernetes pool config upsert's release choice over the release
//! resolver world `controllers::test_fixtures` seeds for the sandbox
//! controller's tests.

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_postgres_pool::Db;
use pplx_space_test_env::TestResult;

use crate::controllers::substrate::kubernetes::test_fixtures::resolve_pool_template_release_for_tests;

/// Characterization of the release choice of the Kubernetes pool config upsert
/// (`resolve_pool_template_release`): the digest's original under either
/// spelling when a hash is given, answered in its stored spelling; otherwise
/// the `latest` holder, else the newest by `created_at`. It takes no runtime and no caller org, and never
/// reads `templates`. The create path's pool claim passes the release sandbox
/// create resolved and skips it.
#[tokio::test(flavor = "current_thread")]
async fn pool_template_release_resolution_characterization() -> TestResult {
    use crate::controllers::test_fixtures::{
        RESOLVER_DELETING_TEMPLATE, RESOLVER_PRIVATE_TEMPLATE, RESOLVER_TEMPLATE,
        RESOLVER_UNTAGGED_TEMPLATE, hex, seed_resolver_world,
    };
    let db = pg_test_db().await?;
    let w = seed_resolver_world(&db.pool).await?;
    let sha = |c| format!("sha256:{}", hex(c));
    let blake = |c| format!("blake3:{}", hex(c));

    let cases = [
        // The `latest` holder, not the most recently tagged `bare`.
        (RESOLVER_TEMPLATE, None, Some((w.latest_holder, sha('d')))),
        (RESOLVER_TEMPLATE, Some(hex('a')), Some((w.bare, hex('a')))),
        // Either spelling names the digest, as sandbox create, ClusterApi
        // by-hash and observed-demand matching read it.
        (RESOLVER_TEMPLATE, Some(sha('a')), Some((w.bare, hex('a')))),
        (
            RESOLVER_TEMPLATE,
            Some(sha('b')),
            Some((w.prefixed, sha('b'))),
        ),
        (
            RESOLVER_TEMPLATE,
            Some(hex('b')),
            Some((w.prefixed, sha('b'))),
        ),
        (
            RESOLVER_TEMPLATE,
            Some(blake('c')),
            Some((w.blake3, blake('c'))),
        ),
        // A missed hash does not fall back to `latest`.
        (RESOLVER_TEMPLATE, Some(sha('c')), None),
        // Both spellings stored, neither with a storage location: the older
        // row, whichever spelling the request names, as sandbox create and
        // observed-demand matching pick it.
        (
            RESOLVER_TEMPLATE,
            Some(hex('9')),
            Some((w.dual_prefixed, sha('9'))),
        ),
        (
            RESOLVER_TEMPLATE,
            Some(sha('9')),
            Some((w.dual_prefixed, sha('9'))),
        ),
        (
            RESOLVER_TEMPLATE,
            Some(hex('8')),
            Some((w.early_bare, hex('8'))),
        ),
        (
            RESOLVER_TEMPLATE,
            Some(sha('8')),
            Some((w.early_bare, hex('8'))),
        ),
        // No `latest`: the newest by created_at, which is neither first nor
        // last by insertion, id or hash. Sandbox create, build base and
        // ClusterApi FindTemplateRelease answer not found.
        (
            RESOLVER_UNTAGGED_TEMPLATE,
            None,
            Some((w.untagged_newest, sha('2'))),
        ),
        (
            RESOLVER_UNTAGGED_TEMPLATE,
            Some(sha('1')),
            Some((w.untagged_older, sha('1'))),
        ),
        // No org scope: an org-specific template resolves with no caller.
        (RESOLVER_PRIVATE_TEMPLATE, None, Some((w.private, sha('f')))),
        // `desired_state` is not read: a template being deleted still resolves.
        // Pinned as today's behaviour, not a contract: consolidating the
        // resolvers is expected to refuse a template that is not `present`.
        (
            RESOLVER_DELETING_TEMPLATE,
            None,
            Some((w.deleting, sha('7'))),
        ),
    ];
    for (template, hash, expected) in cases {
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let resolved =
            resolve_pool_template_release_for_tests(&mut tx, template, hash.as_deref()).await?;
        tx.rollback().await?;
        assert_eq!(resolved, expected, "{template} hash={hash:?}");
    }
    Ok(())
}
