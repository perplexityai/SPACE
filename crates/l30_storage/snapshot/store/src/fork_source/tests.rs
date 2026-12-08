//! [`super::suspended_artifact`] against Postgres.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::suspended_artifact;

struct H<'a>(&'a PgPool);

impl H<'_> {
    async fn sb(
        &self,
        pinned: Option<LocalArtifactId>,
        placed_mins: Option<i32>,
    ) -> TestResult<SandboxId> {
        let id = SandboxId::new();
        sqlx::query(sql!(
            "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, network_policy_generation, current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin, placement_changed_at)
             VALUES ($1, $2::UUID, $3::UUID, 'suspended', 'unplaced', 1, $4, CASE WHEN $4::UUID IS NOT NULL THEN 'full' END, CASE WHEN $4::UUID IS NOT NULL THEN 'suspend' END, NOW() - make_interval(mins => $5::INT))"
        ))
        .bind(id)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(pinned)
        .bind(placed_mins)
        .execute(self.0)
        .await?;
        Ok(id)
    }

    async fn bk(
        &self,
        sb: SandboxId,
        (art, o, st, g, m): (LocalArtifactId, &str, &str, Option<i64>, i32),
    ) -> TestResult<SnapshotId> {
        let id = SnapshotId::new();
        sqlx::query(sql!(
            "WITH s AS (
                 INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, artifact_kind, artifact_origin, local_artifact_id, artifact_snapshot_name, generation, org_id)
                 VALUES ($1, $2, 'full', $3, NOW() - make_interval(mins => $4::INT), 'full', $5, $6, CASE WHEN $5 = 'snapshot' THEN 'named' END, $7, $8) RETURNING id
             ) INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id) SELECT $9, id, 's3://fork-source/artifact', $8 FROM s"
        ))
        .bind(id)
        .bind(sb)
        .bind(st)
        .bind(m)
        .bind(o)
        .bind(art)
        .bind(g)
        .bind(SEED_ORG_ID)
        .bind(Uuid::now_v7())
        .execute(self.0)
        .await?;
        Ok(id)
    }

    async fn rd(
        &self,
        sb: SandboxId,
        art: LocalArtifactId,
        g: Option<i64>,
        m: i32,
    ) -> TestResult<SnapshotId> {
        self.bk(sb, (art, "suspend", "ready", g, m)).await
    }

    async fn pick(&self, sb: SandboxId) -> TestResult<Option<SnapshotId>> {
        Ok(suspended_artifact(self.0, sb).await?.map(|a| a.snapshot_id))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn suspended_artifact_matches_restore_pin_freshness_generation_and_ordering() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let h = H(&db.pool);
    let na = LocalArtifactId::new;

    let pinned = na();
    let p_sb = h.sb(Some(pinned), None).await?;
    h.rd(p_sb, pinned, Some(5), 30).await?;
    h.bk(p_sb, (na(), "suspend", "failed", Some(6), 20)).await?;
    let reup = h.rd(p_sb, pinned, Some(5), 10).await?;
    assert_eq!(h.pick(p_sb).await?, Some(reup));

    let unpinned = h.sb(None, Some(15)).await?;
    let pre = na();
    h.rd(unpinned, pre, Some(5), 30).await?;
    h.rd(unpinned, pre, Some(5), 10).await?;
    assert_eq!(h.pick(unpinned).await?, None);

    let mut pair = [na(), na()];
    pair.sort_by_key(|a| a.as_uuid());
    let [low, high] = pair;
    let fresh = h.rd(unpinned, low, Some(6), 5).await?;
    h.bk(unpinned, (na(), "snapshot", "ready", None, 1)).await?;
    assert_eq!(h.pick(unpinned).await?, Some(fresh));

    let tied = h.rd(unpinned, high, Some(6), 5).await?;
    sqlx::query(sql!("UPDATE snapshots SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $1) WHERE id = $2"))
        .bind(fresh)
        .bind(tied)
        .execute(h.0)
        .await?;
    h.rd(unpinned, low, Some(6), 2).await?;
    assert_eq!(h.pick(unpinned).await?, Some(tied));

    for (fg, forks) in [(6_i64, true), (7, false)] {
        let sb = h.sb(None, Some(15)).await?;
        let ready = h.rd(sb, na(), Some(6), 10).await?;
        h.bk(sb, (na(), "suspend", "failed", Some(fg), 5)).await?;
        assert_eq!(h.pick(sb).await?, forks.then_some(ready));
    }

    let unord = h.sb(None, None).await?;
    h.rd(unord, na(), Some(5), 30).await?;
    let u_art = na();
    let u_id = h.rd(unord, u_art, None, 10).await?;
    assert_eq!(h.pick(unord).await?, None);
    sqlx::query(sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' WHERE id = $1"
    ))
    .bind(unord)
    .bind(u_art)
    .execute(h.0)
    .await?;
    assert_eq!(h.pick(unord).await?, Some(u_id));
    Ok(())
}
