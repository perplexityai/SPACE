use pplx_space_node_ctl_store::database;
use rusqlite::params;

use super::*;

#[test]
fn full_scope_preserves_claimed_elements_for_clear() {
    let mut batch = DirtyFacetBatch::claimed("claim-1".to_string());
    batch.insert_generation(
        FACET_SANDBOX_INVENTORY.to_string(),
        Some("sandbox-a".to_string()),
        7,
    );

    batch.push_ref(FacetRef::new(FACET_SANDBOX_INVENTORY, None::<String>));

    let scope = batch
        .facets()
        .find(|(facet, _)| *facet == FACET_SANDBOX_INVENTORY)
        .map(|(_, scope)| scope);
    assert_eq!(scope, Some(None));

    let elements = batch
        .facets
        .get(FACET_SANDBOX_INVENTORY)
        .and_then(Option::as_ref)
        .expect("sandbox inventory scope should be tracked");
    assert_eq!(elements.get("sandbox-a"), Some(&7));
    assert_eq!(elements.get(ELEMENT_ALL), Some(&0));
}

/// Seed the element's row the way node-ctl reaches it: marked dirty seven
/// times at `marked_at`, then three claimed sync attempts that each failed,
/// the last backing the row off until `retry_at`, and a claim `claim-old`
/// taken at `retry_at`.
fn seed_backed_off_claimed_row(
    conn: &Connection,
    element: &str,
    marked_at: i64,
    retry_at: i64,
) -> anyhow::Result<()> {
    for _ in 0..7 {
        dirty_facets::mark_dirty(conn, FACET_TEMPLATE_INVENTORY, element, marked_at)?;
    }
    for attempt in 1..=3 {
        let claim_token = format!("claim-{attempt}");
        anyhow::ensure!(dirty_facets::claim_due(conn, &claim_token, marked_at, 0)? == 1);
        let failed = dirty_facets::FailedAttempt {
            facet: FACET_TEMPLATE_INVENTORY,
            element,
            dirty_generation: 7,
            claim_token: &claim_token,
            error: "previous failure",
            failed_at: marked_at,
        };
        let next_attempt_at = if attempt == 3 { retry_at } else { marked_at };
        anyhow::ensure!(dirty_facets::back_off_failed_attempt(
            conn,
            &failed,
            next_attempt_at
        )?);
    }
    anyhow::ensure!(dirty_facets::claim_due(conn, "claim-old", retry_at, 0)? == 1);
    Ok(())
}

#[tokio::test]
async fn mark_refs_revives_backed_off_dirty_row() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let db_path = temp.path().join("node-ctl.db");

    database::migrate(&db_path).await?;
    let conn = database::open(&db_path)?;
    let old_now = crate::now_secs().saturating_sub(10);
    let old_next_attempt = old_now.saturating_add(300);

    seed_backed_off_claimed_row(&conn, "seed", old_now, old_next_attempt)?;

    drop(conn);
    database::migrate(&db_path).await?;
    let conn = database::open(&db_path)?;

    let marked_at = crate::now_secs();
    mark_refs(
        &conn,
        &[FacetRef::new(FACET_TEMPLATE_INVENTORY, Some("seed"))],
    )?;

    let queued = dirty_facets::facet_queue(&conn, FACET_TEMPLATE_INVENTORY)?;
    assert_eq!(
        queued
            .iter()
            .map(|row| row.element.as_str())
            .collect::<Vec<_>>(),
        ["seed"]
    );
    assert_eq!(queued[0].attempts, 0);
    assert_eq!(queued[0].last_error, "");
    // No verb returns these columns: node-ctl reads `claimed_at` only while
    // a claim token holds the row, and reads `dead_reason` nowhere.
    assert_eq!(
        conn.raw().query_row(
            "SELECT claimed_at, dead_reason FROM dirty_facets WHERE facet = ?1 AND element = ?2",
            params![FACET_TEMPLATE_INVENTORY, "seed"],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
        )?,
        (0, String::new())
    );
    // The mark released the claim: `claim-old` no longer holds the row, and
    // it is unclaimed.
    assert!(!dirty_facets::release_claim(
        &conn,
        FACET_TEMPLATE_INVENTORY,
        "seed",
        "claim-old"
    )?);
    assert!(dirty_facets::release_claim(
        &conn,
        FACET_TEMPLATE_INVENTORY,
        "seed",
        ""
    )?);
    // Claims probe the rest: one that only skips dead-lettered rows takes it,
    // so it is not dead-lettered, and its retry is due from the mark, not the
    // old back-off.
    assert_eq!(
        dirty_facets::claim_due(&conn, "probe", i64::MAX, i64::MAX)?,
        1
    );
    assert_eq!(
        dirty_facets::claim_due(&conn, "probe", marked_at - 1, i64::MAX)?,
        0
    );
    assert_eq!(
        dirty_facets::claim_due(&conn, "probe", old_next_attempt - 1, i64::MAX)?,
        1
    );
    let revived = [dirty_facets::ClaimedDirtyFacetRow {
        facet: FACET_TEMPLATE_INVENTORY.to_string(),
        element: "seed".to_string(),
        dirty_generation: 8,
    }];
    assert_eq!(dirty_facets::claimed(&conn, "probe")?, revived);

    // The retired baseline's actual checksum distinguishes legacy history
    // from a public migration whose version alone was corrupted.
    conn.raw().execute(
        "UPDATE _sqlx_migrations SET version = 4, description = 'baseline',
         checksum = X'622273a5ff539a8ecbbb30b42b3893dcfb168c11483e6ce3123e03c2b0ca0dec35eb9027f104aadee6445b5720ea7563'",
        [],
    )?;
    let history = conn.raw().query_row(
        "SELECT version, checksum FROM _sqlx_migrations",
        [],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)),
    )?;
    drop(conn);

    let error = database::migrate(&db_path).await.unwrap_err();
    assert!(error.to_string().contains("db/README.md"));

    let conn = database::open(&db_path)?;
    assert_eq!(
        conn.raw().query_row(
            "SELECT version, checksum FROM _sqlx_migrations",
            [],
            |row| { Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)) }
        )?,
        history
    );
    assert_eq!(dirty_facets::claimed(&conn, "probe")?, revived);

    Ok(())
}

#[test]
fn runtime_provisioning_refs_are_whole_node_and_round_trip() {
    let reference = FacetRef::new(FACET_RUNTIME_PROVISIONING, None::<String>);
    assert_eq!(
        FacetRef::from_proto(reference.to_proto().unwrap()).unwrap(),
        reference
    );
    let element = FacetRef::new(FACET_RUNTIME_PROVISIONING, Some("e0"));
    element.to_proto().unwrap_err();
    let wire = ProtoFacetRef {
        facet: ProtoReconcileFacet::RuntimeProvisioning as i32,
        element: Some(facet_ref::Element::Template("e0".into())),
    };
    FacetRef::from_proto(wire).unwrap_err();
}
