//! Sandbox binding keys through the mounted routes: what a client that lost
//! its memory of a create gets back, what a released key refuses, and which
//! callers the routes serve at all.

use super::*;

const BINDING: &str = "/v1/sandbox-bindings/client-sandbox-1";

async fn bound_create(fixture: &Fixture, body: Value) -> TestDbResult<(StatusCode, Value)> {
    send(&fixture.app, Method::POST, BINDING, HeaderMap::new(), body).await
}

async fn release(fixture: &Fixture) -> TestDbResult<Value> {
    let (status, released) = send(
        &fixture.app,
        Method::DELETE,
        BINDING,
        HeaderMap::new(),
        Value::Null,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{released}");
    Ok(released)
}

fn seed_template() -> Value {
    json!({"template":"seed:latest"})
}

/// The `reason` detail of a `409`.
fn conflict_reason(body: &Value) -> Option<&str> {
    body["details"]
        .as_array()?
        .iter()
        .find(|detail| detail["key"] == "reason")?["value"]
        .as_str()
}

async fn create_operations(fixture: &Fixture) -> TestDbResult<i64> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM public_operations WHERE kind = 'create_sandbox'"
    ))
    .fetch_one(&fixture.db.pool)
    .await?)
}

/// A client that sent a create and lost the answer sends it again, however
/// much later: the key, not the idempotency record, returns its sandbox.
#[tokio::test]
async fn a_binding_key_returns_its_create_after_the_idempotency_record_is_gone() -> TestDbResult<()>
{
    let fixture = fixture().await?;
    let (status, created) = bound_create(&fixture, seed_template()).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{created}");

    let forgotten = sqlx::query(sql!("DELETE FROM public_idempotency_records"))
        .execute(&fixture.db.pool)
        .await?
        .rows_affected();
    assert_eq!(forgotten, 1, "the create recorded one idempotency record");

    let (status, replay) = bound_create(&fixture, seed_template()).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay["operation_id"], created["operation_id"]);
    assert_eq!(replay["sandbox_id"], created["sandbox_id"]);
    assert_eq!(create_operations(&fixture).await?, 1);

    let (status, conflict) =
        bound_create(&fixture, json!({"template":"seed:latest","name":"another"})).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["code"], "idempotency_conflict");
    assert_eq!(create_operations(&fixture).await?, 1);
    Ok(())
}

/// Release hands back the sandbox to delete, on every call, and the key is
/// spent: the request that created the sandbox no longer replays.
#[tokio::test]
async fn a_released_key_returns_its_sandbox_and_takes_no_create() -> TestDbResult<()> {
    let fixture = fixture().await?;
    let (status, created) = bound_create(&fixture, seed_template()).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{created}");

    for _ in 0..2 {
        let released = release(&fixture).await?;
        assert_eq!(released, json!({"sandbox_id": created["sandbox_id"]}));
    }

    let (status, refused) = bound_create(&fixture, seed_template()).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert_eq!(conflict_reason(&refused), Some("sandbox_binding_released"));
    assert_eq!(create_operations(&fixture).await?, 1);
    Ok(())
}

/// The client gave the key up before its create arrived: a create delayed
/// in transit must not produce a sandbox nobody is left to delete.
#[tokio::test]
async fn a_create_arriving_after_its_keys_release_records_nothing() -> TestDbResult<()> {
    let fixture = fixture().await?;
    let released = release(&fixture).await?;
    assert_eq!(released, json!({"sandbox_id": null}));

    let (status, refused) = bound_create(&fixture, seed_template()).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert_eq!(conflict_reason(&refused), Some("sandbox_binding_released"));
    assert_eq!(create_operations(&fixture).await?, 0);
    Ok(())
}

/// A key belongs to the organization, with no owner of its own. A federated
/// owner, and a local credential in an organization materialized for
/// federated owners, would otherwise read and spend keys across owners.
#[tokio::test]
async fn binding_routes_serve_only_local_credentials_of_local_organizations() -> TestDbResult<()> {
    let fixture = fixture().await?;
    let federated = create(&fixture, ORG, "101").await?;
    let sandbox = seed_target(&fixture, &federated).await?;
    const LOCAL_KEY: &str = "local-key-in-federated-org";
    creatorless_api_key(
        &fixture.db.pool,
        sandbox_org(&fixture, sandbox).await?,
        "binding-scope",
        LOCAL_KEY,
    )
    .await?;
    let mut local_in_materialized = HeaderMap::new();
    local_in_materialized.insert("authorization", format!("Bearer {LOCAL_KEY}").parse()?);

    for headers in [
        grant_headers(owner_headers(ORG, "101")),
        local_in_materialized,
    ] {
        for (method, body) in [
            (Method::POST, seed_template()),
            (Method::DELETE, Value::Null),
        ] {
            let (status, refused) =
                send(&fixture.app, method.clone(), BINDING, headers.clone(), body).await?;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method}: {refused}");
        }
    }
    let rows: i64 = sqlx::query_scalar(sql!("SELECT COUNT(*) FROM public_sandbox_bindings"))
        .fetch_one(&fixture.db.pool)
        .await?;
    assert_eq!(rows, 0, "a refused caller wrote a key");
    Ok(())
}
