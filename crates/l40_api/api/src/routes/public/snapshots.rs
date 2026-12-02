use crate::routes::public::error::database_error;
use pplx_space_accounts::OrgId;
use pplx_space_postgres_pool::Db;
use pplx_space_snapshot_model::SnapshotId;

use pplx_space_snapshot_store::public::PublicSnapshotRow as SnapshotRow;
use std::str::FromStr;

use axum::{
    Extension, Json,
    extract::{Path, Query, State},
};
use pplx_space_public_api::{PublicPage, PublicSandboxId, PublicSnapshot, PublicSnapshotId};

use crate::{
    middleware::auth::AuthOrg,
    routes::{
        AppState,
        mirror::{ListSnapshotsQuery, public_snapshot_from_row, snapshot_page},
    },
};

use super::{error::PublicApiError, sandboxes::parse_public_sandbox_id};

pub async fn list_snapshots(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(sandbox_id): Path<String>,
    Query(query): Query<ListSnapshotsQuery>,
) -> Result<Json<PublicPage<PublicSnapshot>>, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    snapshot_page(&Db::from(state.pool.clone()), org.id, sandbox_id, &query)
        .await
        .map(Json)
}

pub async fn get_snapshot(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path((sandbox_id, snapshot_id)): Path<(String, String)>,
) -> Result<Json<PublicSnapshot>, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    let snapshot_id = parse_public_snapshot_id(&snapshot_id)?;
    let Some(row) = fetch_snapshot_row(
        &Db::from(state.pool.clone()),
        org.id,
        sandbox_id,
        snapshot_id.into(),
    )
    .await
    .map_err(database_error)?
    else {
        return Err(PublicApiError::not_found("snapshot not found"));
    };

    Ok(Json(public_snapshot_from_row(row)?))
}

async fn fetch_snapshot_row(
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
    snapshot_id: SnapshotId,
) -> Result<Option<SnapshotRow>, pplx_space_postgres_pool::DbError> {
    pplx_space_snapshot_store::public::get(db, org_id, sandbox_id.into(), snapshot_id).await
}

fn parse_public_snapshot_id(value: &str) -> Result<PublicSnapshotId, PublicApiError> {
    PublicSnapshotId::from_str(value)
        .map_err(|_| PublicApiError::bad_request("invalid snapshot id"))
}
