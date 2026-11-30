use pplx_space_sandbox_model::SandboxId;

use pplx_space_postgres_pool::{Db, Executor};

use super::{FederatedOwner, FederatedServiceGrant};

pub(crate) use pplx_space_federated_grant_store::FederatedGrantStoreError;
use pplx_space_federated_grant_store::{FederatedGrantOwnerRef, FederatedServiceGrantRef};
pub use pplx_space_federated_identity::{
    DEFAULT_FEDERATED_GRANT_AUDIENCE, FEDERATED_OWNER_GRANT_PURPOSE,
};

pub(crate) async fn upsert_sandbox_federated_service_grant(
    db: &Db,
    sandbox_id: SandboxId,
    owner: &FederatedOwner,
    grant: &FederatedServiceGrant,
    grant_audience: &str,
    grant_purpose: &str,
) -> Result<(), FederatedGrantStoreError> {
    pplx_space_federated_grant_store::upsert_sandbox_federated_service_grant(
        db,
        sandbox_id,
        owner_ref(owner),
        grant_ref(grant),
        grant_audience,
        grant_purpose,
    )
    .await
}

/// The caller must pass its open transaction: a `Tx`, or a driver transaction's
/// connection as `&mut *tx`.
pub(crate) async fn upsert_sandbox_federated_service_grant_tx<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    owner: &FederatedOwner,
    grant: &FederatedServiceGrant,
    grant_audience: &str,
    grant_purpose: &str,
) -> Result<(), FederatedGrantStoreError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    pplx_space_federated_grant_store::upsert_sandbox_federated_service_grant_tx(
        &mut *tx,
        sandbox_id,
        owner_ref(owner),
        grant_ref(grant),
        grant_audience,
        grant_purpose,
    )
    .await
}

fn owner_ref(owner: &FederatedOwner) -> FederatedGrantOwnerRef<'_> {
    FederatedGrantOwnerRef {
        issuer: owner.issuer.as_str(),
        org_id: owner.org_id.as_str(),
        subject_id: owner.subject_id.as_str(),
    }
}

fn grant_ref(grant: &FederatedServiceGrant) -> FederatedServiceGrantRef<'_> {
    FederatedServiceGrantRef {
        bytes: grant.as_bytes(),
        expires_at: grant.expires_at(),
        issued_at: grant.issued_at(),
    }
}
