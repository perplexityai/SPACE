//! Federated identity: resolving a federated principal to its owner and
//! materializing that owner's organization and user, reading the federated
//! owner and service grant headers on a request, and storing the service
//! grants federated owners hold on their sandboxes. The l20
//! `pplx-space-federated-identity` crate is the vocabulary it builds on: the
//! policy, its issuer and grant audience, and the owner grant purpose.

pub mod config;
mod grants;
mod identity;
pub mod ingress;
mod store;

pub use identity::{
    FederatedOwnerRecord, MaterializeOwnerError, ResolvePrincipalError, materialize_owner,
    resolve_principal,
};

pub use config::*;
pub use grants::*;
pub use ingress::*;

#[cfg(test)]
mod schema_tests;
