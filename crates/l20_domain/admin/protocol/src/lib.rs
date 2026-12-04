//! Wire types for the `/admin/api/v1` operator surface, shared by the
//! api-server and the admin CLI. They exist only with the `serde` feature.
//!
//! This is a protocol crate, like `pplx-space-public-api`: it holds wire
//! schemas built from the model crates' types, so no model depends on it.
//!
//! The crate also holds the `space.admin.audit` log-event schema and the
//! system emitter for it ([`audit`]), which the cluster controller shares with
//! the api-server. The operator emitters stay with the admin routes because
//! they take api's `User`.

mod admin;
#[cfg(feature = "serde")]
pub mod audit;

#[cfg(feature = "serde")]
pub use admin::*;
