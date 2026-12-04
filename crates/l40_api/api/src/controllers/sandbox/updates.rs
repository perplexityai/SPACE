//! The lifecycle controller's updates live in
//! `pplx_space_sandbox_lifecycle::controller::updates`; this path keeps its
//! callers unchanged. The update tests that drive the `SandboxController` or
//! this crate's fixtures stay here.

#[cfg(test)]
use super::SandboxController;
#[cfg(test)]
use crate::controllers::ControllerError;
#[cfg(test)]
use crate::controllers::substrate::{RuntimeCall, RuntimeClient};
#[cfg(test)]
use crate::models::Sandbox;
#[cfg(test)]
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
#[cfg(test)]
use pplx_space_postgres_pool::Db;
#[cfg(test)]
use pplx_space_sandbox_lifecycle::controller::updates::*;
#[cfg(test)]
use pplx_space_sandbox_store as sandbox_store;
#[cfg(test)]
use pplx_space_sbx_mgr_client::proto::access_idle_update::Operation as AccessIdleOperation;
#[cfg(test)]
use pplx_space_substrate::fetch_sandbox;
#[cfg(test)]
use std::time::Duration;

pub(crate) use pplx_space_sandbox_lifecycle::controller::updates::{
    AccessIdleTimeoutOutcome, AutoLifecycleTouchOutcome,
};

#[cfg(test)]
pub(super) mod postgres_tests;
#[cfg(test)]
mod transport_tests;
