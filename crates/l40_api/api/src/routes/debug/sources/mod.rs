//! One module per debug source. Each reads its rows in one
//! [`Db::begin_snapshot`](pplx_space_postgres_pool::Db::begin_snapshot)
//! transaction, `REPEATABLE READ` so the several statements a source runs over
//! the same rows see one snapshot: under `READ COMMITTED` a snapshot could read
//! `creating` beside a storage placement taken after it finished, or a
//! quarantine episode beside history that already records its release.

pub(super) mod lifecycle;
pub(super) mod observed;
pub(super) mod pods;
pub(super) mod ports;
pub(super) mod quarantine;
pub(super) mod snapshots;
pub(super) mod timeline;

pub(in crate::routes::debug) fn source_error(error: impl std::fmt::Display) -> String {
    error.to_string()
}
