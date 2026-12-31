//! Tests that are added with the port. The expected values of the tests of the platform
//! primitives and of the local file are those of Linux. The upstream tests of `release_space`
//! are in `sys/release_space/tests.rs`, and those of the local file in
//! `backend/local/tests.rs`. `probe` has the two probes of the filesystem that the tests of
//! direct I/O and of the page cache call, those of the source too, and the tests of the
//! probes themselves. The upstream tests of the file helpers are in `tests/carried_file.rs`.

#[cfg(target_os = "linux")]
mod break_readonly;
mod carried_file;
#[cfg(target_os = "linux")]
mod carried_readonly;
mod carried_readwrite;
#[cfg(target_os = "linux")]
mod merge_proof;
mod port_digest;
mod port_file;
#[cfg(target_os = "linux")]
mod port_freeze;
mod port_header;
mod port_io;
#[cfg(target_os = "linux")]
mod port_layer_digest;
#[cfg(target_os = "linux")]
mod port_local;
#[cfg(target_os = "linux")]
mod port_local_offload;
#[cfg(target_os = "linux")]
mod port_local_seek;
#[cfg(target_os = "linux")]
mod port_parent;
#[cfg(target_os = "linux")]
mod port_pool_writes;
mod port_read_plan;
#[cfg(target_os = "linux")]
mod port_readonly;
#[cfg(target_os = "linux")]
mod port_readwrite_dropped;
#[cfg(target_os = "linux")]
mod port_readwrite_guards;
#[cfg(target_os = "linux")]
mod port_readwrite_held;
#[cfg(target_os = "linux")]
mod port_readwrite_killed;
#[cfg(target_os = "linux")]
mod port_readwrite_limits;
#[cfg(target_os = "linux")]
mod port_readwrite_meets;
#[cfg(target_os = "linux")]
mod port_readwrite_mends;
#[cfg(target_os = "linux")]
mod port_readwrite_open;
#[cfg(target_os = "linux")]
mod port_readwrite_order;
#[cfg(target_os = "linux")]
mod port_readwrite_read;
#[cfg(target_os = "linux")]
mod port_readwrite_reissue;
#[cfg(target_os = "linux")]
mod port_readwrite_short;
#[cfg(target_os = "linux")]
mod port_readwrite_took;
#[cfg(target_os = "linux")]
mod port_readwrite_trailer_read;
#[cfg(target_os = "linux")]
mod port_readwrite_write;
#[cfg(target_os = "linux")]
mod port_release_space;
#[cfg(target_os = "linux")]
mod port_reserve_space;
#[cfg(target_os = "linux")]
mod port_seal;
#[cfg(target_os = "linux")]
mod port_seal_freeze;
#[cfg(target_os = "linux")]
mod port_seal_guards;
#[cfg(target_os = "linux")]
mod port_seal_mends;
#[cfg(target_os = "linux")]
mod port_seal_onto;
#[cfg(target_os = "linux")]
mod port_seal_power;
#[cfg(target_os = "linux")]
mod port_seal_proof;
#[cfg(target_os = "linux")]
mod port_seal_stream;
#[cfg(target_os = "linux")]
mod port_sealed_index;
#[cfg(target_os = "linux")]
mod port_stack;
#[cfg(target_os = "linux")]
mod port_sync;
#[cfg(target_os = "linux")]
mod port_sync_mark;
#[cfg(target_os = "linux")]
mod port_sys;
#[cfg(target_os = "linux")]
mod port_undo;
#[cfg(target_os = "linux")]
mod port_undo_cut;
#[cfg(target_os = "linux")]
mod port_undo_dropped;
#[cfg(target_os = "linux")]
mod port_undo_guards;
#[cfg(target_os = "linux")]
mod port_undo_power;
#[cfg(target_os = "linux")]
mod port_version;
pub(crate) mod probe;
pub(in crate::lsmt_file) mod sealed;
#[cfg(target_os = "linux")]
mod stack_owned;
#[cfg(target_os = "linux")]
mod stand_ins;
