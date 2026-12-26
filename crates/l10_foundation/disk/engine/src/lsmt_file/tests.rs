//! Tests that are added with the port. The expected values of the tests of the platform
//! primitives and of the local file are those of Linux. The upstream tests of `release_space`
//! are in `sys/release_space/tests.rs`, and those of the local file in
//! `backend/local/tests.rs`. `probe` has the two probes of the filesystem that the tests of
//! direct I/O and of the page cache call, those of the source too, and the tests of the
//! probes themselves. The upstream tests of the file helpers are in `tests/carried_file.rs`.

mod carried_file;
mod port_file;
mod port_io;
#[cfg(target_os = "linux")]
mod port_local;
#[cfg(target_os = "linux")]
mod port_local_offload;
#[cfg(target_os = "linux")]
mod port_local_seek;
#[cfg(target_os = "linux")]
mod port_release_space;
#[cfg(target_os = "linux")]
mod port_reserve_space;
#[cfg(target_os = "linux")]
mod port_sys;
pub(crate) mod probe;
