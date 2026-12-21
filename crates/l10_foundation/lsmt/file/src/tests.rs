//! Tests that are added with the port. The expected values of the tests of the platform
//! primitives are those of Linux. The upstream tests of `release_space` are in
//! `sys/release_space/tests.rs`.

mod port_io;
#[cfg(target_os = "linux")]
mod port_release_space;
#[cfg(target_os = "linux")]
mod port_sys;
