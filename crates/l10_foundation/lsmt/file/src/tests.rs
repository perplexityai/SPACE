//! Tests of the platform primitives that are added with the port; their expected
//! values are those of Linux. The upstream tests of `release_space` are in
//! `sys/release_space/tests.rs`.

#[cfg(target_os = "linux")]
mod port_release_space;
#[cfg(target_os = "linux")]
mod port_sys;
