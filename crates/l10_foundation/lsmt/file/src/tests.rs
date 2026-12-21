//! Tests of the platform primitives. The ported files have no upstream tests;
//! these are added with the port, and their expected values are those of Linux.

#[cfg(target_os = "linux")]
mod port_sys;
