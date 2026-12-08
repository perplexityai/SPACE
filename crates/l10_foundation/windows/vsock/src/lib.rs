//! An AF_VSOCK listener for Windows guests that accepts connections from the
//! host CID and hands them to a tonic server as async streams.
//!
//! The crate is empty on other targets.

#[cfg(windows)]
mod listener;
#[cfg(windows)]
pub use listener::{Listener, Stream};
