//! The argument line of a control command for one ublk device, and the one line
//! that answers it. Each command is for a short process of its own, so that a
//! command that hangs in the kernel holds nothing but itself. The program that
//! sends the commands is not in this crate yet.

mod request;

pub use request::{Answer, Request, RequestError};

mod shape;
#[cfg(test)]
mod tests;

pub use shape::DeviceShape;
