//! Test support for implementations of the drive traits. A crate takes it as
//! a dev-dependency, so no production build holds its panicking assertions.

use pplx_space_drive_backend::{Attachment, DriveBackend, DriveError};

mod contract;

pub use contract::{Endpoint, assert_drive_backend_contract};
