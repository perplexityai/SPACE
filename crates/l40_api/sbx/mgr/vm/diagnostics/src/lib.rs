//! Firecracker's and the guest's diagnostics, read on the node for
//! sandbox-manager: see [`vm_diagnostics`].

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::expect_used))]

mod metrics {
    pub(crate) mod sandbox {
        pub(crate) mod vm;
    }
}
pub mod vm_diagnostics;
