//! Test added to the ported file. The file keeps upstream's own definitions
//! of the size-update command and its feature flag; the uapi crate has both
//! names too. This test fails when the two stop being equal.

use pplx_space_ublk_uapi as uapi;

use super::{UBLK_F_UPDATE_SIZE, UBLK_U_CMD_UPDATE_SIZE};

#[test]
fn local_definitions_equal_the_uapi_constants() {
    // The command is a u32 on both sides.
    assert_eq!(UBLK_U_CMD_UPDATE_SIZE, uapi::UBLK_U_CMD_UPDATE_SIZE);
    // The flag is a u64 here, as upstream wrote it, and a u32 in the uapi
    // crate, as every feature flag there. Widening the u32 loses nothing.
    assert_eq!(UBLK_F_UPDATE_SIZE, u64::from(uapi::UBLK_F_UPDATE_SIZE));
}
