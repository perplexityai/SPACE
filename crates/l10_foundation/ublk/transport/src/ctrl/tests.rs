// Ported from AgentENV storage/ublk/src/ctrl.rs L599-614 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::*;

#[test]
fn user_recovery_toggles_recovery_and_reissue_flags() {
    let recovery = (ublk_sys::UBLK_F_USER_RECOVERY | ublk_sys::UBLK_F_USER_RECOVERY_REISSUE) as u64;
    let other = ublk_caps::UBLK_F_UPDATE_SIZE;

    let mut builder = UVMUblkCtrlBuilder::new();
    builder.ctrl_flags = other;
    let builder = builder.user_recovery(true);
    assert_eq!(builder.ctrl_flags, recovery | other);

    let builder = builder.user_recovery(false);
    assert_eq!(builder.ctrl_flags, other);
}
