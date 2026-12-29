// Ported from AgentENV storage/ublk/src/ublk_caps.rs L34-55 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::*;

#[test]
fn ioctl_constants_are_nonzero() {
    assert_ne!(UBLK_U_CMD_UPDATE_SIZE, 0);
    assert_ne!(UBLK_F_UPDATE_SIZE, 0);
}

#[test]
fn update_size_command_matches_kernel_encoding() {
    assert_eq!(UBLK_U_CMD_UPDATE_SIZE, 0xC020_7515);
}

#[test]
fn feature_flag_matches_kernel_bit() {
    assert_eq!(UBLK_F_UPDATE_SIZE, 1 << 10);
}

#[test]
fn user_recovery_flags_match_kernel_bits() {
    assert_eq!(USER_RECOVERY_FLAGS, (1 << 3) | (1 << 4));
}
