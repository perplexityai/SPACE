# pplx-space-ublk-transport

Pieces of a ublk server that need no ublk device:

- `linux_cap`: read the capability sets of a process, take one capability
  out of the effective set of the calling thread, and set the sets and the
  ambient set before an `exec`. Linux only.
- `ublk_caps`: the `UPDATE_SIZE` control command, its feature bit, and the
  two feature bits of user recovery. The command and its feature bit are
  upstream's own definitions, a `u32` and a `u64`. `pplx-space-ublk-uapi` has
  both names too, the feature bit as a `u32`; a test compares each pair.

## Source

Two files are ported from AgentENV, <https://github.com/kvcache-ai/AgentENV>,
commit `468d29d6717d4a1256bbbf069a855b4c7f9dd5e9`, MIT License, Copyright (c)
2026 AgentENV. `LICENSE-AgentENV.txt` is that repository's `LICENSE` file,
unchanged.

| File here | Upstream file | sha256 of the upstream file |
|---|---|---|
| `src/linux_cap.rs` | `crates/linux-cap/src/lib.rs` | `0e4d50d43383755a62b1a7509d3d1f8ab987aaac4916dcd78f69b68dfba1e599` |
| `src/ublk_caps.rs` | `storage/ublk/src/ublk_caps.rs` | `39be28f8e6be4ca9640dc652d4d10de1b20fc5e9f0fb969236b2386af80a32e4` |

Each file starts with a three-line notice. The changes to upstream lines:

- `linux_cap.rs`: the mask word is taken with `get_mut` and not by index; the
  capability number is converted with `try_from` and not with `as`; the doc
  comment of `drop_effective_capability_for_current_thread` says that the
  drop is not a security boundary; the doc comment of
  `configure_current_process_capabilities` says that it changes the calling
  thread only; `rustfmt` put one `prctl` call on one line; the last three
  lines declare `added_tests`.
- `ublk_caps.rs`: one added line, `use pplx_space_ublk_uapi as ublk_sys;`;
  the last three lines declare `added_tests`.

`src/lib.rs`, `src/linux_cap/added_tests.rs`, `src/ublk_caps/added_tests.rs`
and `tests/capability.rs` are not from upstream. The drop of a capability
of 32 or more, which is in the second word of each set, is tested there
with `CAP_WAKE_ALARM` (35).

The doc comments of `src/ublk_caps.rs` are carried unchanged from upstream.
Three of them (lines 7, 25 and 33) name `UVMUblkCtrl::get_features`. That is
a type of the upstream project and one of its methods, in
`storage/ublk/src/ctrl.rs` at the commit above (`pub struct UVMUblkCtrl` at
line 225, `get_features` at line 240). It is not in this repository.
