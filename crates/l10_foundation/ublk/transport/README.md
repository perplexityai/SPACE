# pplx-space-ublk-transport

Pieces of a ublk server. No test of this crate needs a ublk device.

- `linux_cap`: read the capability sets of a process, take one capability
  out of the effective set of the calling thread, and set the sets and the
  ambient set before an `exec`. Linux only.
- `ublk_caps`: the `UPDATE_SIZE` control command, its feature bit, and the
  two feature bits of user recovery. The command and its feature bit are
  upstream's own definitions, a `u32` and a `u64`. `pplx-space-ublk-uapi` has
  both names too, the feature bit as a `u32`; a test compares each pair.
- `UVMUblkCtrlBuilder` and `UVMUblkCtrl`: the control handle of a device.
  The builder holds the number of queues, the depth of a queue, the size of
  an I/O buffer, the device flags, the device id and an owner tag. The
  handle has upstream's eleven control commands: `get_features`,
  `update_size`, `add_dev`, `del_dev`, `start_dev`, `stop_dev`,
  `set_params`, `get_params`, `start_user_recovery`, `end_user_recovery`
  and `get_dev_info`. `add_dev` and
  `get_dev_info` store the device info that the kernel wrote in the handle
  when the command completes. `update_size` returns a future that does not
  borrow the handle: the handle keeps the port in an `Arc`, and the future
  has a share of it. A command goes to
  the kernel through a `CtrlPort`: one method that takes the command number,
  the 80-byte command area and the payload, which is the memory that the
  kernel reads or writes for the command and that the command area names,
  and returns the result of the completion with the payload. The port owns the payload from the call until the
  completion. When the future of the call is dropped first, the port keeps
  the payload until the completion arrives and then frees it. A port leaks a
  payload only when the completion can never arrive, because the port itself
  is gone. No port in this crate reaches a kernel yet; the tests answer the
  commands from a script. Plan for the port that reaches the kernel: the
  send of the ring takes the box and calls a closure with the pointer that
  the ring owns; the port builds the io_uring entry there, and does not
  send a command whose `addr` differs from that pointer: it checks, or it
  writes `addr` again from the pointer of the ring. Linux only.
- `wait_for_ublk_dev`: wait until the block node of a device opens for
  reading. Linux only.

## Source

Four files are ported from AgentENV, <https://github.com/kvcache-ai/AgentENV>,
commit `468d29d6717d4a1256bbbf069a855b4c7f9dd5e9`, MIT License, Copyright (c)
2026 AgentENV. `LICENSE-AgentENV.txt` is that repository's `LICENSE` file,
unchanged.

| File here | Upstream file | sha256 of the upstream file |
|---|---|---|
| `src/ctrl.rs` | `storage/ublk/src/ctrl.rs`, lines 109 to 198, 202 to 214 and 225 to 615 | `afde76a8174f67c5a83e14982325aae4b56af554be0fbfa44ce66161a099a231` |
| `src/linux_cap.rs` | `crates/linux-cap/src/lib.rs` | `0e4d50d43383755a62b1a7509d3d1f8ab987aaac4916dcd78f69b68dfba1e599` |
| `src/ublk_caps.rs` | `storage/ublk/src/ublk_caps.rs` | `39be28f8e6be4ca9640dc652d4d10de1b20fc5e9f0fb969236b2386af80a32e4` |
| `src/wait.rs` | `storage/ublk/src/lib.rs`, lines 58 to 93 | `89a504fc7d683e1ee53afce4f9f18ecf5d718d1ce4ab3d749eb1f34d1ddc309f` |

Each file starts with a three-line notice. The changes to upstream lines:

- `ctrl.rs`: the handle has a type parameter, the port, and keeps it in an
  `Arc` in a private field in place of upstream's public fields `ctrl_file`
  and `ring`; the future of `update_size` has a clone of that `Arc`, where
  upstream gives it a clone of the ring and the number of the file
  descriptor of the control device, so a future of `update_size` that is
  polled after the handle is dropped still reaches the control device, where
  upstream's sends to a descriptor number that is closed by then or that
  names another file; `update_size` has the bound `P: Send + Sync + 'static`;
  `with_port` holds the lines of upstream's `build` that fill the device
  info, and the lines of `build` that load the kernel module and open the
  control device are not here; `get_features` gives the command header and
  a heap buffer for the feature word to the port, where upstream builds an
  io_uring entry and sends it to its ring; the memory of a control command
  that the kernel writes is a heap buffer that the port owns until the
  completion, upstream passes the address of a variable of the call, which
  is freed when the call is dropped; the private function `send` takes the
  port, writes the address and the length of the buffer into the header and
  gives both to the port; `add_dev` and `get_dev_info` give the port a heap
  copy of the
  device info and store the copy that comes back in the handle, where
  upstream passes the address of the field of the handle; after a call of
  `add_dev` or `get_dev_info` that is dropped while its command is in
  flight, the handle keeps the device info that it had, so after a dropped
  `add_dev` the handle does not hold the id the kernel chose, where
  upstream's kernel writes to the field of the handle at the completion;
  in `start_dev` and `end_user_recovery`, the pid in data[0] is written with
  u64::from(std::process::id()); upstream casts nix's i32 with as; the value is
  the same; `set_params` and `get_params` give the port a heap copy of the
  parameters as a `ParamsPayload`, a private struct of `ctrl/port.rs` with
  the fields of `ublk_params` at their offsets and its 4 padding bytes as a
  field, where upstream passes the address of a `ublk_params` of the call;
  the 4 padding bytes of ublk_params (116-119) are zero in the memory the
  kernel reads, upstream leaves them unset; the commands with no payload
  give the port an empty
  payload, with `addr` and `len` 0 as upstream; the error is `CtrlError` and not
  `anyhow::Error`, with upstream's two texts for each command; the function
  `encode` makes
  the command bytes; the control command tail bytes 32-79 are zero, upstream
  leaves them unset; an assertion holds that the header has no padding; the
  last four lines declare `added_tests` and `scripted_port`.
- `linux_cap.rs`: the mask word is taken with `get_mut` and not by index; the
  capability number is converted with `try_from` and not with `as`; the doc
  comment of `drop_effective_capability_for_current_thread` says that the
  drop is not a security boundary; the doc comment of
  `configure_current_process_capabilities` says that it changes the calling
  thread only; `rustfmt` put one `prctl` call on one line; the last three
  lines declare `added_tests`.
- `ublk_caps.rs`: one added line, `use pplx_space_ublk_uapi as ublk_sys;`;
  the last three lines declare `added_tests`.
- `wait.rs`: the path and the schedule of tries are arguments of the private
  function `wait_for_path`, which holds upstream's loop, and
  `wait_for_ublk_dev` calls it with upstream's path and upstream's schedule;
  upstream's two arrays of the schedule, `interval_ms` and `retry_times`, are
  the constants `INTERVAL_MS` and `RETRY_TIMES` before the function, so that
  a test can read them, with upstream's values and comment line and with the
  types that rustc infers for upstream's arrays, `u64` and `i32`; the error
  is `WaitForDevError` and not `anyhow::Error`; the text for a node that did
  not appear has no device id before the path, which holds the id; the last
  two lines declare `added_tests`.

The dependencies differ from those of upstream's crate,
`storage/ublk/Cargo.toml`: `thiserror` is here in place of `anyhow`, for the
typed errors; `nix` has the one feature `process`, for `getpid`, where
upstream names five features; `tokio` is a dependency of the library with
the one feature `time`, for the pause of `start_user_recovery`, and of the
tests with the features `macros`, `rt`, `sync` and `test-util`, where
upstream has it with the feature `full`; `libc`, `tracing` and `tempfile`
are upstream's crates at the version of this workspace;
`pplx-space-ublk-uapi` is in place of upstream's `ublk-sys`;
`pplx-space-test-env` is not upstream's, it is for the one test that needs a
user that is not root. This crate uses no other dependency of upstream.

`src/lib.rs`, `src/ctrl/port.rs`, `src/ctrl/scripted_port.rs`, the three
files named `added_tests.rs` and `tests/capability.rs` are not from
upstream. The drop of a capability of 32 or more, which is in the second
word of each set, is tested in `tests/capability.rs` with `CAP_WAKE_ALARM`
(35).

The doc comments of `src/ublk_caps.rs` are carried unchanged from upstream.
Three of them (lines 7, 25 and 33) name `UVMUblkCtrl::get_features`. That
method is in `src/ctrl.rs`.
