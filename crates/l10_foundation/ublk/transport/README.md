# pplx-space-ublk-transport

Pieces of a ublk server. No test of this crate needs a ublk device. No crate
of this repository depends on this crate and nothing calls it. In `BUILD.bazel`
the `visibility` of `lib`, `unit_test` and `integration_capability` names this
package. Bazel also lets the package `//bazel` see them, because the macros
`_space_rust_library` and `_space_rust_test` of `bazel/rust.bzl` make them. A
target in the package of another crate that names the library does not build.

- `linux_cap`: read the capability sets of a thread, take one capability
  out of the effective set of the calling thread, and set the sets and the
  ambient set before an `exec`. Linux only.
- `ublk_caps`: the `UPDATE_SIZE` control command, its feature bit, and the
  two feature bits of user recovery. The command and its feature bit are
  upstream's own definitions, a `u32` and a `u64`. `pplx-space-ublk-uapi` has
  both names too, the feature bit as a `u32`; a test compares each pair.
- `UVMUblkCtrlBuilder` and `UVMUblkCtrl`: the control handle of a device.
  The builder holds a name, the number of queues, the depth of a queue, the size of
  an I/O buffer, the device flags, the device id and an owner tag. The
  handle has upstream's eleven control commands: `get_features`,
  `update_size`, `add_dev`, `del_dev`, `start_dev`, `stop_dev`,
  `set_params`, `get_params`, `start_user_recovery`, `end_user_recovery`
  and `get_dev_info`. It also has the public fields `name` and `dev_info`, and
  `get_cdev_path`, the path of the character device. A `CtrlError` names its
  command with a `CtrlOp`. `Payload` is the sealed trait of the memory of a
  command. `add_dev` stores
  the device info that the kernel wrote in the handle when the command
  completes with 0, and `get_dev_info` when the command completes. `update_size` returns a future that does not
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
  commands from a script. Linux only.
- `wait_for_ublk_dev`: wait until the block node of a device opens for
  reading. Linux only.

## Source

Four files are ported from AgentENV, <https://github.com/kvcache-ai/AgentENV>,
commit `468d29d6717d4a1256bbbf069a855b4c7f9dd5e9`, MIT License, Copyright (c)
2026 AgentENV. `LICENSE-AgentENV.txt` is that repository's `LICENSE` file,
unchanged.

| File here | Upstream file | sha256 of the upstream file |
|---|---|---|
| `src/ctrl.rs` | `storage/ublk/src/ctrl.rs`, lines 109 to 163, 173 to 198, 202 to 214, 225 to 595 and 599 to 614 | `afde76a8174f67c5a83e14982325aae4b56af554be0fbfa44ce66161a099a231` |
| `src/linux_cap.rs` | `crates/linux-cap/src/lib.rs` | `0e4d50d43383755a62b1a7509d3d1f8ab987aaac4916dcd78f69b68dfba1e599` |
| `src/ublk_caps.rs` | `storage/ublk/src/ublk_caps.rs` | `39be28f8e6be4ca9640dc652d4d10de1b20fc5e9f0fb969236b2386af80a32e4` |
| `src/wait.rs` | `storage/ublk/src/lib.rs`, lines 58 to 93 | `89a504fc7d683e1ee53afce4f9f18ecf5d718d1ce4ab3d749eb1f34d1ddc309f` |

Each ported file names its source path and line range on its first lines. The
tests that upstream keeps inside `ctrl.rs`, `linux_cap` and `ublk_caps.rs` are
in `src/ctrl/tests.rs`, `src/linux_cap/tests.rs` and `src/ublk_caps/tests.rs`.

Compare each ported file with its source at the pin. Run this from this
directory; it needs `bash`, `git`, `curl`, `sed`, `grep`, `sort`, `mktemp`,
`rm` and network access, ignores whitespace and prints the insertions and
deletions per file:

    re='^// Ported from AgentENV ([^ ]+)( L([0-9]+)-([0-9]+))? at ([0-9a-f]{40})$'; t=$(mktemp)
    for f in $(grep -rlE "$re" src | sort); do
      grep -E "$re" "$f" | while read -r line; do
        src=$(sed -E "s#$re#\1#" <<<"$line"); a=$(sed -E "s#$re#\3#" <<<"$line")
        b=$(sed -E "s#$re#\4#" <<<"$line"); sha=$(sed -E "s#$re#\5#" <<<"$line")
        curl -fsSL "https://raw.githubusercontent.com/kvcache-ai/AgentENV/$sha/$src" | sed -n "${a:-1},${b:-\$}p"
      done > "$t"
      echo "== $f"; git diff --no-index -w --shortstat "$t" "$f"
    done; rm -f "$t"

Replace `--shortstat` with `-p` to print the full difference.

## Differences from upstream

Test names are module paths in this crate.

1. A control command goes to the kernel through a `CtrlPort`. The handle has
   the port as a type parameter and keeps it in a private field, in place of
   upstream's public fields `ctrl_file` and `ring`. The function `encode` makes
   the command bytes and `send` gives them, with the payload, to the port. The
   builder's `with_port` takes the place of upstream's `build`: it takes a port,
   not a ring, loads no module, opens no control device and cannot fail. A
   command with no payload gives the port an empty payload, and `addr` and `len`
   of its command area are 0, as upstream leaves them.
   Test: `ctrl::added_tests::get_features_sends_one_command_and_returns_the_word_the_kernel_wrote`.
2. The port owns the memory that the kernel writes, as a heap buffer, until the
   completion. Upstream passes the address of a variable of the call, or of a
   field of the handle, and a call dropped in flight frees it while the kernel
   can still write. The handle gets the device info only from a call that sees
   its command complete (items 3 and 18).
   Test: `ctrl::added_tests::the_port_keeps_the_reply_buffer_of_a_dropped_call_until_the_completion`.
3. It follows from item 2 that a dropped `add_dev` or `get_dev_info` leaves the
   device info of the handle as it was. After a dropped `add_dev` the handle
   does not hold the id that the kernel chose. A handle of the default builder
   then has no device id, and its device commands are refused (item 19).
   Tests: `ctrl::added_tests::a_dropped_add_dev_leaves_the_handle_without_the_id_that_the_kernel_chose`
   and `ctrl::added_tests::a_dropped_get_dev_info_leaves_the_device_info_of_the_handle`.
4. The handle keeps the port in an `Arc`. The future of `update_size` has a
   share of it, so it still reaches the control device after the handle is
   dropped; upstream's holds the number of a closed file descriptor.
   `update_size` has the bound `P: Send + Sync + 'static`.
   Test: `ctrl::added_tests::update_size_reaches_the_port_after_the_handle_is_dropped`.
5. Bytes 32 to 79 of a control command are zero; upstream leaves them unset. An
   assertion at compile time holds that the header has no padding.
   Test: `ctrl::added_tests::a_command_is_the_header_in_kernel_field_order_and_then_zeros`.
6. The 4 padding bytes of `ublk_params` (116 to 119) are zero in the memory
   that the kernel reads; upstream leaves them unset. `set_params` and
   `get_params` give the port a `ParamsPayload`, a copy with the padding as a
   field.
   Test: `ctrl::added_tests::set_params_gives_the_kernel_each_field_at_its_offset_and_zeros_in_the_padding`.
7. `start_dev` and `end_user_recovery` write the process id with
   `u64::from(std::process::id())`; upstream casts an `i32` with `as`. The value
   is the same.
   Tests: `ctrl::added_tests::start_dev_sends_the_process_id_and_retries_on_eintr`
   and `ctrl::added_tests::end_user_recovery_sends_the_process_id_and_retries_on_eintr`.
8. Errors are typed, not `anyhow::Error`. `CtrlError` tells a command that did
   not reach the kernel (`Submit`) from one that the kernel completed with an
   error (`Request`), and keeps the cause and its errno. `WaitForDevError`
   tells an open that a later try does not change (`Open`) from a node that did
   not appear (`NotAccessible`).
   Tests: `ctrl::added_tests::get_features_tells_a_command_that_was_not_sent_from_one_the_kernel_refused`
   and `wait::added_tests::an_error_that_a_later_try_does_not_change_ends_the_wait_with_its_cause`.
9. The text for a node that did not appear has no device id before the path,
   which holds the id.
   Test: `wait::added_tests::a_missing_path_is_tried_through_the_whole_schedule`.
10. `wait_for_ublk_dev` calls a private `wait_for_path`, which holds upstream's
    loop and takes the path and the schedule as arguments. The schedule is in
    the constants `INTERVAL_MS` and `RETRY_TIMES`, with upstream's values.
    A private `block_node` makes the path `/dev/ublkbN` from the id.
    Tests: `wait::added_tests::the_default_schedule_is_upstreams`,
    `wait::added_tests::the_block_node_of_a_device_is_named_by_its_id` and
    `wait::added_tests::the_wait_for_a_device_that_does_not_exist_does_not_end_at_once`.
11. `linux_cap` takes the mask word with `get_mut`, not by index, and converts
    the capability number with `try_from`, not with `as`.
    Tests: `linux_cap::added_tests::masks_hold_each_capability_once_in_the_word_it_belongs_to`
    and `linux_cap::added_tests::numbers_outside_0_to_63_are_refused`.
12. `ublk_caps.rs` takes upstream's `ublk_sys` names from
    `pplx-space-ublk-uapi`.
    Test: `ublk_caps::added_tests::local_definitions_equal_the_uapi_constants`.
13. Comments and layout, with no test because no behaviour changes. Each ported
    file starts with lines that name its source and license. `ctrl.rs` and
    `wait.rs` gain module docs. `ctrl.rs` gains or extends comments on the port
    field, `with_port`, the size assertion, `encode`, `send`, `update_size`,
    `add_dev` and `get_dev_info`; `wait.rs` gains the doc comments of
    `WaitForDevError`. Two doc comments of `linux_cap.rs` say that dropping a
    capability is not a security boundary and that configuring the capabilities
    changes the calling thread only. The `use` and `mod` lines are those of the
    files as they are here, `rustfmt` lays out the changed code (one `prctl`
    call is on one line), and the tests are in sibling files, by the test
    placement rule of this repository.
14. The builder has no `zero_copy` method (upstream's lines 164 to 172). The
    method only sets `UBLK_F_AUTO_BUF_REG`, and this crate has no server code
    for the buffers of that flag, so a device made with it could not do I/O. The
    carried test `ctrl::tests::user_recovery_toggles_recovery_and_reissue_flags`
    sets another flag bit, `UBLK_F_UPDATE_SIZE`, in the private field
    `ctrl_flags` in place of the call.
    Test: `ctrl::added_tests::every_switch_on_gives_the_user_recovery_flags_and_no_zero_copy_flag`.
15. A `timeout` of `start_user_recovery` that is too long for the clock to
    hold, such as `Duration::MAX`, sets no deadline. Upstream adds it to the
    time of the call, and that addition panics.
    Tests: `ctrl::added_tests::start_user_recovery_with_the_longest_timeout_retries_until_the_kernel_answers_0`
    and `ctrl::added_tests::start_user_recovery_with_the_longest_timeout_sends_the_command_and_does_not_panic`.
16. A completion result of `i32::MIN` is an error with the errno `i32::MAX`.
    Upstream negates the result with no check, and `i32::MIN` has no negation.
    Tests: `ctrl::added_tests::a_result_with_no_negation_is_a_refused_request`
    and `ctrl::added_tests::a_result_of_i32_min_is_an_error_of_the_call_and_no_panic`.
17. `del_dev` takes an `ENODEV` answer that follows an `EINTR` answer of the
    same call as success. An `ENODEV` answer to the first command is an error.
    The driver marks the device as deleted before it waits for the device
    number to become free. `EINTR` means that a signal interrupted that wait.
    This is from the driver source; it was not run. The command that `del_dev`
    sends again waits again or finds no device. If the number became free and
    another `add_dev` took it between the two commands, the second command
    deletes that new device. This crate cannot tell. No test covers that case.
    Tests: `ctrl::added_tests::del_dev_takes_enodev_after_eintr_as_a_device_that_is_deleted`,
    `ctrl::added_tests::del_dev_after_eintr_fails_with_any_errno_but_enodev`
    and `ctrl::added_tests::del_dev_fails_with_the_errno_of_any_other_result`.
18. An `add_dev` that the kernel refuses leaves the handle with the device
    info that it had, but with the device id `u32::MAX`, which is no id.
    Upstream's handle keeps what the kernel wrote. A later `add_dev` of the
    handle asks the kernel to choose the id, also when the builder had set one.
    An `add_dev` that is not sent leaves the handle unchanged.
    Tests: `ctrl::added_tests::add_dev_that_the_kernel_refuses_leaves_the_handle_without_a_device_id`,
    `ctrl::added_tests::an_add_dev_after_a_refused_one_asks_the_kernel_to_choose_the_id`
    and `ctrl::added_tests::add_dev_that_is_not_sent_leaves_the_device_info`.
19. A handle with no device id sends no command for a device: `del_dev`,
    `start_dev`, `stop_dev`, `set_params`, `get_params`, `get_dev_info`,
    `start_user_recovery`, `end_user_recovery` and `update_size` fail with
    `CtrlError::NoDevice`.
    Test: `ctrl::added_tests::a_handle_without_a_device_id_sends_no_device_command`.
20. `update_size` fails with `CtrlError::NotStarted`, and sends nothing,
    unless a `start_dev` or `end_user_recovery` of the handle succeeded, and
    after it no `stop_dev` or `del_dev` of the handle succeeded and no
    `add_dev` of the handle completed. A handle with no device id fails with
    `CtrlError::NoDevice` before this check (item 19), as after an `add_dev`
    that the kernel refused. The check is at the call: a future that was made
    before `stop_dev` still sends its command.
    Tests: `ctrl::added_tests::update_size_before_a_start_sends_nothing`,
    `ctrl::added_tests::update_size_is_sent_after_end_user_recovery`,
    `ctrl::added_tests::update_size_after_stop_dev_or_del_dev_sends_nothing`,
    `ctrl::added_tests::update_size_after_a_start_that_the_kernel_refused_sends_nothing`,
    `ctrl::added_tests::update_size_after_a_refused_end_user_recovery_sends_nothing`
    and `ctrl::added_tests::update_size_after_an_add_dev_of_the_handle_sends_nothing`.
21. `CapabilitySets::current` and `has_effective_capabilities` answer for the
    calling thread, from `/proc/thread-self/status`; upstream reads
    `/proc/self/status`, which holds the sets of the first thread of the
    process. `from_proc_status` takes a set value of 1 to 16 hex digits only;
    upstream also takes a sign and more digits.
    Tests: `linux_cap::added_tests::queries_of_the_calling_thread_agree_with_proc_thread_self_status`,
    `linux_cap::added_tests::a_set_value_that_is_no_64_bit_hex_number_is_an_error`
    and the case `the_query_on_a_thread_that_dropped_the_capability_is_false`
    of `tests/capability.rs`.
22. The wait does not pause after its last try; upstream does. The longest
    wait of the default schedule is 29 050 ms of pauses, not 30 050 ms: the
    pauses are 5 of 10 ms, 10 of 100 ms, 10 of 500 ms and 24 of 1000 ms, less
    the last one.
    Test: `wait::added_tests::no_pause_follows_the_last_try`.

## Known behaviour, as upstream

1. `start_dev` and `end_user_recovery` send `std::process::id()`, the id of
   the process as the process sees it. A driver that compares this number,
   unchanged, with the id that it stored when the process opened the character
   device refuses the command unless the caller is in the PID namespace of the
   host.
   Tests: `ctrl::added_tests::start_dev_sends_the_process_id_and_retries_on_eintr`
   and `ctrl::added_tests::end_user_recovery_sends_the_process_id_and_retries_on_eintr`.
2. Four commands are sent again after an `EINTR` answer, with no limit and no
   pause: `del_dev`, `start_dev`, `end_user_recovery` and
   `start_user_recovery`. The deadline and the pause of `start_user_recovery`
   are for `EBUSY` only.
   Tests: `ctrl::added_tests::del_dev_sends_the_command_again_while_the_kernel_answers_eintr`,
   `ctrl::added_tests::start_dev_sends_the_process_id_and_retries_on_eintr`,
   `ctrl::added_tests::end_user_recovery_sends_the_process_id_and_retries_on_eintr`
   and `ctrl::added_tests::start_user_recovery_retries_eintr_with_no_pause_and_no_deadline`.

## Not ported

This crate has the capability functions and the control commands. It leaves
out of these files:

- Zero copy (auto-registered buffers): no code here registers or uses such a
  buffer, because nothing here does I/O. The builder's `zero_copy` switch is not
  here (difference 14).
- The startup recorder: it records the reads of a start for prefetch, and this
  crate has no read path.
- Module loading (`modprobe`, also through `sudo`), and the functions that ask
  whether the module is there: loading a kernel module is a task of the host's
  operator, not of a library. Opening `/dev/ublk-control` is not here either,
  because no port reaches a kernel.
- Log setup: the program that uses a library sets up its logging.
- Metrics and slow-request tracking: they measure I/O requests, and this crate
  has none.

`delete_dev`, which stops and deletes a device by id, is not here: it needs a
handle on the real control device. Of what upstream's `lib.rs` re-exports, the
device, the queue, the I/O buffers and the target are not carried either; they
are for later changes.

## Dependencies and new files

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

`src/lib.rs`, `src/ctrl/port.rs`, `src/ctrl/scripted_port.rs`, the four
files named `added_tests.rs` and `tests/capability.rs` are not from
upstream. The drop of a capability of 32 or more, which is in the second
word of each set, is tested in `tests/capability.rs` with `CAP_WAKE_ALARM`
(35).

The capability tests of `tests/capability.rs` are the seven cases of the one
test `capability` of a binary without the libtest harness, because the suite
check of this repository takes a whole privileged binary only without that
harness. The binary prints one line for each case that fails, with its name,
and one line with the counts of cases run, passed and failed.

The doc comments of `src/ublk_caps.rs` are carried unchanged from upstream.
Three of them (lines 7, 25 and 33) name `UVMUblkCtrl::get_features`. That
method is in `src/ctrl.rs`.
