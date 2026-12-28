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
  `build` opens `/dev/ublk-control` and takes a ring; `build_at` does so at a
  path that the caller names (item 130); `with_port` takes a `CtrlPort`.
  The builder holds a name, the number of queues, the depth of a queue, the
  size of an I/O buffer, the device flags, the device id and an owner tag. The
  handle has upstream's eleven control commands: `get_features`,
  `update_size`, `add_dev`, `del_dev_async`, `start_dev`, `stop_dev`,
  `set_params`, `get_params`, `start_user_recovery`, `end_user_recovery`
  and `get_dev_info`. Six are not public. Only a build sends `add_dev`
  (item 104), only `start` sends `start_dev`, and only `recover` and `resume`
  send the two recovery commands. Only the calls that end a device from another
  process send a stop, and only they and a build that fails send a delete
  (items 99 and 120). It also has the public field `name`, `dev_info`, which
  reads the device info, and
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
  and returns the result of the completion with the payload. It returns
  `PortError::NotSent` for a command that did not reach the kernel, and then
  frees the payload, and `PortError::CompletionLost` for a command whose
  completion did not come back, and then keeps the payload for ever, because
  the kernel may still write to it. The
  port owns the payload from the call until the completion. When the future of
  the call is dropped first, the port keeps the payload until the completion
  arrives and then frees it. Linux only.
- `RingCtrlPort` and `UringCmdRing`: the `CtrlPort` on the control device and
  a ring that gives the kernel one command. A command in flight holds its
  payload and a share of the open file, and leaks both when the ring drops the
  command without a result. It sends a command only when `addr` and `len` of
  its header name the payload (`addr` is 0 for a payload of size 0); another
  command is `PortError::NotSent` and reaches no ring. `send_uring_cmd` is
  unsafe and has the contract of `CtrlPort::submit`: the seal stops another
  crate from implementing the trait, not from calling it. For a command that
  the kernel can hold without limit, `START_DEV` and `END_USER_RECOVERY`, the
  port uses `send_endable_uring_cmd`, whose `EndCommand` asks, when it is
  dropped with the future, for the end of the command. Linux only.
- `CtrlRing`: the `UringCmdRing` of the control commands, an `io_uring` ring on
  a thread of its own. No caller waits in the kernel. `new` blocks until the
  thread is set up, with a time limit. No test sends a command of the ublk
  driver through it. Linux only.
- `end_device`, `end_device_after_stop` and `give_up_device`: stop and delete
  the device of an owner from another process than its server, within a limit
  of the caller. `read_device`: what a number names, with no change. Linux
  only.
- `wait_for_ublk_dev`: wait until the block node of a device opens for
  reading. Linux only.
- `ServerLock`: the lock of a write file, which a server holds for as long as
  its process lives. Linux only.

## Source

Six files are ported from AgentENV, <https://github.com/kvcache-ai/AgentENV>,
commit `468d29d6717d4a1256bbbf069a855b4c7f9dd5e9`, MIT License, Copyright (c)
2026 AgentENV. `LICENSE-AgentENV.txt` is that repository's `LICENSE` file,
unchanged.

| File here | Upstream file | sha256 of the upstream file |
|---|---|---|
| `src/ctrl.rs` | `storage/ublk/src/ctrl.rs`, line 12 and lines 101 to 107, 109 to 163, 173 to 198, 200 to 595 and 599 to 614 | `afde76a8174f67c5a83e14982325aae4b56af554be0fbfa44ce66161a099a231` |
| `src/ctrl/delete.rs` | `storage/ublk/src/lib.rs`, lines 34 to 56 | `89a504fc7d683e1ee53afce4f9f18ecf5d718d1ce4ab3d749eb1f34d1ddc309f` |
| `src/ctrl/uring_ring.rs` | `storage/util/src/io_ring/worker.rs`, lines 106 to 157 | `dee701445e916174e3e08449d9374feb066890384b8d90573fe0bcaa94b6624f` |
| `src/ctrl/uring_ring.rs` | `storage/util/src/io_ring/uring.rs`, lines 278 to 297 | `ba6b51006663bf296b73d00add1197fabc8904e9db729d49aff16006356e814c` |
| `src/linux_cap.rs` | `crates/linux-cap/src/lib.rs` | `0e4d50d43383755a62b1a7509d3d1f8ab987aaac4916dcd78f69b68dfba1e599` |
| `src/ublk_caps.rs` | `storage/ublk/src/ublk_caps.rs` | `39be28f8e6be4ca9640dc652d4d10de1b20fc5e9f0fb969236b2386af80a32e4` |
| `src/wait.rs` | `storage/ublk/src/lib.rs`, lines 58 to 93 | `89a504fc7d683e1ee53afce4f9f18ecf5d718d1ce4ab3d749eb1f34d1ddc309f` |

Each ported file names its source path and line range on its first lines. The
tests that upstream keeps inside `ctrl.rs`, `linux_cap` and `ublk_caps.rs`
are in `src/ctrl/tests.rs`, `src/linux_cap/tests.rs` and
`src/ublk_caps/tests.rs`.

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
   the command bytes and `send` gives them, with the payload, to the port.
   `build` takes a `UringCmdRing`, not upstream's ring handle, opens the control
   device and loads no module. It shares its body with `with_port`, which is not
   upstream's: it takes a port, opens nothing and cannot fail. A command with no
   payload gives the port an empty payload, and `addr` and `len`
   of its command area are 0, as upstream leaves them.
   Test: `ctrl::added_tests::get_features_sends_one_command_and_returns_the_word_the_kernel_wrote`.
2. The port owns the memory that the kernel writes, as a heap buffer, until the
   completion, and for ever when the completion does not come back. Upstream
   passes the address of a variable of the call, or of a field of the handle,
   and a call dropped in flight frees it while the kernel can still write.
   The handle gets the device info only from a call that sees
   its command complete (items 3 and 18).
   `RingCtrlPort` sends a command only when its header names that memory;
   another command is `PortError::NotSent` and reaches no ring.
   Tests:
   `ctrl::added_tests::the_port_keeps_the_reply_buffer_of_a_dropped_call_until_the_completion`,
   `ctrl::added_tests::add_dev_with_a_lost_completion_keeps_the_device_info_and_the_payload`
   and `ctrl::added_tests::add_dev_that_is_not_sent_leaves_the_device_info`.
3. It follows from item 2 that a dropped `add_dev` or `get_dev_info` leaves the
   device info of the handle as it was, but for the device id that item 18
   drops, and so does one whose completion does not come back. After a dropped `add_dev` the handle
   does not hold the id that the kernel gave the device. A handle of the default builder
   then has no device id, and its device commands are refused (item 19).
   Tests: `ctrl::added_tests::a_dropped_add_dev_leaves_the_handle_without_the_id_that_the_kernel_chose`,
   `ctrl::added_tests::a_dropped_get_dev_info_leaves_the_device_info_of_the_handle`,
   `ctrl::added_tests::add_dev_with_a_lost_completion_keeps_the_device_info_and_the_payload`
   and `ctrl::added_tests::get_dev_info_with_a_lost_completion_keeps_the_device_info_and_the_payload`.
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
8. Errors are typed, not `anyhow::Error`. `CtrlError` tells three cases apart:
   a command that did not reach the kernel (`Submit`, from
   `PortError::NotSent`), one whose completion did not come back, so that the
   state of the device in the kernel is unknown (`Lost`, from
   `PortError::CompletionLost`, from `start_user_recovery` on an `EINTR`
   at or after its deadline, and from a command that was answered with
   `EINTR` and whose device could not be proven to be still ours, item 17,
   and from `start_dev`, `end_user_recovery` and `start_user_recovery` when a
   command is not sent after an earlier one was answered with `EINTR`),
   and one that the kernel completed with an
   error (`Request`). `Submit` and `Request` keep the cause and its errno. No
   command is sent again after a `Lost`. A `Lost` confirms nothing: `start_dev` and `end_user_recovery` do not count
   as succeeded. After an `add_dev` with a number that the caller did not name, the
   handle does not know the device (item 25). `WaitForDevError`
   tells an open that a later try does not change (`Open`) from a node that did
   not appear (`NotAccessible`).
   Tests:
   `ctrl::added_tests::get_features_tells_a_command_that_was_not_sent_from_one_the_kernel_refused`,
   `ctrl::added_tests::a_lost_completion_is_lost_and_a_command_not_sent_is_submit`,
   `ctrl::added_tests::no_command_is_sent_again_after_a_lost_completion`,
   `ctrl::added_tests::a_lost_completion_confirms_nothing`,
   `ctrl::added_tests::a_lost_completion_names_its_command_and_the_port_keeps_the_payload`,
   `ctrl::added_tests::start_dev_is_lost_when_the_command_sent_again_after_eintr_is_not_sent`,
   `ctrl::added_tests::end_user_recovery_is_lost_when_the_command_sent_again_after_eintr_is_not_sent`,
   `ctrl::added_tests::start_user_recovery_is_lost_when_a_command_after_eintr_is_not_sent`
   and
   `wait::added_tests::an_error_that_a_later_try_does_not_change_ends_the_wait_with_its_cause`.
9. The text for a node that did not appear has no device id before the path,
   which holds the id.
   Test: `wait::added_tests::a_missing_path_is_tried_through_the_whole_schedule`.
10. `wait_for_ublk_dev` calls a private `wait_for_path`, which holds upstream's
    loop and takes the path, the pauses and the limit as arguments. The pauses
    are in the constants `INTERVAL_MS` and `RETRY_TIMES`, with upstream's
    values; the limit is the caller's (item 97).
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
    file starts with lines that name its source and license. `ctrl.rs`,
    `ctrl/delete.rs` and `wait.rs` gain module docs. `io_buffer.rs` and
    `queue.rs` come with the next PR, which adds the device. `ctrl.rs` gains or
    extends comments on the port field, `build`,
    `with_port`, the size assertion, `encode`, `send`, `update_size`, `add_dev`
    and `get_dev_info`; `wait.rs` gains the doc comments of `WaitForDevError`.
    Two doc comments of `linux_cap.rs` say that dropping a capability is not a
    security boundary and that configuring the capabilities changes the calling
    thread only. The `use` and `mod` lines are those of the files as they are
    here, `rustfmt` lays out the changed code (one `prctl` call is on one
    line), `CTRL_PATH` and `open_ctrl_file` are visible in the crate for the
    probe, and the tests are in sibling files, by the test placement rule of
    this repository.
14. The builder has no `zero_copy` method (upstream's lines 164 to 172). The
    method only sets `UBLK_F_AUTO_BUF_REG`, and this crate has no server code
    for the buffers of that flag, so a device made with it could not do I/O. The
    carried test `ctrl::tests::user_recovery_toggles_recovery_and_reissue_flags`
    sets another flag bit, `UBLK_F_UPDATE_SIZE`, in the private field
    `ctrl_flags` in place of the call.
    Test: `ctrl::added_tests::every_switch_on_gives_the_user_recovery_flags_and_no_zero_copy_flag`.
15. A `timeout` of `start_user_recovery` that is too long for the clock to
    hold, such as `Duration::MAX`, is taken as 30 years. Upstream adds it to the
    time of the call, and that addition panics.
    Tests: `ctrl::added_tests::start_user_recovery_with_the_longest_timeout_retries_until_the_kernel_answers_0`
    and `ctrl::added_tests::start_user_recovery_with_the_longest_timeout_sends_the_command_and_does_not_panic`.
16. A completion result of `i32::MIN` is an error with the errno `i32::MAX`.
    Upstream negates the result with no check, and `i32::MIN` has no negation.
    Tests: `ctrl::added_tests::a_result_with_no_negation_is_a_refused_request`
    and `ctrl::added_tests::a_result_of_i32_min_is_an_error_of_the_call_and_no_panic`.
17. Upstream sends `del_dev`, `start_dev`, `end_user_recovery` and
    `start_user_recovery` again after an `EINTR` answer, by device number
    alone.

    This crate sends no `DEL_DEV`, only `DEL_DEV_ASYNC`, which does not wait
    for the number to be free (item 99). It is not sent again for an answer
    with an error. After a completion that was lost, or a call that was
    dropped, this process sends no more stop or delete for the number
    (item 119).
    Test: `ctrl::added_tests::del_dev_fails_with_the_errno_of_any_other_result`.

    The other three are sent again only when the read proves the device to be
    ours: its `ublksrv_flags` hold the owner tag of the handle and its server
    id is this process. Else they fail with `Lost`. A server id of -1 proves
    nothing: every device that was never started, or is stopped, reads it, and
    so does another device with the same tag. The id that the handle read before is no
    proof either: in recovery it is the old server's, which has ended. So in
    practice `START_DEV`, `END_USER_RECOVERY` and `START_USER_RECOVERY` are
    not sent again: the driver writes the server id only when they succeed.

    Two things stay open: another device can take the number between the read
    and the command, and another device of this process with the same tag
    counts as ours. All this about the driver is from its source;
    it was not run.
    Tests:
    `ctrl::added_tests::a_delete_is_sent_again_after_a_refusal_and_not_after_a_lost_answer`,
    `ctrl::added_tests::after_an_eintr_the_other_commands_are_not_sent_to_a_device_that_is_not_ours`,
    `ctrl::added_tests::after_an_eintr_no_command_is_sent_again_to_a_device_that_reads_minus_one`,
    `ctrl::added_tests::after_an_eintr_the_pid_that_was_read_is_no_proof`,
    `ctrl::added_tests::a_recovery_by_the_handle_renews_the_kept_server_id`
    and
    `ctrl::added_tests::a_delete_that_finds_no_device_gives_up_the_id_and_blocks_an_older_resize`.
18. An `add_dev` that the kernel refuses leaves the handle with the device
    info that it had. When the handle had added or recovered a device that it
    has not deleted, its id stays. Else the id is `u32::MAX`, which is no id.
    An id that only the builder set is cleared before anything is sent, and no
    way out of the call puts it back: not a command that was not sent, nor a
    check that fails before the send. After a lost or dropped `add_dev` the
    driver may have made a device that the handle does not name. Only a build
    sends `add_dev` (item 104), and a build that fails gives no handle back.
    Tests:
    `ctrl::added_tests::a_refused_add_dev_keeps_the_id_of_a_device_that_the_handle_made_or_recovered`,
    `ctrl::added_tests::a_first_add_dev_with_no_answer_gives_up_the_id_of_the_builder`,
    `ctrl::added_tests::an_add_dev_after_a_delete_sends_the_settings_and_nothing_that_the_kernel_wrote`,
    `ctrl::added_tests::add_dev_that_the_kernel_refuses_leaves_the_handle_without_a_device_id`,
    `ctrl::added_tests::an_add_dev_after_a_refused_one_picks_a_number` and
    `ctrl::added_tests::add_dev_that_is_not_sent_leaves_the_device_info`.
19. A handle with no device id sends no command for a device: `del_dev_async`,
    `start_dev`, `stop_dev`, `set_params`, `get_params`, `get_dev_info`,
    `start_user_recovery`, `end_user_recovery` and `update_size` fail with
    `CtrlError::NoDevice`.
    Test: `ctrl::added_tests::a_handle_without_a_device_id_sends_no_device_command`.
20. `update_size` fails with `CtrlError::NotStarted`, and sends nothing,
    unless a `start_dev` or `end_user_recovery` of the handle succeeded, and
    after it no `stop_dev` or `del_dev_async` of the handle succeeded and no
    `add_dev` of the handle completed. A handle with no device id fails with
    `CtrlError::NoDevice` before this check (item 19), as after an `add_dev`
    that the kernel refused. This check
    is at the call: a future that was made before `stop_dev` still sends its
    command. A delete is different (item 24).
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
    Tests:
    `linux_cap::added_tests::queries_of_the_calling_thread_agree_with_proc_thread_self_status`
    and
    `linux_cap::added_tests::a_set_value_that_is_no_64_bit_hex_number_is_an_error`.
22. The wait ends at the limit of the caller, not after a number of tries: the
    pauses are 5 of 10 ms, 10 of 100 ms, 10 of 500 ms and then 1000 ms each,
    and the last one is cut at the limit. No pause follows the last try.
    Test: `wait::added_tests::no_pause_follows_the_last_try`.
23. `start_user_recovery` sends no command at or after its deadline, but the
    first one, which it sends for every `timeout`, also `Duration::ZERO`. The
    pause after `EBUSY` ends at the deadline; upstream pauses 20 ms also past
    it, and then sends the command once more. An `EINTR` at or after the
    deadline fails with `CtrlError::Lost`; upstream sends the command again.
    So does a command, or the read after an `EINTR`, with no answer at the
    deadline (item 123).
    Tests: `ctrl::added_tests::start_user_recovery_ends_its_pause_at_the_deadline_and_sends_no_more`,
    `ctrl::added_tests::start_user_recovery_fails_with_ebusy_when_the_timeout_is_over`,
    `ctrl::added_tests::start_user_recovery_sends_nothing_after_eintr_at_the_deadline`
    `ctrl::added_tests::start_user_recovery_retries_eintr_with_no_pause_before_the_deadline`,
    `ctrl::added_tests::start_user_recovery_does_not_pause_after_ebusy_past_the_deadline`
    and `ctrl::added_tests::start_user_recovery_takes_a_refusal_after_eintr_at_the_deadline_as_the_outcome`.
24. A future of `update_size` that was made before a delete, and is first
    polled after `del_dev_async` sent its command, sends nothing and fails
    with `CtrlError::NoDevice`, also after a later `add_dev` of the handle.
    Each device of a handle has a flag, which `del_dev_async` sets before that
    command and which the future checks under the same lock that it holds
    while the port takes its command. A delete that was not sent, or that
    the kernel refused with an errno other than `ENODEV`, leaves the flag as it
    was. A delete that is dropped, or whose
    completion does not come back, leaves it set. Only the handle writes its
    device info: `dev_info` reads it. The handle keeps the number after a
    delete, to read it until the device is gone.
    Tests:
    `ctrl::added_tests::update_size_after_stop_dev_or_del_dev_sends_nothing`,
    `ctrl::added_tests::an_update_size_made_before_a_delete_sends_nothing_during_or_after_it`,
    `ctrl::added_tests::a_delete_that_the_kernel_did_not_act_on_lets_an_earlier_update_size_send`,
    `ctrl::added_tests::a_delete_that_may_have_happened_keeps_an_earlier_update_size_unsent`,
    `ctrl::added_tests::a_delete_waits_until_the_port_has_taken_a_resize`,
    `ctrl::added_tests::a_new_device_of_the_handle_can_be_resized_after_a_delete`,
    `ctrl::added_tests::a_delete_dropped_before_its_first_poll_changes_nothing`
    and
    `ctrl::added_tests::update_size_holds_the_delete_flag_while_the_port_takes_the_command`.
25. After a `Lost` the kernel may have acted. After an `add_dev` with a number
    that the caller did not name, nothing in this crate finds that device again. The way to
    find it belongs to the unit of work that adds the port on a real ring.
    After a `start_user_recovery` that ends in `Lost` on an `EINTR`, the
    recovery may or may not have begun.
    Tests: `ctrl::added_tests::a_lost_completion_confirms_nothing` and
    `ctrl::added_tests::start_user_recovery_sends_nothing_after_eintr_at_the_deadline`.
26. A control device that does not open is a `CtrlOpenError` with the path, the
    cause and the text "failed to open {path}". The function that opens takes
    the path, so that a test can open another file. Upstream's texts name a command
    of its server and `modprobe`, which this crate does not have.
    Tests: `ctrl::added_tests::a_missing_control_file_is_an_error_with_its_path_and_cause`
    and `ctrl::added_tests::a_control_file_without_read_or_write_permission_is_an_error`.
27. Upstream's `delete_dev`, which stops and deletes a device by its number in
    any process, is not here. `end_device` is in its place (items 108 and 120).
    A failed build keeps the part that it needs: a read, `DEL_DEV_ASYNC`, and
    reads until the device is gone. An answer with `ENODEV` is no error there;
    upstream returns it.
28. The builder's `max_io_buf_bytes` takes an `IoBufBytes`, a multiple of 4096
    from 4096 to 33,554,432 (`1 << UBLK_IO_BUF_BITS`); upstream takes any
    `u32`. The default is upstream's 256 KiB.
    Tests: `ctrl::added_tests::an_io_buffer_size_is_a_multiple_of_4096_from_4096_to_32_mib`
    and `ctrl::added_tests::the_default_io_buffer_size_is_upstreams_and_is_valid`.
29. Comes with the device.
30. Comes with the device.
31. Comes with the device.
32. Comes with the device.
33. Comes with the device.
34. Comes with the device.
35. Comes with the device.
36. Comes with the device.
37. Comes with the device.
38. Comes with the device.
39. Comes with the device.
40. Comes with the device.
41. Comes with the device.
42. Comes with the device.
43. Comes with the device.
44. Comes with the device.
45. Comes with the device.
46. Comes with the device.
47. Comes with the device.
48. Comes with the device.
49. Comes with the device.
50. Comes with the device.
51. Comes with the device.
52. Comes with the device.
53. Comes with the device.
54. Comes with the device.
55. Comes with the device.
56. Comes with the device.
57. Comes with the device.
58. Comes with the device.
59. Comes with the device.
60. Comes with the device.
61. Comes with the device.
62. Comes with the device.
63. Comes with the device.
64. Comes with the device.
65. Comes with the device.
66. Comes with the device.
67. Comes with the device.
68. Comes with the device.
69. Comes with the device.
70. Comes with the device.
71. Comes with the device.
72. Comes with the device.
73. Comes with the device.
74. Comes with the device.
75. Comes with the device.
76. Comes with the device.
77. Comes with the device.
78. The ring of the control commands is `CtrlRing`, a thread named
    `ublk-ctrl-ring` with a current-thread runtime that reads a channel.
    Upstream's thread is a worker of its storage utility crate, which also
    takes any entry, keeps a sparse table and registers buffers. Here the
    thread takes a `uring_cmd` and the end of one, and nothing else. It uses
    raw system calls (`src/uring.rs`), not the `io-uring` crate. Each command
    has a closure that gets its result. `CtrlRing::new` returns an error of the
    ring or of the runtime to its caller; upstream logs it on the thread. A
    command in flight is served after the last clone of the ring is dropped,
    and the thread ends after it.
79. An entry is submitted as soon as it is queued, not when the thread parks,
    so that the caller of each command learns what happened to it. An entry
    that the kernel did not take is taken back and its closure gets the error.
    A submit that an interrupt ends is tried again. When the state of the ring
    cannot be read or restored, the ring stops: the closures of the commands
    that the kernel may have are dropped without a call, so their memory is
    kept, and later commands are refused.
80. A kernel that can lose a completion when the completion ring is full (no
    `IORING_FEAT_NODROP`) is refused, and the completions that the kernel kept
    back are read with an enter.
81. A command can be ended, which upstream does not do: the ring queues an
    `IORING_OP_ASYNC_CANCEL` for a command that is in flight. The command
    still has its own completion, and its memory is kept until then. That the
    ublk driver ends a waiting `START_DEV` or `END_USER_RECOVERY` this way is
    not shown. A run with a device must show a `START_DEV` with no server on
    its queues that is cancelled and ends with an error, and then the same
    device number added again and served. The answer of the cancel is not
    read as the end of the command, and a completion ends only the command
    that it names.
82. The thread does not set `PR_SET_IO_FLUSHER`: upstream passes 0, which
    leaves the flag of a new thread as it is. The runtime watches the ring file
    itself, not a copy of its descriptor, and has only its I/O driver. No test:
    nothing is done. A run with a device does not show by itself that writes
    under memory pressure cannot block the server on its own device.
83. A cancel can lose the race, so a waiting `START_DEV` or
    `END_USER_RECOVERY` is over only when its own completion came. The handle
    keeps a command whose wait was dropped, and refuses a second one.
    `UVMUblkCtrl::end_waiting_command` asks for its end and waits up to a
    limit: it ended with no effect, or it ended well and the device is live,
    or the end is not known, and then `GET_DEV_INFO` asks the driver. The
    state in that answer is no proof that a server runs. When a queue fails while
    `start` or `resume` waits, the call does this. A device that `START_DEV`
    left live stays (`DevError::ServedAfterFailure`): end the
    process. Nothing was sent to stop or delete it.

    From the first failure that was told, by the handle or by one on the same
    server lock, `start`, `resume`, a build and a recovery on that lock send
    no further command, and the delete of a build that failed is
    `CtrlError::ServeFailureTold`, asked right before the send. Not covered: a
    failure told between the check and the send.
84. Comes with the device.
85. Comes with the device.
86. Comes with the device.
87. Comes with the device.
88. Comes with the device.
89. Comes with the device.
90. `CtrlRing::new` waits for the setup of its ring thread for at most
    the limit that its caller gives, and then is an error of kind `TimedOut` that
    says "not known". A thread that is set up later drops its ring and serves
    nothing. The ring is made before `start`, so this limit cannot share the
    deadline of `start` (item 86): the two waits can add up.
91. Comes with the device.
92. Comes with the device.
93. Comes with the device.
94. Comes with the device.
95. Comes with the device.
96. Comes with the device.
97. Every time limit is a value that the caller gives. There is no `Default`
    and no constant to fall back on. Upstream has fixed values or none.

    The device comes with the next PR. So do the rows below for
    `UVMUblkDev`, `UVMUblkDevBuilder`, `DevLimits` and `QueueThreads`.

    | Value | Given to | What it limits |
    | --- | --- | --- |
    | `CtrlRing::new(setup_limit)` | the control ring | the setup of its thread (item 90) |
    | `limit` | `end_device`, `end_device_after_stop`, `give_up_device` | the whole call, with the step of the caller before each stop (item 117) |
    | `limit` | `read_device` | the read |
    | `limit` | `UVMUblkDev::start`, `resume` | the whole call (item 101) |
    | `limit` | `UVMUblkDev::wait_stop_and_close` | the wait for the stop of another process (item 111) |
    | `CtrlLimits::command_end` | the control handle, `probe_control_device` | the wait for the end of a command whose caller stopped waiting (item 83), and the whole delete of a build that failed (item 99) |
    | `DevLimits::queue_setup` | the device builder | the setup of all queues together (item 86) |
    | `DevLimits::cdev_open` | the device builder | the tries to open the char device |
    | `QueueThreads::submit_limit` | the queue threads | the tries of a refused submit (item 87) |
    | `QueueThreads::end_limit` | the queue threads | the wait for blocking work at the end of a queue (item 88) |
    | `ServerLock::take(path, claim_dir, limit)` | the server lock | the tries to take the lock |
    | `ServerLock::set_flush_failed_hook(limit, _)` | the server lock | the wait for the hook before a flush error is committed (item 98) |
    | `wait_for_ublk_dev(dev_id, limit)` | the wait | the tries to open the block node |
    | `limit` | `UVMUblkDevBuilder::recover` | the whole call (item 123) |

    The pauses between two tries are fixed, as they are no limit: 1 ms for a
    submit, 20 ms for the lock, the delete and a busy recovery, 25 ms for the
    open of the char device, and the schedule of item 22. A limit does not end
    what the kernel does: item 88 and `EndNotKnown` say what is left. `recover`,
    `start`, `resume` and the calls that end a device each take a limit for the whole
    call.

    `start` returns `Started`: `user_recovery` is true when the device has both
    recovery flags. A device without them can never be recovered.
98. Comes with the device.
99. A delete is `DEL_DEV_ASYNC`. Upstream sends `DEL_DEV`, which waits in the
    kernel with no limit until the number is free. After an accepted
    `DEL_DEV_ASYNC` the number is read until the device is not there, within
    the limit of the call. A driver without the command is
    `CtrlError::NoAsyncDelete` and `EndDeviceError::NoAsyncDelete`, and the
    device is not deleted.

    Two roads send it: the calls that end a device from another process, after
    their own stop was answered (item 113), and a build whose char device does
    not open, for the device that it added (item 114). A build has one limit
    for its delete, `CtrlLimits::command_end`. It reads the owner tag first,
    asks the lock before the send, and says `DevError::OpenCdev` only when the
    device is gone. In each other case it is `DevError::CdevNotDeleted`, and
    the lock is marked when a step has no known end.

    Not covered: a limit ends the wait of this process and not the work of the
    kernel. The test of two devices uses a fake port: it shows that this crate
    holds no state that both share. No test runs a kernel.
100. When the caller names no device number, upstream and the driver take the
     lowest free one, so the number of a deleted device is the next one given
     out, and a delete that comes late meets another device. Here `add_dev`
     asks for a random number below 2^20 (`getrandom`). A number that is taken
     (`EEXIST`) is followed by another, 16 times at most, then
     `CtrlError::NoFreeDeviceNumber`. A number of the caller is asked for once,
     as before. That the driver takes a named number, answers `EEXIST` for a
     taken one and takes numbers below 2^20 is read in its source, not run.
     Tests: `ctrl::added_tests::a_picked_number_that_is_taken_is_followed_by_another`
     and `ctrl::added_tests::add_dev_gives_the_kernel_the_device_info_and_stores_what_the_kernel_wrote`.
101. Comes with the device.
102. Comes with the device.
103. A device is added only with an owner tag that is not 0, which upstream
    does not ask. `UVMUblkDevBuilder::build` is `DevError::NoOwnerTag` and
    `UVMUblkCtrl::add_dev` is `CtrlError::NoOwnerTag`, with no command sent and
    nothing counted on the lock. `UVMUblkCtrlBuilder::owner_tag` takes a
    `NonZeroU64`.
    Test: `ctrl::added_tests::a_handle_with_no_owner_tag_adds_no_device`.
104. `UVMUblkCtrl::add_dev` is not public, which it is in upstream. Only a
    build sends `ADD_DEV`: it counts the command on the server lock before it
    is sent. A caller of `add_dev` alone held no lock and could lose the
    answer, and the device could still come after someone read the number as
    free. This does not cover a caller that writes its own command and gives
    it to `CtrlPort::submit`, which is `unsafe`.
105. Comes with the device.
106. Comes with the device.
107. Comes with the device.
108. `end_device` ends a device from another process than its server. Upstream
     stops and deletes in the server. A server that is killed inside its own
     `STOP_DEV` with a write in flight is not reaped. The call sends
     `STOP_DEV`, waits until the server is gone, sends `STOP_DEV` again, reads
     the device and then sends `DEL_DEV_ASYNC`. The server is gone when the call can take the server
     lock, which it holds until it ends. A `STOP_DEV` that is answered then
     proves that no later stop waits for a request, also not the one inside the
     delete (`ublk_stop_dev`; read, not run). It matters because a delete holds
     a lock of the driver that every add and delete of the node takes.

     The answers are `Gone`, `OtherOwner` (item 126), `StoppedNotFreed`,
     `KillServer`, `Stuck` (item 113), `WaitsForRecovery` (item 116), `Busy` and
     `NotKnown`.
     When a stop waits, the server is killed and not the sender. The kill is
     asked for once: a killed server that is not reaped still holds its lock,
     so after the kill the caller reads each answer through
     `DeviceEnd::after_kill`, which turns `KillServer` into `NotKnown`.

     The write file is not opened and may be missing; its folder must be
     there. With no lock file the number is only read. No device there is
     `Gone`, and one of another owner `OtherOwner`: a server makes its lock file
     before it adds a device, so no server had come so far, and the file is
     looked for again after the read. A device of the owner is `NoServerLockFile`.

     Not covered: with no lock file, a server whose file was removed while it
     lives, and one of a target that never writes, which holds no lock. Each
     could add the device after the answer, and its device is not ended.

     Not covered: a process whose `STOP_DEV` waits may never exit, so its
     caller waits for the answer and not for the exit. No test runs a kernel.
109. One `end_device` at a time works on a volume, over all processes. It takes
     a `flock` on the claim file, a file in a folder that the caller names (item
     127), which is made when it is missing and stays. While a command of a call
     has no known end, its process keeps that lock until it has ended, also when
     the call was dropped. So no second stop, which could answer first, and no
     delete is sent beside a stop that waits. A free claim proves that the commands of an earlier holder
     have ended: a process closes its files after its ring is done
     (`do_exit`; read, not run).

     A delete is noted in the file before it is sent, and as accepted after its
     answer. Neither is sent again; the number is then only read. The note is
     for one number, one owner tag and one boot, and a server that adds the
     number again takes it out.

     The delete of a device that was added and never started takes the same
     claim before its first read and keeps it under the same rule. A claim that
     is not got within its limit marks the lock, and nothing is sent.

     Not covered: a sender that is killed between its send and its answer
     leaves a delete that may not have been sent; while the device stands each
     later call is `NotKnown`. A note that a server could not take out has the
     same effect.
110. Comes with the device.
111. Comes with the device.
112. Left out: no program reads an answer of `end_device` as a line.
113. A delete is sent only when two things hold: a `STOP_DEV` of the same call
     was answered with the server shown gone, and `GET_DEV_INFO` just before
     the delete says dead. No option skips this. On a real driver a delete of a
     device whose stop hung did not answer, its sender could not be killed, and
     every later add on the machine hung too; before that delete a new device
     on another number worked. Upstream sends its delete with no such check.
     The older roads of this crate never reached a delete on a hung device only
     because the kernel makes a second `STOP_DEV` wait too; the code holds the
     rule itself now.

     A `STOP_DEV` with no answer by the limit, or whose answer was lost, is
     `Stuck`, with the number of the device. The caller keeps that number and
     the volume out of use. `kill_server` asks for one kill of the server;
     without it nothing is left to kill. While the process that sent the stop
     is there, each later call, also after a restart of the caller, is `Stuck`
     with nothing sent: one stop in all. A call sends a stop of its own when
     that process has ended, as its stop has then ended too. If that stop has no
     answer, it is `Stuck` again.

     Not covered: a caller of `CtrlPort::submit` builds its own commands.
114. Comes with the device.
115. Left out: no program asks for the names of the crate's files.
116. `end_device` does not end a device that waits for a recovery. The driver
     keeps the writes that no server answered for the next server, and a stop
     fails them (`ublk_force_abort_dev`; read, not run). The answer is
     `WaitsForRecovery`, with the number of the device, no stop and no delete.
     The read just before each stop decides. The device waits when:

     - It reads quiesced.
     - It reads as failing its requests (`UBLK_S_DEV_FAIL_IO`). None is held
       then, but a server can still recover it. A state that this crate does
       not know counts the same.
     - It reads live, has recovery, and its server is shown gone. The driver
       sees the end of a server later than its lock is free.

     So the server of a device with recovery exits after the stop from outside,
     not before it. One that was killed for a told failure leaves a device that
     waits.

     Only `give_up_device` ends such a device. It has the arguments and the
     answers of `end_device`, and skips no other rule. It is for an explicit end
     of the volume: its removal, or a decided return to an earlier saved state.
     If the device has served, the caller first notes that the volume was never
     sealed; the crate asks for no note. A device that never served needs none.
     No sweep, cleanup or restart calls it. Upstream has no such rule.

     `end_device` takes the process id of the server that the caller knows, or
     `None`. A device with recovery that reads live with another server is
     `WaitsForRecovery` too: a new server can hold the lock before the driver has
     seen the end of the old one. The driver sets that id at the start and at the
     end of a recovery. With no recovery it is not compared: nothing can take
     such a device over.

     The caller of either function does not hold the server lock. A holder that
     is no server is taken for one: a live device is stopped, `give_up_device`
     stops a waiting one too, and the answer is `KillServer`. A holder of a
     plain `flock`, which has no mark in the file, reads as a server that told a
     failure, and nothing is sent.

     `Gone` does not say that every write reached the file. A dead device reads
     the same after a server that ended too soon. Only the server knows: it
     drained and synced, `wait_stop_and_close` gave a good end of each queue,
     and it exited well.

     Not covered: a server that ends between the read and the stop; the writes
     in flight when a server is killed because a stop waits; and, for a caller
     that gives no process id, a new server that holds the lock while the device
     of the old one still reads live.
117. The calls that end a device take a step of the caller, `before_stop`, and
     run it right before each `STOP_DEV`, after every check. There the caller
     writes and syncs a note that a stop was sent. If it fails, no stop and no
     delete is sent and the answer is `EndDeviceError::BeforeStop`, which goes
     over the pipe as the others do. If it takes longer than the limit, nothing
     is sent either.

     A caller that finds its note after a restart, in the same boot, calls
     `end_device_after_stop`. While the device is not dead, that stop can be at
     work: a second one would never end, nor would its process. The call sends no
     stop and no delete, reads until the limit, and is `Stuck`. When the device
     is dead it goes on as `end_device`. A device that waits for a recovery is no
     exception.

     `Stuck` is the one answer after which a stop may be out, also when the lock
     of the server cannot be checked. At each other answer and each error the
     call sent no stop, or each that it sent was answered, and the caller takes
     out the note of that call. With no answer from the process the note stays.
     A note from before the call goes out only at `Gone` and `StoppedNotFreed`, and at
     `OtherOwner` under its condition (item 126).

     Upstream has none of this. Not covered: a process that ends between the note
     and the stop. Its note names a stop that was never sent, and a device that
     is not dead then stands until the machine restarts. A server that ends while
     the step runs is not seen before the stop.
118. `read_device` gives the state, the owner tag and the size of the disk
     together, and changes nothing. The size comes from
     `/sys/class/block/ublkbN/size`; the disk is not opened, which can wait
     behind a stop. A size that is not read is `DiskSize::NotRead`, not 0. No call
     decides by the size: a stop that hangs on a device with recovery waits for
     the open requests before the size gets 0 (`ublk_force_abort_dev`; read, not
     run). Upstream has no such call.
119. A process counts the device numbers that it serves: from before the first
     command of a recovery, and from the answer to `ADD_DEV` in a build, until
     the last share of the char device is closed. While a number is served, a
     `STOP_DEV` or a delete of this process for it is refused with nothing
     sent, on every road and from every thread: `CtrlError::ServedHere`, and
     `EndDeviceError::ServedHere` before the control device is opened. The
     other way round, a number for which this process sent a stop or a delete
     with no known end is not served: `DevError::EndsHere`. Such a command also
     keeps this process from sending another one for the number
     (`CtrlError::EndNotKnown`). Upstream has no such check.

     Not covered: a caller of `CtrlPort::submit` builds its own commands. The
     count is of one process; another one is kept off by the files of item 109.
     The time between the answer to `ADD_DEV` and the count is inside `build`,
     whose handle no one else has.
     Test:
     `ctrl::added_tests::nothing_that_ends_a_device_is_sent_beside_a_stop_with_no_known_end`.
120. Comes with the device.
121. `CtrlLimits::delete_wait` is gone. It was public and had no effect: no
     call read it. `CtrlLimits::new` takes `command_end` alone, and each call
     that ends a device takes its limit.
122. Comes with the device.
123. Comes with the device.
124. A `STOP_DEV` goes out only to a number that a fresh read shows as ours, and
     never while an earlier `STOP_DEV` has no answer. Upstream has no such rule.

     - The first stop of a call may go to a live device, also when its server is
       gone, and with `give_up_device` to one that waits for a recovery.
     - A stop that was refused has an answer. A later call may send it again,
       also to a live device or to one that waits.
     - A call that stopped the device while the server lived sends a second stop
       when the server is gone. It sends it only when the device reads dead. In
       any other state the call is `NotKnown`, with no stop and no delete after
       it. This holds for each of the three calls.

     The crate keeps no note of a stop. While the process that sent one is there,
     its claim keeps a later call from sending another. For the time after that
     the guard is the note that the caller writes in `before_stop` (item 117).
     The caller is the process that calls these functions.

     Not covered: a caller that keeps no note, or calls `end_device` in spite of
     one. No test runs a kernel.
125. The number, the path and the major and minor number do not name a device.
     Seen on a real driver in a guest, with one kernel and in one run that was
     not of this crate's tests: four devices, made one after another under the
     same number, had the same path and the same major and minor number, and
     each had a new `diskseq`.

     These checks tell a device by its owner tag:

     - `recover`, before it changes the device and again when the char device is
       open, and `resume` (item 96).
     - Each read of the calls that end a device, so each one before a stop or a
       delete. The note of a delete has the number, the tag and the boot.
     - The delete of a build that failed.
     - The read before a command is sent again after an `EINTR`, which also
       compares the process id of the server.

     `start` compares no tag: it uses the device that its handle added and whose
     char device it holds open. `read_device` gives the tag and compares nothing.

     Three places know a disk by its number alone and could use a `diskseq`:
     `wait_for_ublk_dev`, which opens the block node; `block_device_numbers`,
     whose answer is the same for the next device under the number; and the size
     that `read_device` reads beside the tag. It is not used today:

     - No reply of the control device has it: the device info has no such field.
       It comes from the block device, and a device that was not started or is
       dead has no disk to ask (`ublk_ctrl_start_dev` makes the disk and
       `ublk_stop_dev` takes it away; read, not run).
     - A command to the driver names a device by its number only, so a `diskseq`
       would guard no stop and no delete.
     - Nobody has noted a `diskseq` to compare with. A caller that opens the disk
       can note it.
126. A number that a device of another owner has is
     `DeviceEnd::OtherOwner { dev_id, owner_tag }`, with the tag that the read
     gave, and not `Gone`. It is the answer of each of the three calls, whichever
     read shows the tag first: with no lock file, before a stop, before the
     delete, and while the call waits for its own delete to show. No stop and no
     delete is sent after that read, and the crate's note of its own delete is taken out. No
     device at the number, and a command that is answered `ENODEV`, stay `Gone`;
     the tag 0 stays `EndDeviceError::NoOwnerTag`. As with `Gone`, the answer
     comes only when the server of the volume is gone; before that it is
     `KillServer`. `after_kill` leaves it as it is. Upstream has no such call.

     The caller does not take it for `Gone` before it has looked: the number and
     the tag of the call must be those that the device was added with. If one is
     wrong, the answer says nothing of the caller's device, and the caller's
     notes stay. If both are right, that device is over, with each stop and
     delete of it, and the notes go out as at `Gone`. The driver gives a number
     to a new device only when the last holder of the old one is gone, and a
     command that runs is such a holder (`ublk_get_device_from_id`,
     `ublk_cdev_rel`; read, not run). The number itself is not free.

     Not covered: a device that takes the number between the read and the
     command after it. The crate cannot tell a wrong tag of the caller from
     another owner. No test runs a kernel.
127. The claim file is in `claim_dir`, a folder that the caller names, and no
     more beside the write file. On a full disk `STOP_DEV` was answered, the
     note before the delete failed, and the device stayed. On a file system that
     copies on write even an overwrite can fail. The folder is one in memory, on
     a node one under `/run`. Upstream has no such file.

     This breaks callers: `ServerLock::take`, `end_device`,
     `end_device_after_stop` and `give_up_device` take
     `claim_dir: &Path` after the write file. Claim files that lie beside write
     files are not read, moved or removed. A server that an earlier version of
     this crate started recorded no claim file, so its device is not ended by
     this one.

     - The folder must be there, belong to the effective user and be writable by
       no other, else `ServerLockError::ClaimDir` or `EndDeviceError::ClaimDir`,
       before a file is made and before anything is sent. It is never made, and
       no other one is used. That it is in memory, who may write its parents and
       access lists are not looked at.
     - The name is the SHA-256 of the canonical path of the write file, so it
       has one length and two write files have two names.
     - `ServerLock::take` makes the file and the room for every note in it. In a
       folder that is full later, a stop and a delete still end.
     - `ServerLock::take` writes the place of the file into the lock file, under
       its `flock`, as one line at its end with the boot, and only when the last
       whole line names another place or boot. A call with another folder, or
       another path of the write file, is `EndDeviceError::ClaimElsewhere` with
       nothing sent and nothing made there: while the server lives, after it is
       gone and beside another call.
     - A server may record another place in the same boot only when it holds the
       earlier claim file and that has no note, else
       `ServerLockError::ClaimElsewhere`. It holds that file until the line is
       written, and an end call reads the line again once it holds its claim. So
       no two calls work on a volume with two claims.
     - With a line of this boot the file was made, and nobody makes it again: a
       call with a command out can hold the one that was removed, and a new one
       would be a second claim. A take and an end call are `ClaimMissing` of
       `ServerLockError` and `EndDeviceError`, with nothing sent, until the
       machine has restarted. So the folder must stay when a service or a
       container ends. `ServerLock::take` makes the file only with no line of
       this boot, or at a move to another folder, with the earlier claim held;
       and it writes the line after the file, so a server that ends in between
       leaves no line of a file that is not there. No end call makes the file.
     - With no line of this boot an end call only reads the number. When there
       is no file either it has no claim, so two of them can read at a time. The
       one may then hold the lock of the server for a moment, and the other
       takes it for a server until it is let go. If a server writes its line
       during the read, the call goes on only with the claim of that server.
       A device of the owner is `EndDeviceError::NoClaimRecord`. As with no lock
       file, whoever has reaped every server takes the lock in a process that
       ends, and calls again; an empty lock file is no longer enough.

     The lock file stays beside the write file. It is made and written only in
     `ServerLock::take`, before a device is added or recovered. No end call and
     no later step of a server writes it. The first take of a boot adds a line
     and so needs free space: on a full disk it can be `ServerLockError::Record`.
     A take that follows with the same folder writes nothing.

     Not covered: a lock file that someone removes in use, and a claim file that
     someone other than this crate puts in the place of the one that was there.
128. The clock is read once more between the note of a delete and its send.
     The note is a write, and one that lasts past the limit was followed by the
     delete. Now nothing is sent then, the note is taken out, and the call is
     `NotKnown`; a later call can send the delete. Every other command of an end
     call, and each command under the limit of `recover`, `resume` and the
     removal of a device that a build did not start, already had such a look
     right before it.
129. A call that ends lets go of its claim and of the server lock itself. The
     close of the file did it before, and that has no effect while a child that
     was forked and has not run its `exec` keeps a copy of the descriptor: the
     next call could be `Busy`, or the next server refused, with nobody at work.
     `ServerLock::take` lets go in the same way when it fails. Only the locks of
     its own open file end. What is kept on purpose stays: the lock of a server,
     and both locks of a call with a command that has no known end.

     Not covered: a child made by `fork` that drops such a value itself ends the
     lock of its parent, whose open file it shares.
130. `UVMUblkCtrlBuilder::build_at` opens the control device at a path that the
     caller names. It takes only the character device with the numbers of the
     control device: the major number 10 of the misc devices, and the minor
     number that the kernel lists for `ublk-control` in `/proc/misc`. The file
     is first named with `O_PATH` and `O_NOFOLLOW`, which opens nothing for I/O,
     then looked at, and then that same file is opened. So a wrong device does
     not act on an open, and a path that changes in between is not followed.
     Each refusal is an arm of `CtrlPathError`: `Symlink`, `NotCharDevice`,
     `OtherDevice` and `NoControlDevice`. `Open` and `List` are calls that
     failed. Links in the folders of the path are followed.

     `build` is `build_at` with `/dev/ublk-control`. Its signature is as before,
     and so is its error for a device that is missing or not allowed. New: a
     file there that is not the control device, or a `/proc/misc` that is not
     read, is a `CtrlOpenError` whose source is the `CtrlPathError`.
     `end_device`, the reads of a device and the probe open that path as before,
     with no look at what it is.

     No test opens the real control device.

## Known behaviour, as upstream

1. `start_dev` and `end_user_recovery` send `std::process::id()`, the id of
   the process as the process sees it. A driver that compares this number,
   unchanged, with the id that it stored when the process opened the character
   device refuses the command unless the caller is in the PID namespace of the
   host.
   Tests: `ctrl::added_tests::start_dev_sends_the_process_id_and_retries_on_eintr`
   and `ctrl::added_tests::end_user_recovery_sends_the_process_id_and_retries_on_eintr`.
2. `start_dev`, `end_user_recovery` and `start_user_recovery` are sent again
   after an `EINTR` answer, with no pause, only when a read of the device
   proves that it is ours; a delete is not sent again (item 17 above). The
   first two have no limit. `start_user_recovery` stops at its deadline,
   which upstream does not (item 23 above).
   Tests: `ctrl::added_tests::start_dev_sends_the_process_id_and_retries_on_eintr`,
   `ctrl::added_tests::end_user_recovery_sends_the_process_id_and_retries_on_eintr`
   and `ctrl::added_tests::start_user_recovery_retries_eintr_with_no_pause_before_the_deadline`.
3. Comes with the device.

## The driver while no server runs

This part is read in the source of the ublk driver; it is not run. It is for a
caller that makes a device with both recovery flags (`UBLK_F_USER_RECOVERY`
and `UBLK_F_USER_RECOVERY_REISSUE`), the only kind that `recover` accepts,
when the server of that device exits or is killed.

- The driver keeps the device. Its state becomes quiesced, and the block node
  and its size stay as they are.
- A request that the server held is queued again, and so is each new request.
  The driver sets no time limit on them. A read, a write, a flush, and a close
  that must write first, wait until a server has finished `recover` and
  `resume`, or until the device is stopped or deleted, which ends the waiting
  requests with an error.
- A caller that must not wait without limit sets its own limit: on a flush of
  the device, and on the release of whatever holds the block node open.

## Not ported

What is left out of upstream's crate is listed with the device.

## Dependencies and new files

The dependencies differ from those of upstream's crate,
`storage/ublk/Cargo.toml`: `thiserror` is here in place of `anyhow`, for the
typed errors; `nix` has the features `mman`, for the descriptors of a queue,
and `process`, for `getpid`, where upstream names five features; `tokio` is a
dependency of the library with the features `sync`, for the completion of a
command in flight, `rt`, for the tasks of the slots, `net`, for the wait on the ring file,
and `time`, for the pauses
of `start_user_recovery` and of the open of the char device, and of the tests
with the features `macros`, `rt`, `sync` and `test-util`, where upstream has it
with the feature `full`; `libc`, `tracing` and `tempfile` are upstream's crates
at the version of this workspace; `pplx-space-ublk-uapi` is in place of
upstream's `ublk-sys`; `pplx-space-test-env` is not upstream's, it is for the
three tests that need a user that is not root. `sha2` makes the name of a claim file
and is not upstream's here. This crate uses no other dependency of upstream.

`src/lib.rs`, `src/claim.rs`, `src/claim_place.rs`, `src/end_device.rs`, `src/end_device/answer.rs`, `src/end_device/reading.rs`, `src/in_flight.rs`, `src/ctrl/control_file.rs`, `src/ctrl/io_buf.rs`,
`src/ctrl/port.rs`, `src/ctrl/ring_port.rs`, `src/ctrl/scripted_port.rs`,
`src/uring.rs`, `src/served.rs`, `src/server_lock.rs`,
`src/failure.rs`, the four files named `added_tests.rs`,
`tests/capability.rs` are not from upstream. The drop of a capability of 32 or
more, which is in the second word of each set, is tested in
`tests/capability.rs` with `CAP_WAKE_ALARM` (35).

The capability tests of `tests/capability.rs` are the seven cases of the one
test `capability` of a binary without the libtest harness, because the suite
check of this repository takes a whole privileged binary only without that
harness. The binary prints one line for each case that fails, with its name,
and one line with the counts of cases run, passed and failed.

The doc comments of `src/ublk_caps.rs` are carried unchanged from upstream.
Three of them (lines 7, 25 and 33) name `UVMUblkCtrl::get_features`. That
method is in `src/ctrl.rs`.
