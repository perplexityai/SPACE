# pplx-space-disk-serve

Parts of the process that serves a sandbox disk as a ublk device. It names no
store and no backend. Nothing calls it yet.

## The volume

`Volume` is what the process needs from the volume under the device: its size,
read, write, sync and `took_write`. It has no discard.
Nothing implements it yet.

The size is a `VolumeSize`, taken from the record of the volume and not from the
length of a file. Zero and a size that is not whole sectors of 512 bytes are
refused when the value is made, so before any device. The block target of the
transport asks for more: it serves only a whole number of blocks of 4096 bytes.

## The end of a queue

`ServingDevice::start` and `ServingDevice::resume` start the queues of a device
and hold it. A drop of what holds it, or of a `stop` that was never polled,
ends the process: nobody would watch its queues. The first
failure or end of one of its queues that nobody asked for ends the process with
`DEVICE_STANDS_EXIT_CODE`. So does a drop of `start` or `resume` before its
end, once polled: workers can run by then with nobody to watch them. So does a
drop of `stop` before its end, once polled: the caller could end with success
while the device stands. A `start` or `resume` with no end 1 s after its limit
ends the process too, also one that blocks its thread, as in a log of the
transport. A queue can fail and run on, as after a panic of the target, so
failures are watched beside the ends: subscribed to before the queues start,
looked at once they have, and waited for while `end_process_on_first_queue_end`
runs. It calls no delete of the device: a delete waits for every queue and can
wait for ever.

`DEVICE_STANDS_EXIT_CODE` is 75. It says that the process ended while the device
still stands, and nothing else. For the one who sees it: the device still stands:
recover it; never add a second device while the old one holds its number. A
device that was added and never started reads dead and recovery refuses it:
delete it, see it gone, then add.

The process ends with `_exit`. `std::process::exit` runs exit handlers and
flushes of the C library first, which can wait for a lock that a stuck thread
holds, and `abort` gives a signal and no code of its own. No test of this crate
runs a ublk device. The tests drive the real adapter of the transport, or a
stand-in for it, and the kernel and the queue workers are stand-ins: nothing is
shown about a real ublk device.

From before the queues start, any panic in the process ends it in the same way
and with the same code, also a panic that would be caught. The block target of
the transport catches its own panics: it then answers that request and the later
ones with an error, and no queue ends. The panic hook runs before anything is
unwound, so no destructor runs. `start` and `resume` set the panic hook of the
process, so the program must not set another one after them. `stop`
leaves the hook: the device still stands during the stop. The hook also stays
after the device is deleted, so a later panic gives 75 too.

Some ends do not reach the hook and give no code: a stack overflow, a panic
message whose own formatting panics (the process aborts), and `resume_unwind`,
which runs no hook. The standard library makes the message of a panic before it
runs the hook, so a message that is never made ends nothing.

`start`, `resume`, `stop`, `check_witness` and
`end_process_if_device_stands` do not return once the process is ending, also
while the line that says why is still being written.

To stop the device, call `stop`. It looks at the queues once more and waits
for another process to stop the device; the serving process stops and deletes
nothing. The stop is clean only when every queue ended with no slot lost
and no panic, and no queue has told a failure, also one told while the ends were
taken. Anything else ends the process with 75. `stop` also does not return when
a panic or another failure has already begun to end the process by the time the
wait is over. A queue that ends between that look and the stop is not told
apart from the ends that the stop causes.

`stop` has `STOP_LIMIT`, 30 s, for the first look at the queues, the stop and
the end of the queues. It has one deadline, set before that look, which can
block: the transport logs a queue that ended with an error as it is looked at.
An end of the wait at or after it is not a stop: the process ends with 75 and
`stop` does not return, also while the line about the limit is still being
written. A thread watches the time, so a wait that blocks its caller is ended
too: only an end of the wait before the deadline calls the thread off. A dropped `stop` does not wait for that: see
above.

For the errors of the transport the rule is to fail closed: once an add may have
reached the kernel, and on any recovery, an error means that the device still
stands. `end_process_if_device_stands` is the one place that says so. It takes
the call and its error and ends the process with 75 for every one, also for one
that the transport adds later, except a `build` whose device node did not open
(`OpenCdev`: the added device is deleted) or that had no target.

`start`, `resume` and `stop` end the process on every error of theirs. Whoever
builds or recovers a device has to call it. For that caller:
`NothingToRecover` says that a dead device stands; delete it.

The constructor of the control ring of the transport, `CtrlRing::new`, takes a
limit for its setup, which whoever makes the ring chooses.

## The witness check

`check_witness` runs `fdatasync` on the data file and then on the index file, to
hear of data that was lost.

The files must be the caller's own opens, not duplicates of the writer's, and
made before any error that they are to hear. The kernel keeps, for each open
file, which errors it has been told of. A file opened after a sync of the writer
returned the error does not hear it.

A limit of zero, or one that runs out before the files are duplicated or the
thread is started, answers `CouldNotRun`. Its error is that of the last try of
the step that ran out of time, or `TimedOut` if that step had no try. After `start` or
`resume` has set the panic hook, a panic of the thread of the syncs ends the
process with 75 and does not answer `Failed`.

Call it once per unclean end: it syncs duplicates of the given files, which
share that record with them. Anything but `WitnessVerdict::Ok` means that the
volume has failed.

It has one deadline for the whole call. With no end of the syncs by then the
answer is `NotKnown`, also for syncs that succeed later and are read before the
caller gave up: the time they ended counts. The error of a sync that is read by
then is `Failed`, also when it came after the deadline; once the caller has stopped
waiting, the answer is `NotKnown` and a later error is not heard. A try to
start the check is made only when time is left, which the thread can be paused
after, and the thread of the syncs looks at
the time before each sync. It can be paused between that look and the sync, so
a sync can still begin after the deadline, also after `check_witness` has
returned `NotKnown`, and use up an error. Such a sync never gives `Ok`. Where a file could not be
duplicated or the thread not started, the answer is `CouldNotRun` with the
error: nothing was asked of the disk. The check logs nothing, so the caller
does, off any path that has a limit. A sync with no end keeps its thread and its
files for as long as the process lives.

No test runs it on a failing disk. A real `fdatasync` that fails is tested with
the null device, which takes no sync; a sync with no end is a stand-in.
