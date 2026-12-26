# pplx-space-disk-supervisor

The supervisor of the ublk-mgr programs of volumes. One ublk-mgr program
serves one volume as a block device. A service holds the supervisor in its
own process as a library.

## What it does

- `Supervisor::open` reads every record under the volumes root and reports
  what is there. It only reads: it starts, stops and kills no program.
- `start` removes the directory of a volume whose record is of another boot,
  when the host says that no program of the volume runs. A record that is
  not at rest or names a layer with no key keeps it, and so does a regular
  file that the record does not name, other than `server.json`,
  `server.json.pending` and `server.lock` at the top of the directory. So does
  anything that is mounted in the tree. A symlink keeps nothing: it is removed
  as itself and not followed. The record goes after every other file. A
  directory of this boot, one with a record that cannot be read and one with
  no record stay. Only after that do `serve` and `local_layers` answer;
  before, they are `NotStarted`. It is also the one place that starts works in
  the background. There is none yet.
- `local_layers` answers the sealed layers of a volume that have a file on
  this host, from a record of this boot only. It is the one source from which
  a caller may start an upload or a commit of a layer.
- `serve` writes the volume's record, asks the host to start the program,
  waits until the program says that it serves, opens the device, and answers
  it. A device that cannot be opened fails the start. So does one whose ID has
  other numbers after the open, or whose program no longer says our ID and tag;
  `ThreadSync` also refuses what is not a block device with the endpoint's
  numbers. A volume whose record is failed is refused with its reason. A
  serve repeated while the record still starts, after its program is gone,
  ends the old device first.
- `rest` puts a volume at rest, so that it can be served again in this boot.
  The caller has sealed the write file and unbound the device. The device is
  synced, the program is asked to come to rest, and only when both ended well
  and no flush failed up to then the record gets the mark. A write file that
  holds writes changes nothing.
  `stop` never writes the mark. The caller writes a seal's change to the
  record before it calls `rest`.
- A serve of a record at rest takes its place, after the host said that the
  program is gone and the old device was ended. The device ID stays, the tag
  is new, and the old write file and the layer files that the new record does
  not name are removed. The record refuses a list that lacks a layer with no
  key, or that turns two of its layers round: the record and its files stay.
  A record that stops and is not at rest refuses every other serve.
- A start that fails before its endpoint was answered ends the device and
  puts the record at rest, when the program was killed and the device is gone.
  The `StartFailed` then says `at_rest`: the same spec is refused as
  `Why::Ended`, and the next attach gives a new write file. A serve of another
  spec before the mark is refused as `Why::RestPending`: ask again.
- `sync_device` syncs the device of a served volume and waits for it up to the
  caller's limit: done, not in time, or failed. A failed sync moves the record
  to failed, with the reason of a failed flush, before any caller has its
  answer; later calls answer failed and ask no device, also after a new
  `open`. `fail_flush` does the same when the program says that a flush
  failed. A call is done only after a sync that began after it: calls
  during a sync wait for one more, which they share.
- `state` says how far a volume is, and `changes` counts the changes.
- `stop` moves the record to the stopping phase, gives up the open device,
  ends the program and then ends the device. It waits for no sync.
- `stop` and `forget` first write into the record the failure of a flush that
  it does not say yet. When that fails they are an error and do nothing more.
  A `forget` that finds such a flush removes nothing and is an error, also
  when the device is already ended; the next `forget` removes the record. A
  caller reads `Error::Refused` with `Why::JustFailed` as "ask again": the
  same call, repeated, goes on.
- `forget` takes only `ForgetMode::VolumeDeleted`. Nothing forgets a volume
  that lives on yet: its record can be the only pointer to its writes. The
  mode is the caller's word that the volume was deleted: the supervisor cannot
  check it.
- `forget` takes a stopped volume whose program is gone: it gives up the open
  device, ends the device, and then removes the record and no other file.
- The end of a device compares the owner tag first. A verb waits up to
  `device_limit` for it, with no lock of the volume held. With no answer a
  stop says so and a forget keeps the record and the ID. Another tag is an
  error; a volume that failed as not ours keeps its device and ID.
- `volumes` and `volumes_of` read the records.
- A device ID is free only when a read shows that no record names it. A
  `serve` or a `forget` that fails can leave its change of the record in
  place. The record is then read again, and the ID stays held if the record is
  there or if the read fails. A `forget` frees the ID only after the device
  was ended or was not there.
- `close` ends the supervisor. First it writes into each volume's record,
  once, the failure of a flush that the record does not say yet, and it waits
  for no volume's lock for that. It answers `Ok` when every such failure
  is in its record and writing has ended; then another process can take the
  volumes over. Otherwise it is a `CloseError` that names each volume whose
  record may not say a failed flush, and each gets one ERROR line and one
  count of `disk.supervisor.flush_failure.unrecorded`. It waits at most
  `close_limit` in all, which has no default. When a write does not end in
  that time the error says that writes can still happen, and no other process
  may take over. A repeat looks again. A sync that waits behind another one
  starts no flush once the close has begun; its call is `Closed`.

A flush, and the last close, of a block device whose program stopped can wait
without limit. So each sync runs on a thread of its own, the device is closed
on one, and no verb, lock or `close` waits for either. A sync that is stuck
keeps the device open until it returns, also after a stop. `close` does not
give up the open devices: they are closed when the supervisor is dropped.

The caller fills four traits: `Host` starts and ends a program, `Devices`
names and ends a block device, `OwnerTags` gives the tag of a new device, and
`DeviceSync` opens and syncs a device (`ThreadSync` does that for a device's
node). The `control` module holds the protocol between the caller and a
program, for both sides. A program takes three requests:

- `health`: how it is.
- `stop`: end the serving.
- `rest`: take no further write, unless the write file holds writes since
  the last seal. `rest` sends it.

A caller that writes a layer's file never gives a file name of the volume
to other bytes: the record refuses only names of the record that it
replaces.

`fail_flush` notes the failure in memory before it reads or waits, so no sync
is done after it, also when the call is an error.

Every path and every limit comes from the `Config`. `Duration::MAX` as a
limit means no limit.

## Not proven here

- The device ID of a record that cannot be read is not known. The
  supervisor can give that ID to another volume.
- No byte goes through a device in a test of this crate, and no real ublk
  device was synced: the test fills stand for it, and `ThreadSync` was run on
  a plain file and on `/dev/null` only. It was never given a block device: the
  compare of its numbers was run on made-up values.
- A failed flush that is not written into the record before the supervisor
  ends is lost: the next `open` takes the volume as serving, and a sync on its
  new descriptor may answer done. The `close` names such a volume and mends
  nothing. Only the program's own word at the next `open` could show it, and
  nothing asks for that yet.
- A failed sync that finds no record, after a `forget`, is only logged and
  counted. The write file can still be there.
- `close` does not wait for a sync that runs.
- What a guest sees when its volume fails, and while a flush waits, is not
  shown.
- A sync error that comes between the end of one supervisor and the open of
  the next is not known to show on the new descriptor.
- A program that ends is not noticed. A sync of its volume is then not in
  time.
- No real device was ended: no fill here shows that a delete does not wait
  for the last close. A fill that blocks its thread is not bounded.
- While another's device has a record's ID, that record is forgotten only if
  it failed as not ours. The ID is then held until the next `open`.
- A start that fails and cannot kill its program or end its device leaves the
  record not at rest, and no later serve of the volume takes its place.
- A supervisor and a program that both end after the program came to rest and
  before the record has the mark leave the record not at rest, and no later
  serve of the volume takes its place.
- A thread of a sync or of a close that never returns stays until the process
  ends.
- No real disk failed. A test makes a failed directory sync at the
  supervisor's own step for a change of a record, not inside the record
  crate's sync.
- The stand-in for the program makes no block device.
- No real program came to rest: the stand-in does. A write that a holder of
  the device makes between the sync and the program's answer is not kept out
  here; the caller's unbind before `rest` is what does that.
- The start keeps a tree of another boot whose record names another volume,
  lists it and logs an error.
- The start keeps a tree of another boot, and lists it, when its record is
  not at rest or names a layer with no key, or when it holds a regular file
  that its record does not name, other than the three record files at its top:
  each can be the only copy of data. Symlinks are removed. Nothing gives that
  disk space back yet. A file of a replaced record that could not be removed, or
  any file that a program left, keeps its tree in this way.
- `Host`, `Devices` and `OwnerTags` have only test fills here. So no real
  host is asked whether a program runs before a directory is removed.
- The disk space of a directory with no record is not given back: the start
  counts it and leaves it. A forgotten volume leaves such a directory, with
  every file but the record.
- A volume's directory that is a mount point, and a tree with something
  mounted in it, is left and listed. Nothing looks for a mount that is made
  after that look.
- CI does not run the tests of those mounts: they need a mount namespace.
- No test cuts the power or checks the syncs of a removal.
- A change of a record has no time limit of its own. A write that hangs keeps
  its thread and the gate; a runtime that shuts down can wait for it.
- Two supervisors on one volumes root at the same time are not kept apart
  by this crate. Each gives device IDs from its own memory.
- A verb runs in a task of its own. It is cut when its runtime ends.
- No test ends a verb's task by a panic, so `Error::Task` is not shown.
- No test has a close that comes between the first check of a serve and
  the first write of a new volume's record.
