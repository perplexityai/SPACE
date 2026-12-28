# pplx-space-disk-supervisor

The supervisor of the ublk-mgr programs of volumes. One ublk-mgr program
serves one volume as a block device. A service holds the supervisor in its
own process as a library.

## What it does

- `Supervisor::open` reads every record under the volumes root and reports
  what is there. It only reads: it starts, stops and kills no program. It
  asks each running program of a volume that has not failed for its health,
  and gives no endpoint for one that says that a flush failed.
- `start` first writes such a failure into its record; one that cannot be
  written does not fail the start, and the next call for the volume tries
  again. Then it removes the directory of each volume whose record is marked
  deleted, and of each volume whose record is of another boot when no part of
  the tree can be the only copy of anything, when the host says that no program
  of the volume runs. The record goes after every other file, no symlink is
  followed and no mount is entered. With a mount on the volume's directory or
  inside its tree when the start looks through it, nothing of that tree is
  removed, its record stays and the report names the mount point. A delete
  writes no mark on the record when the look for mounts finds one or cannot
  finish. A directory
  of this boot that is not marked, one with a record that cannot be read and one
  with no record stay. One with no record that holds `flush-failed` is listed by
  name in the `StartReport`. Only after that do `serve` and `local_layers`
  answer; before, they are `NotStarted`. It is also the one place that starts works in the
  background. There is none yet.
- `set_layer_key` writes the key of a sealed layer into the record. The caller calls it only after the store confirmed
  that it holds the whole layer. The key alone lets no file of the layer go. It names the layer by
  its ID and gives the volume's holder and bind counter; another holder, bind, boot or ID is refused. A layer keeps its
  first key. After an error the caller calls again until the answer is `Ok`. It changes nothing else, so a stopped
  volume takes no new serve because of it. `Ok` says nothing about the volume's health: a failed flush known only in
  memory is neither written nor told by this call.
- A directory of another boot is removed only when its record is at rest, it
  has no `flush-failed`, names at least one layer, every one marked as stored,
  and it holds no other file. With no layer the write file is the only copy:
  such a directory stays until the volume is deleted, and no start removes it.
  A good last flush
  (`flushed_at_stop`) is not enough: the write file may hold writes that are in
  no layer. Each one that stays is in `StartReport::kept`, with the volume's ID,
  a `KeptReason` and the disk space that it takes. `StartReport::kept_bytes` is
  the total, and is `None` when one tree could not be counted: a count has 10
  seconds, and a walk goes down 64 directories at most. A tree that cannot be
  looked into stays, and nothing of it is removed. A key alone does not prove
  that a layer is stored, because a seal takes the key that its caller gives. The
  record marks a layer as stored only by `RecordDir::set_layer_stored`, after
  the stored object was read back with equal length and digest; nothing
  calls it yet. So until a caller does, no write file is removed by
  `remove_write_file`, no new attach takes the place of a volume with layers,
  and no directory of another boot with layers goes at a start. A
  kept tree whose flush failed reads as failed to `serve` and `local_layers`.
- Only the forget of a deleted volume ends a kept directory of another boot in
  this crate. For a volume that lives on, an operator's step does: see that no program of the volume runs, look at
  `<volumes root>/<volume ID>`, save what is needed, and remove the directory.
  The `StartReport` of the running supervisor keeps listing it until the next
  one starts.
- `local_layers` answers the sealed layers of a volume that have a file on
  this host, from a record of this boot only. It is the one source from which
  a caller may start an upload or a commit of a layer.
- `serve` needs the caller's word that the making of the file system has
  ended. Without it the call is refused and nothing is changed: the record is
  read only to name the refusal, `Why::FileSystemMade` when it says made and
  `FileSystemNotMade` otherwise. The record keeps the word, and every serve
  still says it, also after a rest and after a restart of the supervisor.
- `serve` writes the volume's record, asks the host to start the program,
  waits until the program says that it serves, opens the device, and answers
  it. A device that cannot be opened fails the start. So does one whose ID has
  other numbers after the open, or whose program no longer says our ID and tag;
  `ThreadSync` also refuses what is not a block device with the endpoint's
  numbers. A volume whose record is failed is refused with its reason. A
  serve repeated while the record still starts, after its program is gone,
  ends the old device first, and
  the device that is made then has a new owner tag: an end of the old one that
  had no answer can still come, and it ends nothing of the new one.
- A record that another holds locked for too long is busy, and nothing was
  changed. A serve makes the move to serving again while the start has time
  left, and after that answers busy with the program left running. A clean
  stop that finds the record busy answers that it is not done, that the device
  was not ended, and that it must be called again. It keeps the word of a good
  last flush in memory for that repeated stop. A supervisor that ends first loses
  the word: the flush is then not known and the write file is not sealed.
- `serve_again` is the way back for a stopped volume of this boot whose last
  flush is not known to be good: the record is neither at rest nor has
  `flushed_at_stop`, and is not failed. It takes the same spec and a new owner
  tag, ends the old device and starts the program on the same write file. A
  failed flush of the earlier serve still fails the volume, also when it is
  told later, and also after a new attach that keeps that write file. A good
  flush and a
  clean stop then make the flush known, and the file is ordinary again. Each
  call that goes on to start the program warns with the alarm
  `serve_again_doubtful`. A marked or failed volume and another
  spec are refused. A start that fails leaves the record stopping and not at
  rest, so the call can be repeated. A record that stays busy at the move to
  serving is different: the program is left running and the record starting.
  `serve_again` then refuses as `NotStopped`. On `NotStopped` the node's
  caller always goes to the plain `serve` with the same spec, which goes
  on, and never repeats `serve_again`. A volume
  of another boot has no way back.
- A replace that an older build wrote does not name the owner before it, so a
  repeat of it is refused with `OtherOwner`; read the record instead of
  repeating the call.
- `rest` puts a volume at rest, so that it can be served again in this boot.
  The caller has sealed the write file and unbound the device. The device is
  synced, the program is asked to come to rest and then for its health, and only
  when all of it ended well, the program said that no flush had failed and none
  was noted, the record gets the mark. A write file that holds writes changes nothing.
  `stop` never writes the mark. The caller writes a seal's change to the
  record before it calls `rest`. The mark waits for every sync in flight, and
  a volume directory with a filesystem mounted on it or below it gets none. A
  failed flush is looked for again between two writes of the mark: the first
  says the rest is not confirmed, the second confirms it. Only a confirmed
  rest is rest. A volume left between the two is held with its files: it has
  not failed, and it takes no seal, restart or attach. When the supervisor
  that wrote the first is gone, the volume is freed in the same boot only by a
  forced stop and a delete, which give it up: `stop` with `StopMode::Forced`,
  then `forget` with `VolumeDeleted`, which removes the write file too. A forget
  that keeps the volume is refused. Going back to the volume's last save is not
  wired: nothing in this repository calls the supervisor yet. A rest ends only when
  a new attach replaces the record, before its program starts; a start of the
  supervisor ends none. The mark of a failed start is held back by a mount in
  the same way.
  Once the rest's own sync has ended, the volume takes no new sync until the
  call returns; one refused so is not in time. A rest whose record can hold
  the mark lets go of the open device.
- Before the program is asked, the record says that a rest is asked for
  (`rest_asked`). The mark, a program that holds writes, a seal and a start
  of the write file take it away. `start` finishes a served record that still has it,
  by a sync and the same steps, so a `rest` that got no good answer is also
  finished then. `start` does this for one volume after another, so each such
  volume can make it up to `control_limit` longer, plus its record writes.
  It is never read as rest. While the record has it, a serve whose program
  answers as healthy is refused as `Why::RestPending`: `rest` ends it. A rest
  that `start` cannot finish leaves the volume with no endpoint. The open
  gives such a volume none either and names it in `Found::Lost`; the endpoint
  comes back when the program says that it holds writes. A repeat of `rest`
  opens the device, with the checks of the open, when none is held. An older
  build refuses a record
  that has it, so a node is not rolled back across it.
- A serve of a record at rest takes its place, after the host said that the
  program is gone and the old device was ended. The device ID stays, the tag
  is new, and the old write file and the layer files that the new record does
  not name are removed. An attach is refused whole, and nothing is ended,
  written or removed, when its list lacks a layer that is not marked as stored,
  or when it names another write file and the old one may not go: there is no
  layer, or one is not marked (`Why::NoLayer`, `Why::LayerNotStored`). The
  record refuses a list that turns two of its layers round, and every refusal
  of its own comes before anything is ended or written too. A record that stops and is not at rest refuses every
  other serve.
- A start that fails before its endpoint was answered ends the device and
  puts the record at rest, when the program was killed and the device is gone.
  The `StartFailed` then says `at_rest`: the same spec is refused as
  `Why::Ended`. The next attach of a volume with no layer takes the same write
  file, and it is served as it is; with layers that are all marked it gives a
  new one. The record keeps the caller's word that the file system is made. A
  serve without the word is refused, as `Why::FileSystemMade` when the record
  says made: no caller makes a file system a second time. A record that does
  not say it, as one written by an earlier version, takes no new attach
  (`Why::FileSystemNotRecorded`), and its write file stays. A half made file
  system is not made again in place. A later call, not built yet, will set the
  write file aside under its own name, keep that name in the record and let an
  attach give an empty file. It has to be there before a caller serves volumes. The
  record has the same format version as before: an older reader refuses a
  record that has the word or a stored mark as `Malformed(OtherBytes)`. It is
  refused, not damaged. A serve of another
  spec before the mark is refused as `Why::RestPending`: ask again.
- `sync_device` syncs the device of a served volume and waits for it up to the
  caller's limit: done, not in time, failed, or not known. A call whose serve
  was replaced while it waited is never done. A failed sync moves
  the record to failed, with the reason of a failed flush, before any caller
  has its answer; later calls answer failed and ask no device, also after a new
  `open`. `fail_flush` does the same when the program says that a flush
  failed, and so do `open`, `serve` and `stop` when its health says it. A
  health without the field is "not known": it fails no volume, and it is no
  sign of a good flush. A call is done only after a sync that began after it: calls
  during a sync wait for one more, which they share.
- A program that cannot say a failed flush leaves the mark `flush-failed` in
  the volume's directory; `FLUSH_FAILED_FILE` of the record crate says what a
  program has to do, and no real program is in this tree yet. A verb that finds
  the mark fails the volume, also with the program gone. A `stop` looks again
  after the program ended and then writes no mark of a good flush. A failure
  that is reported to the supervisor (`fail_flush`) makes the same mark before
  it waits for the volume, so it is there after a restart and no rest is
  confirmed past it. A new attach with a new write file that is writing its
  record gets none: the failure is of the write file that goes.
  The second write of a rest's mark asks once more for a failure noted in
  memory, under the record's lock and before its rename, and writes the
  `flush-failed` mark instead when there is one. `fail_flush` is private to
  the crate: a rest waits for its own syncs, but it cannot wait for a report
  from a caller, so the first such caller has to bring the rule for one.
- After a good sync, `sync_device` asks the program for its health, for at most
  one second: a program that could not write the mark says it only there. A
  sync is done only when that health says that no flush had failed. With no
  answer, a health of another serve or one without the field, it is not
  known: nothing is written, and a later call may be done. `sync_for_seal`
  gives no `GoodSync` then, and `rest` marks no record. A failure that only the
  health told is kept in memory when the record cannot be written, and a later
  call writes it. It is lost if the supervisor restarts while the program is gone: a serving
  record is then reported lost, and a stopping one has no mark of a good flush.
- A look for the mark that itself fails says neither: the volume is not known
  to be good, and nothing is written to say that it failed. `open` reports it
  lost, a serve starts no program into service and marks no rest, a sync is not
  known or an error, and `seal`, `rest`, `stop` and `forget` are errors. A
  `stop` whose look fails only after the program ended goes on, writes no mark
  of a good flush and answers that it is not known. A later call whose look succeeds goes by what it
  finds.
- A replace looks before it writes. A marked volume keeps its record and every
  file.
- A folder under the name `flush-failed` marks the volume like the file. A
  `forget` that keeps the volume is refused and removes nothing. A `forget`
  of a deleted volume removes the tree, the folder with it.
- `flush-failed` in a directory with no record means that a record was lost,
  maybe with writes. No new record is written beside it: `serve` of that volume
  is an error that says so, and the mark stays. The one step that ends this is
  an operator's: look at what the directory holds, then remove the file
  `flush-failed` in it (`<volumes root>/<volume ID>/flush-failed`). The next
  `serve` then makes a new record. A `forget` removes the mark only of a record
  that says failed, syncs that, and removes the record after it.
- `state` says how far a volume is, and `changes` counts the changes.
- `stop` moves the record to the stopping phase, gives up the open device,
  ends the program and then ends the device. It waits for no sync. Before
  the record moves it asks the program once, for at most one second, whether
  a flush failed, also in a forced stop.
- A failed record takes no new seal, whatever the reason: a failed volume can
  have lost a write. A repeat of a seal that was done stays `Ok`.
- A record in the stopping phase takes a seal only with `flushed_at_stop`.
  A serving record needs no field: `seal` seals it and takes a `GoodSync`,
  which only `sync_for_seal` gives, after a good sync of that device and a
  health of that serve that says that no flush had failed. The limits:
  `RecordDir::seal` asks for no such value; a write after the sync is not
  seen, so the caller stops the writes first; and the program is not asked
  again at the seal. `stop` writes that
  field after a clean stop whose program said that no flush had failed,
  answered the request and ended without a kill, with no sync still running.
  A forced stop, a kill, a silent program and a program that does not send
  the field leave a write file that is never sealed as good: a seal does not
  save what was written since the last one. A seal takes the field away, and
  so does a failure. A reader that does not know the field refuses a record
  that has it.
- `stop` and `forget` first write into the record the failure of a flush that
  it does not say yet. A `forget` with `ForgetMode::VolumeDeleted` does not:
  nothing is kept of a deleted volume, and a full disk must not stop it. When
  that write fails they are an error and do nothing more. A `forget` that
  finds such a flush removes nothing and is an error, also when the device is
  already ended; the next `forget` removes the record. A caller reads
  `Error::Refused` with `Why::JustFailed` as "ask again": the same call,
  repeated, goes on.
- `forget` of a record that names a layer with no key is refused as
  `Why::LayerNotStored`, unless the caller passes `ForgetMode::VolumeDeleted`.
- `forget` with `ForgetMode::VolumeKept` removes only a record at rest, so
  also no failed one: the write file of any other may hold writes that are in no
  layer. A record that has not failed and whose flush is not known to be good is
  refused as `Why::FlushNotKnown`: `serve_again` can mend that. Every other one
  is refused as `Why::WriteFileNotSealed`. `ForgetMode::VolumeDeleted` is not
  held by either. A record that stopped with a good flush and was never put at
  rest has no way to rest in this crate: its write file stays until the volume
  is deleted or an operator saves it.
- `forget` takes a stopped volume whose program is gone: it gives up the open
  device and ends the device. With `ForgetMode::VolumeKept` it then removes
  the record, the mark of a failed flush and no other file, and only when
  nothing else is in the directory. While any other file or directory is there,
  the record stays and the call is refused as `Why::FilesStand`: a file with no
  record can hold writes that nothing would name.
- `remove_write_file` removes the data and the index of the write file of a
  volume that stopped at rest, whose program is gone and whose layers, at least
  one, are all marked as stored. The record and the layer files stay, and a repeat is `Ok`. It checks
  the holder and the bind counter. A volume whose program ended without coming
  to rest is refused as `Why::NotAtRest`.
- With `ForgetMode::VolumeDeleted` it removes the whole directory of the
  volume, also when its record is of another boot. First the record says
  deleted, synced; then every other file goes; the record goes last. A marked
  record is not served, not listed and gives no layer. When the removal stops
  on the way, the next `forget` or `start` finishes it. On a disk with no room
  to write the mark, the record is renamed to `server.json.deleted`, which
  says the same. With no record, the directory goes only when it holds at most
  a pending record and the lock file, both plain files.
- A change of a record waits at most two seconds for the lock file, and a
  `forget` of a volume with no record does not wait for it. Then the call is
  an error that says another holds the lock, and a later repeat goes on.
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
on one, and no verb or lock waits for either. `close` waits for a sync only as
the limits below say. A sync that is stuck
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
  the last seal. `rest` sends it. A program at rest goes on answering `health`
  as serving: a rest that got no mark yet is finished only then, by a repeat
  or at the next start.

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
- A look for the mark fails only where a test makes it fail.
- A failed flush that is not written into the record before the supervisor
  ends is heard again only from a program that still runs and says it. When
  the program is gone too, it is lost. The `close` names such a volume and
  mends nothing.
- The mark of a good last flush rests on the program: it must answer the
  request to end as done only after its last flush was good. No real program
  was checked for that.
- A tree of another boot that was stopped and not put at rest is kept at
  every start, also one whose program wrote nothing.
- A record that a crash left in the starting or serving phase is kept at the
  next boot, also one whose program never served: its flush is not known.
- The byte total does not cover the entries of `StartReport::left` or the
  directories with no record.
- A failed sync that finds no record, after a `forget`, is only logged and
  counted. The write file can still be there.
- `close` waits for a sync that runs no longer than the control limit, and at
  most half of its own limit. A sync that still runs can then fail with nobody
  to hear it: the record says `writes_in_doubt`, the volume reads as a failed
  flush from then on, and no save of it is called good. Such a volume is not
  brought back to good, also when the sync later ends well.
- Within that same wait, `close` waits for the program's word to a
  `sync_device` call whose sync has ended, and names the volume when the word
  is a failed flush that no record says. It does not wait so for the question
  that `sync_for_seal`, a stop or a rest asks.
- When `close` cannot write `writes_in_doubt` for a sync that still runs, it
  names the volume in its `CloseError` and takes no later write, so a repeat
  cannot write it either. No successor learns of that sync: the caller must
  not hand the volume over, and has to arrange its recovery.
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
  serve of the volume takes its place. A supervisor alone that ends there is
  finished by the next `start`.
- A thread of a sync or of a close that never returns stays until the process
  ends.
- No real disk failed. A test makes a failed directory sync at the
  supervisor's own step for a change of a record, not inside the record
  crate's sync.
- The stand-in for the program makes no block device.
- No real program came to rest: the stand-in does. A write that a holder of
  the device makes between the sync and the program's answer is not kept out
  here; the caller's unbind before `rest` is what does that.
- The disk space of a kept tree of another boot comes back only by the
  operator's step or the forget of a deleted volume. A file of a replaced record
  that could not be removed, or any file that a program left, keeps its tree. So
  does every layer with a local file that is not marked as stored, and nothing
  marks one yet.
- `Host`, `Devices` and `OwnerTags` have only test fills here. So no real
  host is asked whether a program runs before a directory is removed.
- The disk space of a directory with no record is not given back: the start
  counts it and leaves it. A volume that was forgotten as kept leaves such a
  directory, with its lock file.
- The start keeps a tree of another boot whose record names another volume,
  lists it and logs an error.
- A record that a kept forget left does not keep its tree over a reboot when
  the record is at rest with its flush known, it names at least one layer,
  every one marked as stored, no flush failed and it names every file: the
  next start removes such a tree.
- A failed start whose look for mounts fails or finds one is not put at rest.
  Nothing tries it again, also when the mounts can be read again: the same
  spec is refused as `Why::Ended`, another as `Why::NotAtRest`, and `forget`
  is the way out.
- The mount cases were run with bind mounts of directories in a mount
  namespace of the test's own. A mounted file and other kinds of mount have no
  test here. A mount of another mount namespace is not seen.
- A mount made on a directory after the start looked through the tree is not
  entered and the record stays, but what was removed before it was reached
  stays removed. This holds for the removal of a deleted volume too.
- A tree with more than 512 directories one inside the other is left. The
  start keeps a tree of another boot already at more than 64.
- A `rest` that answers `NotInTime` can leave its intent in the record, and
  the next start of a supervisor finishes that rest, so a guest that went on
  writing then gets errors. Before `rest` has its first caller, one way back
  must be named: a call that takes the intent away when the program says that
  it serves, or the rule that such a `rest` ends the serve.
- No test cuts the power or checks the syncs of a removal.
- A change of a record has no time limit of its own. A write that hangs keeps
  its thread and the gate; a runtime that shuts down can wait for it.
- Two supervisors on one volumes root at the same time are not kept apart
  by this crate. Each gives device IDs from its own memory.
- A verb runs in a task of its own. It is cut when its runtime ends.
- No test ends a verb's task by a panic, so `Error::Task` is not shown.
- No test has a close that comes between the first check of a serve and
  the first write of a new volume's record.
