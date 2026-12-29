# pplx-space-disk-device-end

Ends a ublk disk device, a stop and then a delete, behind one call. The commands to the driver are those of `pplx-space-ublk-transport`.

A process that stops the device it serves can block for ever in the kernel. `end_volume_device` runs a small program, `ublk-device-end`, for the stop and the delete, waits for it with a limit, and says how the device ended. The caller supplies a `Launcher` that starts the program.

## Files of a device

`prepare_end` makes three files in a directory that belongs to one device and is lost at a reboot. Call it before the device is first given out.

| File | Holds |
|---|---|
| `stop-sent` | The note that a stop was sent or was about to be sent: boot id, owner tag and device number. It has a fixed size, and its space is taken at once. |
| `stop-sent.new` | The space for the next note. No reader looks at it. |

A note takes its place, and is cleared, by a swap of the two names, so both files keep their space. A file system that cannot swap two names renames the new note over the old one: a later stop then needs free space, and is not sent until there is some.
| `stop-lock` | The lock of the program that ends the device. It is never removed. |

## Rules

- The program holds `stop-lock` until it exits. If another process has it, the program does nothing and answers `InProgress`.
- No stop goes out unless its note is written and synced, as the last act before that stop.
- If the note cannot be written, its stop is not sent, the device is not deleted, and the answer is a failure of `IoStep::Stop`. `NotWritten` names the cause: `Io` with the error of a folder that is full or read-only or of a note that cannot be read, `BootNotKnown`, or `NoLock`. Mend the cause and call again: the next call tries again from the start, unless a note stayed in place (see What stays open).
- If `stop-lock` cannot be made or taken for another reason than a holder, the program sends no stop and changes no note, and the answer says `NotWritten(NoLock)`.
- The folder, `stop-lock` and `stop-sent` are made by the program if they are missing, because `prepare_end` did not run. That alone keeps no stop back.
- The write of a note may take until the limit of the call. If it is not done by then, no stop goes out, and the answer says `NotWritten(Io)` without an error number. The write is then given up, and it cannot put its note in place later, unless the rename has begun (see What stays open).
- While a note of the same boot, tag and number is there, no stop is sent until the device reads dead. `EndHow::GiveUp` does not change that. Such a note does not prove that a stop went out. It says that one may have, and a second stop is worse than a device that stays.
- With no such note, a live device with a size of 0, or a size that cannot be read, gets no stop.
- A device with recovery that reads live with another server than `server_pid` gets no stop, with `EndHow::GiveUp` neither: the answer is `OtherServer`. Read the server of the volume again, and call again with it.
- `KillServer`, and `Stuck` with `kill_server`, are answered only when a read of the device, made for that answer, shows `server_pid` as its server. Else there is no kill advice: without `server_pid`, when the device is gone or shows no server, and when the read fails. A live device with another server is then `OtherServer` if the call sent no stop.
- `EndHow::GiveUp` loses the writes that the driver holds for a device that waits for recovery. Ask for it only for the removal of the volume or a decided return to an earlier saved state. If the device ever served, the caller first marks the volume "not sealed", durably, so that nobody takes the write file for a whole one. The caller owns that mark: this crate neither writes nor checks it.
- Once a call has sent a stop, the program tries to clear the note in two cases only: the answer is `Gone` or `StoppedNotFreed`, or the driver answered the stop itself with an error, which is a failure of `IoStep::StopRefused`. No stop is out then. If the clear succeeds, a later call may send a stop, and `EndHow::GiveUp` works again too. It is not guaranteed: it can fail, or the program can die before it. The note then stays and counts as from before.
- After every other answer to a call that sent a stop, the program leaves the note: the stop was answered well and the device is not dead, or another step failed. A later call then only reads until the device is dead, and goes on to its own stop and the delete.
- After `Gone`, `StoppedNotFreed` or a refused stop, the program also tries to clear a note from an earlier call that counts for this device, and that can fail in the same way. After no other answer does it try, and a note of another boot, owner tag or number, or one that it could not read, it leaves as it is.
- If the driver says that a stop was not sent, the call takes its own note away again, except after a late rename, a crash or a clear that failed (see What stays open); that note then counts as from before. The note also stays if one from an earlier call was there.
- A note is written whole to `stop-sent.new`, synced, and swapped with `stop-sent`, or renamed over it where the two names cannot be swapped. A program that is killed there leaves the old note or the new one, never a part of one.
- A whole note of another boot, owner tag or number says nothing about this device.
- A file that holds something else is a damaged note. It counts as a note for this device, so no stop goes to a device that is not dead. If the call sends no stop, the answer says `NotWritten(Damaged)`, which tells it from a disk that hangs.
- A note file that is missing counts as no note.
- If `stop-lock` is not taken or the note is not read by the limit of the call, as on a file system that hangs, the program sends no stop and answers with a failure of `IoStep::Start`. It keeps the lock, once it has it, until it exits.
- A program that dies leaves the note file as it is at that moment, whether or not the stop went out. If the limit passes once the note is written, the program keeps the note, unless the device is over or the driver says that the stop was refused or not sent. If the caller gets no answer, it does not know whether a stop went out or a note is there. The next call reads the file and goes by it.
- `GoneUnlocked` is the answer when no device has the number and the server lock could not be opened. Nothing then shows that no server is about to add one, so take it for `Gone` only where none can: the server of the volume has ended, or has already added the device that was asked about. The program clears no earlier note at this answer. A caller that takes it for an end removes `stop-sent`.
- Only `Gone`, and `GoneUnlocked` under that rule, mean that the device has ended: no device has the number. It does not mean that the end was clean, or that the last writes are on the disk.
- Run the program in a systemd unit of its own, never in the unit of the server. The end of the server's unit would kill the program between the stop and the delete.
- A clean stop is the same call, with the server alive and `server_pid` set. First unmount every filesystem on the disk and sync: neither the program nor the stop does, so writes that have not reached the device are lost. The server drains and syncs its target, calls `UVMUblkDev::wait_stop_and_close`, and exits after the stop, not before. The stop goes out, the server exits, and the call goes on to the delete, all within `limit`. A server that does not exit in that time gives `KillServer`, `Stuck` or `NotKnown` (see above for when a kill is asked for), and no delete goes out.
- A device with another owner tag gets no stop and no delete. The answer is `OtherOwner` with the number and the tag that was seen, also when the server lock cannot be opened. A note from an earlier call stays, because the program cannot tell whether the number and the tag it was given are right.
- When the driver's calls fail, the program writes the reason to standard error. The answer has only the error number.

## Where the number and the tag come from

The caller reads `dev_id` and `owner_tag` from the synced record of the volume, under the lock of the volume and in the same step as the call. They never come from an argument that the caller was given, or from its memory. No check in this crate finds a wrong pair in every case.

## What `OtherOwner` means for the caller

Two cases give it. The device has ended and its number was used again, or the caller's tag is wrong and the device lives. The answer is never leave to remove files of the volume.

- Take it for an end only when the tag of the call was read from the synced record of the volume, under the lock of the volume, and the server lock of the volume, `<write file>.server-lock`, is there and can be locked. Unlock it, and do not only close it, before the next call to this crate: a child that is just being started can hold a copy of the open file.
- In every other case treat it as `NotKnown`.
- The answer says nothing about a device that was added with another number or tag. Remove `stop-sent` only if the number and the tag of the call are those that the device was added with.
- A free lock shows that no server lives. It does not show that the tag was right: a device whose server died, and which waits for recovery, leaves the lock free too.

## The folder of the claim

`claim_dir` is the folder that the server gave to `ServerLock::take`. The caller gives both the same value, from one place. It must be there, belong to the user that runs the program, be writable by no other user, and be in memory. The driver's crate checks all but the last, and nothing here makes the folder. The folder and its files stay until the machine restarts, also when a service or a container ends.

The driver keeps its claim and its notes there, in space that the server took. A stop and a delete therefore need no free space on the disk of the write file.

None of these answers means that the device is gone, and none passes by itself, so do not only repeat the call:

| Answer | Reason | What to do |
|---|---|---|
| `ServerLockFile` | The folder of the write file or the server lock in it does not open, as on a disk that fails or is read-only, and the device is there. No stop and no delete was sent. | Look at the disk and the folder. Once they open again, call again. If the disk is lost, the device stays until the node restarts. |
| `ClaimDir` | The folder is missing, is no folder, or another user can write it. No stop and no delete was sent. | Mend the folder, then call again. |
| `ClaimElsewhere` | The server used another folder, or another path of the write file. No stop and no delete was sent. | Call with the folder that the program names on standard error. |
| `ClaimMissing` | The server made its claim file in this boot, and someone removed it. No stop and no delete was sent. | Restart the machine. No call goes on before that. |
| `NoClaimRecord` | The device is there, and no server of this boot recorded its claim file. No stop and no delete was sent. | Reap every server of the volume. Take `ServerLock::take` in a process that then ends. Then call again. |
| `NoServerLock` | The device is there, and the lock file of the server is not. | As for `NoClaimRecord`. |

A server that cannot record its claim file gets `ServerLockError::Record` from `ServerLock::take`. This program never takes that lock, so it has no such answer.

## What stays open

- A call without `server_pid` never asks for a kill.
- A server that hangs after an answered stop gets no kill advice, and the volume stays held.
- A device that is not dead after its stop was answered well gets no second stop. If it never dies by itself, it keeps its number until the next boot. If its server is killed and the device then waits for recovery, the answer is `Stuck`, and `EndHow::GiveUp` does not end it.
- A program that dies between the note and the stop leaves a device that no later call stops. If the device does not die by itself, its number is lost until the next boot. The same holds for a program that dies after a refused stop and before it has cleared the note.
- If the limit passes while the rename of a note is under way, and the rename does not end soon after, the note can still come for a stop that never went out. It then counts as a note from before, so no later call sends a stop until the device is dead. The answer says `NotCleared`.
- A folder that stays full, or a boot id that stays unreadable, keeps the device for as long. That holds also between the stop and the delete, because the driver sends a second stop there: the device is then dead and not deleted.
- A delete that fails after its stop leaves a device that is dead and not deleted. Call again. If the driver refused the delete and its note in the claim file could not be taken out, each later call answers `NotKnown`, and the device stays until the next boot.
- A note that cannot be cleared, after `Gone`, after `StoppedNotFreed` or for a stop that was refused or not sent, keeps later calls for the same number and tag from sending a stop to a device that is not dead. The answer says `NotCleared`.

## Not done yet

- The tests use no ublk device and no root. They cover a few rules: a note with a bad field reads as damaged; a note and its clearing keep the space of both files; a lock file or boot id that does not open is answered by the limit; calls that overrun do not add up past the wait of the caller; the wait for a note to clear, and for its read after a clear that failed, ends with the call; which notes an answer clears; the longest limit; and a caller that has the process id of the server. A hung file system is stood in for by a FIFO.
- No test covers the calls to the driver, the stop and the delete of a device, the rules that keep a second stop back, a real launcher, or a disk that is full or read-only.
- `prepare_end` has no limit. A file system that hangs there holds the caller.
- The driver's crate opens, locks and reads files in the folder of the write file and in `claim_dir` on the thread of the call, with no limit. A file system that hangs there keeps the program's answer back past the limit: `end_volume_device` still answers `InProgress`, and `end_in_this_process` does not return.
- No run on a ublk device has used it.
- No crate calls this one yet.
