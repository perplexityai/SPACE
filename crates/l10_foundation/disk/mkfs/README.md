# pplx-space-disk-mkfs

Makes the ext4 file system on the block device that serves a volume.
One blocking call, `make_file_system`. It has no caller yet. Linux only.

## The caller's promise

The call takes a `NewWriteFile`. Its only constructor is
`NewWriteFile::of_a_new_make_serve`. By calling it the caller states two things:

- Every byte of the device reads zero: it is served from a write file created
  empty for this one make, with no layer below it, never made, mounted or
  written before.
- The caller holds the volume's record on the node, and that record says NOT
  MADE when the caller builds the value.

The constructor cannot enforce either. Only the node's make serve may call it.
It also gives the owner tag of its serve.

The call also takes a way to ask the serve what it serves now: device number,
device id and owner tag. It is asked, and the device number of the path is read
again, immediately before mke2fs and, after the read-back and e2fsck,
immediately before `Ok(Made)`. A different answer, no answer or another device
at the path is refused.

The closure that asks the serve must:

- read what is served now, not a stored record;
- give an owner tag that is new for each serve and each recovery and is never
  used again;
- have its own time limit and take no lock that the caller holds. If not, the
  answer can stay `NotKnownStillRunning` for ever and the device stays open.

No recovery of the volume may run during a make.

The process's file size limit (`RLIMIT_FSIZE`) must not be below the size of the
device. The trial run sizes a file in memory to it, and below that the kernel
ends this process with `SIGXFSZ`.

The promise matters because mke2fs runs with `assume_storage_prezeroed=1`, so
it does not zero the rest of the inode tables or the journal. It does write the
journal superblock and the first inodes. If the device holds old bytes, the
result still passes every check here: `e2fsck -f -n` skips the inodes that the
group descriptors mark as never used. The check that the first 1 MiB reads zero
catches an old file system's superblock, not old bytes further in.

## What it does

1. Refuses, before the device is looked at: a name other than `ublkb<id>`, a
   size that is not a multiple of 4096, an mke2fs or e2fsck that cannot be run,
   and an mke2fs that does not accept the real options. The trial is the real
   command with `-n` on a scratch file in memory.
2. Refuses, before any write: a symbolic link, anything but a block device,
   another device number, a partition, a mounted or claimed device, another
   size, and a first 1 MiB that is not zero.
3. Runs mke2fs with a fixed feature list and no configuration file, so the
   node's `mke2fs.conf` does not change the result.
4. Syncs the device, asks the kernel to drop its cached pages, and reads the
   superblock back with direct I/O. The superblock must have exactly the listed
   features. Dropping the pages is best effort: it is meant to make the next
   step read from the device.
5. Runs `e2fsck -f -n`.

Only then is the answer `Ok(Made)`. There is no "already made" answer.

## The make in another process

`make_in_helper` does the same make in a process of its own, so that a device
that does not answer holds that process. `run_helper` is that process. No program
uses either yet. The caller starts the process and must:

- add one argument to `HelperCall::args`: a path for its answer, with no file
  there yet, in a place that belongs to this one try and that only the runner of
  the process can write;
- watch the standard output of the process, and once `helper_asks` is true,
  answer with `tell_helper`: a go only if the serve still serves
  `NewWriteFile::served`;
- give what the process wrote to `helper_answer`, with a way to ask whether the
  process is gone. A process whose tool still holds the device reads as
  `NotKnownStillRunning`: keep the device and write file until `child_ended` says
  it is gone;
- take a process that is gone while `helper_answer` still gives `None` as a
  failed make;
- not take a dead process as proof that its tool let go of the device: a tool
  stuck in the kernel can outlive it, so prove it or fence the device off;
- after `Ok(Made)` from `make_in_helper`, read the device number of the path
  again before trusting it: `make_in_helper` does not.

The process writes nothing to the device without a go. The serve is also asked by
`make_in_helper` before the process starts and after it answers, and an answer
after the time limit is `TimedOut`. The process gets only what is left of the
limit, and with none left it is not started. It gets the deadline as a reading
of the system's monotonic clock, so its start takes nothing extra: it has to run
in the time namespace of its caller. `run_helper` itself has no test: it
needs a block device.

## Features

`has_journal ext_attr resize_inode dir_index filetype extent 64bit flex_bg
sparse_super large_file huge_file dir_nlink extra_isize metadata_csum`. No
`orphan_file` and no `metadata_csum_seed`.

## Time limit

The limit covers the whole call: if the serve's last answer comes after it, the
answer is `TimedOut`, never `Made`. At the limit a running tool is killed. If a
trial run does not end in time, the answer is `TrialTimedOut` and the device was
not touched. For a later tool that is gone shortly after, the answer is
`TimedOut`. If a tool is not gone, or the device or the serve does not answer,
the answer is `NotKnownStillRunning` with a handle. After that and `TimedOut`
the volume must be treated as not made, and a late success is thrown away. With
`NotKnownStillRunning`, the device and write file may not be thrown away until
`child_ended` on the handle says so. A thread keeps waiting for the tool and
reaps it, also when the handle is dropped.

## After an error

- After any error the volume must be treated as not made.
- Every refusal but one at `BeforeMade` comes before the first write; after that
  one the volume must be treated as not made.
- After that one, and after any error that is not a refusal, the write file is
  never used for a second make. A caller that cannot tell which it got does not
  use it again.
- The kernel kills a tool if this process dies, but killed is not gone: a tool
  stuck in the kernel can outlive this process. An exclusive open of the device
  does not prove that an earlier attempt is over: after a restart the caller
  must prove that it is, or fence it off.
- Both tool paths must name the programs themselves, not wrapper scripts: only
  the process started here is killed with this one.

## Size

The block count must equal the size divided by 4096. mke2fs leaves off a last
block group that is too small to use, and such a size is refused.

## Tests

The tests need no root and no block device. They make the file system on a
regular file. Under Bazel the hermetic `mkfs.ext4`, `e2fsck` and `debugfs` are
used. Under Cargo they are taken from `PATH`, `/usr/sbin` or `/sbin`, and the tests
fail if they are not there.

Not tested, because it needs a block device: the device number of a real
device, the partition, mount and claim checks against the kernel, the size of
a real device, and direct I/O on a device.
