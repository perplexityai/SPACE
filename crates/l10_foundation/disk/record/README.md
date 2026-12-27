# pplx-space-disk-record

The record of a served volume: what is in its directory and how far the
serving is. The crate documentation describes it.

## Going back to an older build

The record form has parts that earlier builds do not know: `at_rest`, the
failure reason `flush_failed`, and `replaced_owner_tag` with
`replaced_bind_counter`. The format version is still 1. A build from before
these parts refuses a record that has any of them and changes nothing. A record
with none of them has the same bytes as before, and that build reads it.

So the way back from such a record is a build that has these parts. There is no
converter. If the process stops after the rename and the host stays up, the new
record stands, and a build that has these parts goes on from it. After a host
crash before the directory is synced, the old record may come back; read the
record before you act on it.

No build that serves volumes shipped before this record form. The build that
first turns volumes on is the oldest one to go back to.

## Limits of the run mark and the end mark

- A take-over does not revoke an older handle. The older handle can still
  change the word and read it as good, so the caller must show that the old
  program is gone before it takes the word over.
- A `RunMark` keeps one entry for each good flush end that the word did not
  take. The list is not pruned, so it grows while such errors go on.
- A removal refuses a word that it cannot open, lock or read. A caller that
  could not store a failure is then left with the word as it was, and must not
  treat the volume as good.
- The same end mark published twice is not told apart, so a caller must not
  publish a mark again while a clear of the first one may still run.
- A retried end of a check can clear a newer check of the same serve, so a
  caller must not begin another check until the first end is settled.
- `end` is a reserved record file name: a record refuses it for a layer or
  write file. No volume record exists anywhere yet.
