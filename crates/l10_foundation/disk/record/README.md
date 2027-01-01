# pplx-space-disk-record

The record of a served volume: what is in its directory and how far the
serving is. The crate documentation describes it.

## Going back to an older build

The record form has parts that earlier builds do not know: `at_rest`, the
failure reason `flush_failed`, and `replaced_owner_tag` with
`replaced_bind_counter`, and `stored` and `object` of a layer. The format version is still 1. A build from before
these parts refuses a record that has any of them and changes nothing. A record
with none of them has the same bytes as before, and that build reads it.

So the way back from such a record is a build that has these parts. There is no
converter. If the process stops after the rename and the host stays up, the new
record stands, and a build that has these parts goes on from it. After a host
crash before the directory is synced, the old record may come back; read the
record before you act on it.

A record without `stored` and `object` reads as false and none. This build also
refuses a record that gives a file the name `server-open` or `device.lock`, a
name that starts with `write-mark-` or `.fetch-`, or the name `layer-<layer id>`
of another layer than the one whose file it is. These rules, and the rule that
no two files have one name, ignore the case of ASCII letters. A record whose
layer has a local digest and an object with another `sha256` is refused too,
and one whose layer is `stored` with no key or with no digest. An attach list
that newly marks a layer of the record `stored` gives both itself. An attach whose list lacks a local
layer that is not `stored` is refused: its file can be the only copy.
Nothing in this repository sets `stored` or `object` yet.

No build that serves volumes shipped before this record form. The build that
first turns volumes on is the oldest one to go back to.
