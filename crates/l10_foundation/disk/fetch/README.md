# pplx-space-disk-fetch

Makes the files of a volume's sealed layers be in the volume's folder before
the volume is served. The bytes come from a `LayerSource` of the caller. This
crate holds no key, opens no connection and takes no lock of a volume.

```rust,ignore
pub async fn fetch_layers(
    volume: &str,
    folder: &Path,
    layers: &[Layer],
    write: &WriteFile,
    source: Arc<dyn LayerSource>,
    limits: Limits,
) -> Result<Vec<Fetched>, FetchError>;
```

- A file that is there and has a digest is hashed once. It then carries a mark,
  the extended attribute `user.pplx.space.layer`, with the digest and the file's
  inode, size and time of change, and while that holds the file is not read
  again. A file system that takes no such attribute is hashed at every call. A
  file there is then never written anew, so a sync of it that failed before is
  not noticed. Only the answer "not supported" counts as such a file system: any
  other failure of the trial refuses the call by name.
- Only a new file is marked: its bytes are synced, it gets the layer's name, the
  folder is synced, and then it is marked and the mark synced. This holds for a
  fetched file, and for a file that is there with no mark that holds, on a file
  system that takes one: its bytes are read and written to a new file, so a sync
  of it that failed before, in this process or another, is not trusted. A failed
  sync ends the call. When it is the sync of the mark, the mark is removed, or,
  where it cannot be, the time of the last write is moved so that the mark does
  not hold.
- A mark that fails after a good trial is only a warning: bytes and name are
  synced by then. The file has no mark, and the next call writes it anew.
- The first call over files with no mark therefore writes each of them once: it
  takes the time of that, and room for one more copy of the layer beside the
  reserve, looked at for each file before it is written. Without that room the
  call is refused and that file stays; files done before it keep their marks.
  The new file takes the layer's full size, also where the old one had holes. It
  has the mode of the old file, synced with its bytes. Where the old mode gives
  the owner no write bit, the new file has that bit until it is marked, together
  with the sticky bit, which Linux ignores on a file, and the attribute
  `user.pplx.space.layer-mode` records the old mode. Both bits may stay after a
  crash or a failure in between; the next call then writes the file anew, also
  with a mark that holds, and gives it the recorded mode. A file with those
  bits and no such record keeps its mode. Its owner
  and group are those of the process, and no other attribute or access list of
  the old file is kept.
- A file that is there and is written anew is no missing byte: it does not count
  for the limit of missing bytes. A volume with more such bytes than the limit
  is not refused for them.
- A side file has the mode 0600 before its first byte. A file fetched from the
  source keeps that mode, also where it replaces a file of another mode.
- A file of the wrong size, or with other bytes, is replaced once the new bytes
  are checked. The old file stays as `.wrong` or `.wrong-N`, with a long name
  cut to keep within 255 bytes: it is never removed
  by this crate and takes room on the disk.
- A file that changes while it is hashed is checked once more, since another
  process that hashes it replaces or marks it. One that changes again refuses
  the fetch and gets no mark.
- A layer with no digest is taken only when it is the host's own and not stored.
  Only its size is checked.
- `write` is the record's write file. No layer may take the name of its data or
  index file, and nothing under those names is removed or replaced. A record
  gives no file a name that starts with `.fetch-`, and the name
  `layer-<layer id>` only to the file of that layer (`may_name_file` of
  `pplx-space-disk-record`).
- Names are compared ignoring the case of ASCII letters, so a folder that folds
  case gives no two of them one file. A layer or write file name that is not
  ASCII refuses the call.
- Side files that ended fetches left are removed.
- `Fetched::checked` says for each layer whether its bytes were hashed in this
  call, are covered by a mark, or only measured.
- A layer with no local entry is fetched to `layer-<layer id>`, with the digest
  of its object facts.
- The missing bytes in all have a limit, 2 GiB unless the caller says another.
  Over it, and with too little room on the disk, nothing is read from the
  source. Files that are there may have been checked first. More missing bytes
  than the limit refuse the volume by name (`OverLimit`) at every call until the
  limit is raised.
- `Unavailable` from the source means that it is still working. It is asked
  again, with longer waits, and only the limit of the whole fetch ends this.
- The bytes that running fetches of the process are still to write are not free
  for another fetch.
- A call for a volume whose fetch is running joins it when the folder, the
  layers and the write file are the same, and is refused when they are not. The
  source and the limits of the first call hold.
- The work ends when the last caller's future is dropped. The drop joins the
  work's thread and so blocks the thread it runs on. A first caller has to take
  this: call it from a blocking thread; a hung disk is not limited here. No
  limit covers a write or a sync that does not return.
- A drop can wait for a write of 1 MiB and then a sync of up to 32 MiB. After
  the last look at the stop flag a link, up to three syncs of the folder, a
  rename, the mark, a change of mode and a sync of the file can still follow.
- Every answer of success comes after a sync of the folder.
- The folder's file system has to take `flock`, which locks the side file, and
  hard links, which keep a file that is replaced. A link is tried once before
  the first read from the source of a call that has a file to keep, with that
  file locked. A
  side name that another fetch holds refuses the call as busy.

Nothing in this repository calls this crate yet. A first caller has to deal
with the notes above on blocking and hashing, and with this: while there is too
little room, every call answers `NoRoom`.

Not covered:

- Bytes of a marked file that change while its inode, size and time of change
  are the same, or are put back, are caught by nothing: a bit that turns on the
  host's own disk, a writer that puts the time back, or one that writes within
  the same tick of the file system's clock.
- A layer that is not done within the total limit starts again at byte 0 at the
  next call, and a file that was there is hashed again from its start. 2 GiB in
  1800 s needs about 1.2 MB/s.
- The reserve of 1 GiB is looked at before each new copy of a file that is
  there, and once before the first read from the source. A save can use it up
  while the fetch runs. `.wrong` files are never removed or counted.

Not proven:

- No run on a real device or with a real source.
- The promised bytes are counted in one process only. The folders of one btrfs
  file system share one count, keyed by the file system's id, since btrfs gives
  its subvolumes device numbers of their own. Other folders have a count for
  each device number. A fetch whose folder gives no type or no id gets that
  error. The read of the id has not run on a real btrfs. Other file systems that share one pool of free room
  are still counted apart, and so is a folder on overlayfs or NFS over btrfs,
  which reports that type and not btrfs.
- How long the writes and syncs that a drop waits for take on a real disk.
- The link that is tried is for one file: a refusal that holds for another file
  alone is seen only after its read.
