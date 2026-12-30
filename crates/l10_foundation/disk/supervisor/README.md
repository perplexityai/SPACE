# pplx-space-disk-supervisor

The protocol between the ublk-mgr program of a volume and its caller. One
ublk-mgr program serves one volume as a block device.

So far the crate holds the `control` module only: the protocol, for both
sides. Nothing calls it yet.

## The protocol

A peer connects to the program's Unix stream socket, sends one request and
reads one answer. Each is one line of JSON. The `control` module says the
format, and what a side does with what it does not know. A program takes
these requests:

- `health`: how it is.
- `stop`: end the serving.
- `rest`: take no further write, unless the write file holds writes since
  the last seal.
- `seal_hold`, `seal_switch`, `seal_go_on`: the three requests of a seal.
- `witness`: flush the write file and say which files the program holds. The
  caller waits longer (70 s) than the program takes to answer (65 s), and that
  is longer than one check of the files (60 s).
- `store_reads_waiting`: how many reads wait for bytes of a layer that are
  not on this node.
- `fail_waiting_reads`: fail those reads now.
- `end_reads`: fail those reads and hold back later ones for a short time.
- `hold_writes`: hold writes that take new blocks past a limit, or lift the
  limit.

`call_with_files` and `serve_files` send one line with open files.

`Duration::MAX` as a limit means no limit.

## Not proven here

The tests run both sides in one process. No real volume program serves this
protocol in them.
