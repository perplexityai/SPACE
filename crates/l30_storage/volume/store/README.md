# Volume store

The contract is in [`src/contract.rs`](src/contract.rs).

## Storage cost

- While a volume is attached, none of its layers is marked for delete. A VM
  that runs for long therefore keeps the old layers of every merge in the
  object store until its attachment ends.
- A fork starts on layers of its source, and a merge does not reach into them.
  A fork's stack cannot get shallower than the one it started with.
