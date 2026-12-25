# pplx-space-disk-merge

A sandbox disk is a list of layers. Each seal adds one, so the list grows. A merge writes several neighbor layers again as one layer and makes the list shorter.

This crate holds two parts of that: `pick_run`, which picks the layers to merge, and `VolumeMerge`, which carries the merge of one volume through its steps and survives a stop of the process at any point. It starts no thread, timer, runtime or process, and it makes no call itself. The caller gives it the list of layers and fills the traits `Helper`, `Registry`, `Uploader` and `LayerIds`.

For each layer the caller also gives the mappings in the layer's index and, if the store's row has one, the SHA-256 of the whole layer file as 64 lower-case hex characters. At the plan and at a build request, a digest of another form, a layer with neither a file nor a key, and mappings that sum past a `u64` are errors, and nothing is written. The build request carries both values for each layer of the run.

## The pick

`pick_run` is a pure function. It takes the list of layers, oldest first, and the settings. For each layer it needs the id, the size of the layer's file in bytes, the mappings in its index, whether the layer holds a point, and whether it is unproven. A layer holds a point when a checkpoint of the sandbox names it, so that a rollback can cut the list back to that layer; a merge leaves such a layer as it is. It returns the ids of the picked run, oldest first, with the position of the first one, the sum of its mappings and which start gave it, or nothing.

A layer is unproven when it has no file on the node and the store has no digest for it. Such a layer is never merged. When there is no run only because of that, `decide` answers `Unproven` and names the layers of the run it would have taken.

| Setting | Default | Meaning |
|---|---|---|
| `start_above` | 64 | A list of this many layers or fewer is left as it is. |
| `size_factor` | 4 | The limit of the size rule. It is at least 1. |
| `size_rule_off_from` | 200 | A list of this many layers or more is picked without the size rule. It is above `start_above`. |
| `mappings` | off | The start by mappings, with the two numbers below. |
| `mappings.start_above` | | A list of `start_above` layers or fewer whose mappings sum to more than this gives a run. |
| `mappings.least_gain_per_cent` | | The merged layer of such a run is built only with this many per cent fewer mappings than the run. From 1 to 100. |

There are two starts. The count comes first: a list of more than `start_above` layers is picked by R3 or R4, whatever its mappings. Only a list of `start_above` layers or fewer is looked at for the start by mappings (R6).

- R1. A run is 2 or more neighbors in the list. It never holds the newest layer. It never holds a layer that holds a point, or an unproven one.
- R2. A list of `start_above` layers or fewer gives no run, unless R6 applies.
- R3. Below `size_rule_off_from` layers, the size rule is on. A run starts at its newest layer and grows toward older layers. The next older layer joins only if R1 allows it and its size is at most `size_factor` times the sum of the sizes already in the run. The run with the most layers wins. On a tie, the smaller sum of sizes wins, then the newer run. The sums are exact, so the tie holds for sizes of any `u64`. So a large old layer is not written again for each small layer above it.
- R4. From `size_rule_off_from` layers on, the size rule is off. The longest run that R1 allows wins. Ties go as in R3.
- R5. If no run of 2 or more layers exists, there is no run.
- R6. When `mappings` is set and all mappings of a list of `start_above` layers or fewer sum to more than `mappings.start_above`, the size rule is off. The run with the most mappings wins, then the run with more layers, then the newer run.

A list of more than 255 layers, an id that is in the list twice, mappings that sum past a `u64`, and bad settings are errors.

### A run that gains too little

The build request of a list of `start_above` layers or fewer says, when `mappings` is set, how many mappings the run has and how many per cent fewer the merged layer must have. The helper counts the mappings of its plan, asks `gains_enough`, and answers `LowGain` without writing a file when the gain is too small. The job then ends, and `commit` answers `HeldBack`. While the list has the same ids in the same order, `decide` plans no job and answers `HeldBack`. Any other list forgets this. It is kept in memory only: after a restart the run is planned once more, and a plan copies no bytes. A list of more than `start_above` layers is merged for its count, whatever the gain.

## The job

A volume has at most one job. It names the volume, the ids of the run and the id of the merged layer. It is one file, `merge-job.json`, in the volume's directory. The merged layer's file, `merge-<id>.layer`, is in the same directory. The file is not synced: the directory is not meant to outlive a boot of the machine, and the job goes with it.

Each move has three parts.

1. `decide` is short. It gives the next act, or says why there is none. With no job it picks a run and writes a new job.
2. `Act::run` runs with no lock held. A build and an upload are long. A register and a clear are one call each.
3. `commit` is short. It puts the result into the job. It throws away a result that came after the job was dropped or the volume moved.

The caller holds its lock for the volume around every method of `VolumeMerge`, and never while an act runs. At most one act of a volume is in flight. A `HelperGate` bounds the builds that run at a time across volumes.

| Stage | `status()` | What is done | Next | After a stop |
|---|---|---|---|---|
| planned | working, planned | The job is written. | The helper builds the merged file. | The build runs again. |
| built | working, built | The file is in place, with its size and digest. | The control plane makes a prepared row. | The register runs again. |
| registered | working, registered | The row exists. | The merged file is uploaded. | The upload runs again. |
| stored | ready | The store has the file. | `ready_merge` offers it to a seal. | It can be offered. |
| offered | ready | The caller has the offer. | `adopted`, `refused` or `not_taken`. | The list decides: the merged layer is in it (the job ends), or the run is whole (stored again), or else an error. |
| dropping | no job | The job is given up. | A clear if a row may exist, then the files go. | It goes on. |

The key that the upload answers must be 1 to 1,024 bytes without a control character, the form that a record takes. Another key counts as a failed try.

### A volume that moved

When the store answers that the volume moved to another holder, the caller calls `moved`. That answer is final. From then on `decide`, `commit` and `ready_merge` change no file, and `status()` is `NoJob`. `decide` answers `Moved`, so it plans no job and hands out no act. `commit` throws away the result of an act that was in flight, frees its place at the gate and answers `Moved`. `ready_merge` gives nothing. The job file and the merged file stay as they are. The waiters of `watch_status` are told once.

At a seal that the store answers with "moved", the caller calls `moved` and not `refused`, because `refused` removes the job file and the merged file.

The mark is kept in memory only, so the caller calls `moved` again after `take_up` for a volume that its record marks.

`watch_status` gives a handle that wakes a waiter when the status changes. It ends with an error when the `VolumeMerge` is dropped.

### How a job ends

The caller calls exactly one of `adopted`, `refused` or `not_taken` for each offer before any other change of the list.

- `not_taken`: the seal did not take the offer, and the caller still holds the volume. The job does not end. It is stored again.
- `adopted`: the job file goes. The merged file is a layer now and stays.
- `refused`: the caller no longer holds the volume. Both files go, and the control plane is not called.
- A cut of a layer of the run (`list_cut`), `drop_job`, a helper that finds a difference, an upload that finds the file differs from its size or digest, a refused register, or too many failed tries of one step: the job is dropped. A cut that takes no layer of the run keeps the job. A cut or a drop while the layer is offered is an error.
- A dropped job stays until its act in flight has ended. If the register was ever sent, it also stays until the clear gets an answer. The clear has no limit of tries.

`take_up` opens a volume after a start of the process. It needs the list before the list changes again. If the run is no longer whole in the list, the job is dropped. `decide` does the same for a job that is not offered. It also drops a planned job whose run now holds an unproven layer. A job file that cannot be read is an error. `discard` removes it on the caller's word. `discard` does not ask whose job it is: the job of another volume is dropped too, and the volume that the `OtherVolume` error names must take the job up to end it.

The caller holds at most one `VolumeMerge` per directory at a time. A second `take_up` in one process makes a new object, which discards the result of an act of the first.

`commit` answers `Discarded` for a result that it throws away: the job was dropped meanwhile, the act is of another object, or the result does not fit the stage. A merged file of an older object's job is not removed by it. `pinned_layers` names nothing for a dropped job, also while its build still runs; that build then fails or its result is thrown away.

## What the crate relies on

- The register and the clear can be sent again. A register that answers no means that there is no row.
- The build replaces what an earlier try left, and it does not go on after the process that started it has stopped.
- Every act is run or dropped. A dropped act counts as never run.
- A prepared row can outlive its job: the directory is lost with a boot before the clear was sent, or a discarded job file could not be read. The control plane must be able to remove such a row without this crate.

## Not done yet

- There is no real helper, control plane call or upload, and nothing calls the crate.
- The newest layer and a layer that holds a point are never in a run, so no merge lowers the mappings in those.
- A source read from the node's own file is merged with no proof of its bytes.
- It hands the size and the digest of the merged file to the upload and checks neither value itself. It checks only that the digest is 64 lower-case hex characters.
- It does not look at points again after the pick: the control plane refuses a register when it must.
- It does not decide when to run or how long to wait between tries.
- A discarded job file that could not be read may leave a merged file and a prepared row behind.
