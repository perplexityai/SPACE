# pplx-space-disk-merge

A sandbox disk is a list of layers. Each seal adds one, so the list grows. A merge writes several neighbor layers again as one layer and makes the list shorter.

This crate holds three parts of that: `pick_run`, which picks the layers to merge, `VolumeMerge`, which carries the merge of one volume through its steps and survives a stop of the process at any point, and the steps of the helper process around the build (`run_helper`). It starts no thread, timer, runtime or process, and it makes no call over the network. The caller gives it the list of layers and fills the traits `Helper`, `Registry`, `Uploader` and `LayerIds`.

For each layer the caller also gives the mappings in the layer's index and, if the store's row has one, the SHA-256 of the whole layer file as 64 lower-case hex characters. At the plan and at a build request, a digest of another form, a layer with neither a file nor a key, and mappings that sum past a `u64` are errors, and nothing is written. The build request carries both values for each layer of the run.

## The pick

The caller's list says for each merged layer the other ids that it answers to (`stands_for`). The build request passes them on, so a merged layer can be in a later run, or lie under one.

`pick_run` is a pure function. It takes the list of layers, oldest first, and the settings. For each layer it needs the id, the size of the layer's file in bytes, the mappings in its index, whether the layer holds a point, and whether it is unproven. A layer holds a point when a checkpoint of the sandbox names it, so that a rollback can cut the list back to that layer; a merge leaves such a layer as it is. It returns the ids of the picked run, oldest first, with the position of the first one, the sum of its mappings and which start gave it, or nothing.

A layer is unproven when its digest is not known, even when its file is on the node. Such a layer is never merged. A digest that is not known is `None`, never an empty string; an empty string is refused. When there is no run only because of that, `decide` answers `Unproven` and names the layers of the run it would have taken.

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

`decide` adds one rule, as `pick_run` does not know the ids: no run has as its newest layer one that already answers to 15 other ids. The merged layer answers to that layer's id and to each of those, and a layer file holds at most 15. Such a layer can still be in a run below its newest layer.

A list of more than 255 layers, an id that is in the list twice, mappings that sum past a `u64`, and bad settings are errors.

### A run that gains too little

The build request of a list of `start_above` layers or fewer says, when `mappings` is set, how many mappings the run has and how many per cent fewer the merged layer must have. The helper counts the mappings of its plan, asks `gains_enough`, and answers `LowGain` without writing a file when the gain is too small. The job then ends, and `commit` answers `HeldBack`. While the list has the same ids in the same order, `decide` plans no job and answers `HeldBack`. Any other list forgets this. It is kept in memory only: after a restart the run is planned once more, and a plan copies no bytes. A list of more than `start_above` layers is merged for its count, whatever the gain.

## The job

A volume has at most one job. It names the volume, the ids of the run and the id of the merged layer. `LayerIds` must never give an id twice: the merged file is named by it, so a repeat could overwrite a file that was kept. The job is one file, `merge-job.json`, in the volume's directory. The merged layer's file, `merge-<id>.layer`, is in the same directory. The file is not synced: the directory is not meant to outlive a boot of the machine, and the job goes with it.

The job writes and removes four names there: `merge-job.json`, its temporary file `merge-job.json.tmp`, `merge-<id>.layer` and `merge-<id>.layer.tmp`. No layer of the list may have its file under one of them, whether or not it is in the run. `decide`, and a `take_up` that finds a job and no mark of a move, refuse such a list, and a list with a file name that is not plain, with `SourceNameTaken` before they write or remove anything. The calls that get no list, `discard` among them, cannot check this: they can overwrite or remove a file under one of these names, so the caller gives no layer such a name while a job is open.

Each move has three parts.

1. `decide` is short. It gives the next act, or says why there is none. With no job it picks a run and writes a new job.
2. `Act::run` runs with no lock held. A build and an upload are long. A register and a clear are one call each.
3. `commit` is short. It puts the result into the job. It throws away a result that came after the job was dropped or the volume moved.

The caller holds its lock for the volume around every method of `VolumeMerge`, and never while an act runs. At most one act of a volume is in flight. A build act can outlive its object, so the process also keeps which directories have one that is neither run to its end nor dropped. While one does, an object of the same directory answers `InFlight`, hands out no act and removes no merged file; a cancelled or panicked build drops its act and frees the directory. This does not reach another process, or a helper that outlives its starter. A `HelperGate` bounds the builds that run at a time across volumes.

| Stage | `status()` | What is done | Next | After a stop |
|---|---|---|---|---|
| planned | working, planned | The job is written. | The helper builds the merged file. | The build runs again. |
| built | working, built | The file is in place, with its size and digest. | The control plane makes a prepared row and answers the list version. | The register runs again. |
| registered | working, registered | The row exists. | The merged file is uploaded. | The upload runs again. |
| held | no job | The store refused the merged file for good. | Nothing: the file and the row stay, until the job is dropped. | It stays held. |
| stored | ready | The store has the file. | `ready_merge` offers it to a seal. | It can be offered. |
| offered | ready | The caller has the offer. | `adopted`, `refused` or `not_taken`. | The list decides: the merged layer is in it (the job ends), or the run is whole (stored again), or else an error. |
| dropping | no job | The job is given up. | A clear if a row may exist, then the files go; the merged file of a job that was offered stays. | It goes on. |

The answer to a register carries the new version of the volume's list of layers. The job file keeps that number, and the offer carries it, because the caller's record needs it to adopt the merged layer. The number is only ever the one in the answer. An answer without it counts as a failed try; the row may exist, so a job that is dropped after it is still cleared. A repeat of the register gets the same number: that is the control plane's contract. When the job file already holds a number and an answer carries another one, the answer is refused by name with both numbers, the saved number stays and the job is kept. The try counts, so after the last try the job is dropped and cleared as after any failed step. With no number saved there is nothing to compare. A job file of a job past its register that has no number is broken.

The key that the upload answers must be 1 to 1,024 bytes without a control character, the form that a record takes. Another key counts as a failed try.

### A volume that moved

When the store answers that the volume moved to another holder, the caller calls `moved`. That answer is final. The list of the volume may name the merged file, so from then on no call of a `VolumeMerge` removes or rewrites a file, and `status()` is `NoJob`. The job file and the merged file stay as they are. The waiters of `watch_status` are told once.

| Call after a move | What it does |
| --- | --- |
| `decide` | Answers `Moved`: no job and no act. |
| `commit` | Throws away the result of the act that was in flight, frees its place at the gate and answers `Moved`. |
| `ready_merge` | Gives nothing. |
| `adopted` | Answers for the offered layer of the job and writes nothing, so a repeat is answered again, and a later `take_up` without the mark ends the job. For another layer, or with no offer, it is the error `NotOffered`; so is a repeat of an `adopted` made before the move, which left no job. |
| `refused`, `drop_job` | The error `DropAfterMove`. |
| `not_taken` | The error `NotTakenAfterMove`. |
| `list_cut` | A cut of a layer of the run is the error `DropAfterMove`, also with an offered job. Another cut is answered and writes nothing. |
| `discard` | The error `DropAfterMove`. It has no object, so the caller passes it the mark. |
| `take_up` | With the mark, answers `TakeUp::Moved`. |

`drop_job` is refused also when there is no job, and a detach takes that error as done. The caller records the move before it changes anything else, and calls `moved`.

Nothing here removes the job file, the merged file or a prepared row after a move. The job file and the merged file left on the node are for a sweep of old volume directories on the node, and a prepared row of an older serving number is for the planned removal job of the control plane. Neither is in the tree.

An act that was handed out before still runs, and the mark does not reach its helper. A build is handed out only for a job that has offered nothing.

At a seal that the store answers with "moved", the caller calls `moved` and not `refused`, because `refused` before `moved` ends the job and removes its job file.

The mark is kept in memory only. After a start of the process, the caller tells `take_up` that its record marks the volume. `take_up` then reconciles nothing, changes no file and answers `TakeUp::Moved`, and the object is as after `moved`. `discard` takes the same mark. The job file is still read, so a broken file or the job of another volume is still an error.

`watch_status` gives a handle that wakes a waiter when the status changes. It ends with an error when the `VolumeMerge` is dropped.

### How a job ends

The caller calls exactly one of `adopted`, `refused` or `not_taken` for each offer before any other change of the list.

- `not_taken`: the seal did not take the offer, and the caller still holds the volume. The job does not end. It is stored again.
- `adopted`: the job file goes. The merged file is a layer now and stays.
- `refused`: the caller no longer holds the volume. The job file goes, the merged file stays, and the control plane is not called.
- A seal can have taken an offer although the caller's list does not show it. So the job file records that the layer was offered, and that stays through `not_taken`, `take_up` and `discard`. Such a job, when it is dropped, is cleared as any other and its job file goes, but its merged file stays. A job file of version 4 without the record is broken, and so is an offered job whose record says that nothing was offered.
- A cut of a layer of the run (`list_cut`), `drop_job`, a helper that finds a difference, an upload that finds the file differs from its size or digest, a refused register, or too many failed tries of one step: the job is dropped. A cut that takes no layer of the run keeps the job. A cut or a drop while the layer is offered is an error. So is a drop, or a cut of the run, after the volume moved.
- `decide` writes a try into the job before it hands out a build, a register or an upload. So a try that ends the whole process counts too, and a stop of the process while such an act is in flight costs one try. A step that succeeds starts the count again, and so does a drop, for the clears. When a step has had all its tries, `decide` drops the job.
- A dropped job stays until its act in flight has ended. If the register was ever sent, it also stays until the clear gets an answer. The clear has no limit of tries.

`take_up` opens a volume after a start of the process. It needs the list before the list changes again, and whether the volume moved. If the run is no longer whole in the list, the job of a volume that did not move is dropped. `decide` does the same for a job that is not offered. A dropped job whose merged layer is in the list, after an offer that was given back had landed, is forgotten by `decide` with no clear, and its file stays. So is a stored job that had offered it: `decide` answers `Adopted`, and its file stays. For a job that never offered it, the list is the error `MergedNotOffered`. It also drops a planned job whose run now holds an unproven layer. A job file that cannot be read is an error. `discard` removes it on the caller's word, unless the caller says that the volume moved. A file of an older version, 1, 2 or 3, is refused as of an unknown version and no file changes: it and its merged file stay until such a `discard`, which removes the job file only. `discard` does not ask whose job it is: the job of another volume is dropped too, and the volume that the `OtherVolume` error names must take the job up to end it.

Before a rollback to a build that writes version 1, 2 or 3, finish or give up every open job with the new build, wait until its job file is gone (`drop_job` and `discard` only start that, and a sent register still needs its clear answered), and then call `decide` for that volume no more: the older build cannot read version 4, and its `discard` removes the job file and can leave a merged file and a prepared row behind. The job file of a volume that moved stays. `pplx-space-disk-mergejob` calls `decide` itself: stop its planning with `Driver::set_planning(false)` first, and keep the driver running until the job files are gone. A stored job waits for a seal to take its offer, and a held one for `drop_job`.

The caller holds at most one `VolumeMerge` per directory at a time. A second `take_up` in one process makes a new object, which discards the result of an act of the first. While a build act of the first lives, the new one waits for it. That wait covers builds only: a register or an upload of the first does not hold the directory, so the new one can hand out the same call while the old one runs. A `discard` that removes a job file it cannot read does not stop a build that still runs, whose merged file can then be left with no job.

`commit` answers `Discarded` for a result that it throws away: the job was dropped meanwhile, the act is of another object, or the result does not fit the stage. A merged file of an older object's job is not removed by it. `pinned_layers` names nothing for a dropped job, also while its build still runs; that build then fails or its result is thrown away.

## Files that nothing names

A dropped, refused or moved job can leave a merged file behind. `sweep_merged_files` asks the caller about each merged file and temporary file in a volume's directory, by the id of its layer, and removes those the caller answers `Named::No` for. It keeps the files of the job's run and merged layer without asking, and keeps every file when the job file cannot be read. `sweep_temporary_files` removes the temporary files that helpers left, and nothing while a helper holds the directory's lock. Nothing in the tree calls either yet.

## The helper process

`Helper::build` is to be filled by a caller that starts a process with the subcommand `merge-layers`. This crate holds what the process does around the three steps on layer files (`run_helper`, over the trait `LayerFiles`) and what the starter reads back (`build_outcome`).

### Request and answer

The request is one JSON document of at most 4 MiB, written by `write_request` and read by `read_request`. How it gets to the process is for the code that starts it.

```json
{"version":1,"directory":"/volumes/a","run":[{"id":"00000000-0000-0000-0000-000000000001","size":4096,"mappings":3,"digest":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","file":"1.layer","key":null},{"id":"00000000-0000-0000-0000-000000000002","size":4096,"mappings":2,"digest":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","file":null,"key":"layers/2"}],"merged":"00000000-0000-0000-0000-000000000009","file":"merge-00000000-0000-0000-0000-000000000009.layer","under":null,"under_stands_for":[],"stands_for":["00000000-0000-0000-0000-000000000002"],"least_gain":{"run_mappings":5,"per_cent":20}}
```

`mappings` is `null` when they are not known. `under_stands_for` and `stands_for` are the other ids that the layer under the run and the merged layer answer to. `name_by_piece_list`, left out when off, asks for the SHA-256 of the merged file's piece list as its digest.

A request is refused for another version or an unknown field; a run of fewer than 2 or more than 254 layers; an id that is in the run twice; a merged id that is in the run or equal to `under`; an `under` that is in the run; a `file` that is not the merged file's name, `merge-<merged>.layer`; a source's `file` that is not a plain name of at most 255 bytes; a source's `file` or a `key` that an earlier layer of the run has; a source's `file` that is the merged file's name or its temporary name; a source with neither `file` nor `key`; mappings that sum past a `u64`; a `least_gain` for a run with a layer of unknown mappings; a `run_mappings` that is not the sum of the mappings of the run; a digest that is not 64 lower-case hex characters; and a `per_cent` outside 1 to 100. The helper renames onto `file` and removes it, so no other name is taken there. Two layers that read one file would give a wrong merged layer that the compare cannot find, as it reads the same sources.

The answer is one line of JSON, written last:

```json
{"version":1,"outcome":"built","size":8192,"digest":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}
```

The other answers are `{"version":1,"outcome":"mismatch"}`, `{"version":1,"outcome":"low_gain","mappings":5}` `{"version":1,"outcome":"unmergeable","reason":"..."}`, `{"version":1,"outcome":"no_room","reason":"..."}` and `{"version":1,"outcome":"failed","reason":"..."}`. A reason is at most 512 bytes and holds no control character.

| Exit code | Constant | Answer | What the starter makes of it |
|---|---|---|---|
| 0 | `EXIT_BUILT` | `built` | `Built` |
| 1 | `EXIT_FAILED` | `failed`, or none | `Failed` |
| 2 | `EXIT_BAD_REQUEST` | `failed` | `Failed` |
| 10 | `EXIT_MISMATCH` | `mismatch` | `Mismatch` |
| 11 | `EXIT_LOW_GAIN` | `low_gain` | `LowGain` |
| 12 | `EXIT_UNMERGEABLE` | `unmergeable` | `Unmergeable` |
| 13 | `EXIT_NO_ROOM` | `no_room` | `NoRoom` |

`Built`, `Mismatch`, `LowGain`, `Unmergeable` and `NoRoom` need both the exit code and the last line that is not empty. All else is `Failed`, also a killed process and an answer of more than 64 KiB. So one wrong exit code alone neither drops a job for good nor makes a file count as built.

### The order of the steps

1. Check the request again. The directory must exist.
2. Remove the temporary file `<file>.tmp`.
3. Open each layer of the run, oldest first. Each must have a digest, and the opened file, whether the node's own or fetched from the store, must have that digest, of the whole file or of its piece list. This reads the run once more. A run with a layer of virtual size 0, or with layers of different virtual sizes, is answered `unmergeable`.
4. With `least_gain`: plan. When the plan gains too little, remove a file under the final name and answer `low_gain`. Nothing is built.
5. Build under the temporary name, with `output_bound` of the run held on the disk: the sizes of its files, 16 bytes a mapping more (the size of the file again for unknown mappings) and 64 KiB. A disk that cannot hold that is answered `no_room`.
6. Sync the temporary file and ask the kernel to drop its cached pages.
7. Compare with the run. On a difference, remove the temporary file and a file under the final name, and answer `mismatch`.
8. Read the temporary file once for its size and SHA-256, and once more for its piece list when the request asks for that name.
9. Rename it to the final name and sync the directory.

A failure in steps 5 to 9 removes the temporary file. If only the sync of the directory fails, the file is already under its final name; the answer is `failed` and the next try replaces it.

A repeat does every step again. It removes a temporary file that a killed process left, and its rename replaces a file under the final name. A dropped job removes both files, but not the merged file of a job whose layer was offered.

The work of `Helper::build` must end when its future is dropped. A build that goes on after its act is gone could remove or rewrite a merged file that was offered meanwhile.

Not here: the code that starts the process.

## The layer files

`EngineFiles` is the `LayerFiles` over the sealed layer files of the node. The steps run on a runtime that the files make for themselves, so no task of a runtime may call it.

- A layer is opened from the node's own file that the request names, inside `directory`, and a symbolic link is not followed. There is no store client here, so a run with a layer that has no file on the node is refused.
- The engine opens each layer of the run with the id and the file size that the request gives for it, and refuses a file that has others. The compare opens the merged file with what was kept when it was written, so it takes no other file.
- The merged layer is written by the engine, with `merged` as its layer id and `under` as its parent. The trailer of the oldest layer of the run must name `under`, or, when there is an `under`, an id of `under_stands_for`; else nothing is written. Each other layer of the run must name as its parent the layer before it in the run, or an id that that layer answers to. The first id of `stands_for` must be that of the newest layer of the run, and that layer must answer to the ids that follow it. A user tag that is not one of stand-ins names no ids; a tag that starts as one and does not parse is an error. The user tags of the run are not carried over.
- The compare refuses a merged layer that does not have a record for exactly the sectors that have one in some layer of the run, nor one whose index, as it lies on the disk, has a record past the virtual size, nor one whose trailer names other stand-ins than it was written with, and then reads every byte of the virtual disk.
- A build and a compare each have up to 8 reads out at once (`with_reads_in_flight`). `with_rate_cap` caps the bytes a second that are read and written in the layer files. `EngineFiles::new` also reads both from `PPLX_MERGE_HELPER_READS_IN_FLIGHT` (1 to 8) and `PPLX_MERGE_HELPER_MIB_PER_SECOND` (0 or unset is no cap).
- `with_read_ahead` asks the kernel to read ahead in the files of the run during the copy. It is off unless set.

No test cuts the power. That the merged file is whole after a loss of power rests on the sync of the file and of its directory.

## What the crate relies on

- The register and the clear can be sent again. A repeat of a register gets the same list version. A register that answers no means that there is no row.
- A clear is final. The control plane keeps the merged layer's id as cleared, also when it had no row for it, and refuses a register of that id that arrives later.
- The build replaces what an earlier try left, and it does not go on after the process that started it has stopped.
- Every act is run or dropped. A build, a register or an upload that is dropped counts as a try.
- No two layers of a list have one file or one key. The helper refuses a run with two such layers.
- A prepared row can outlive its job: the directory is lost with a boot before the clear was sent, or a discarded job file could not be read. The control plane must be able to remove such a row without this crate.

## Not done yet

- `HelperProcess` of `pplx-space-disk-mergejob` starts the helper, and no program in the tree uses it yet. The helper cannot merge a run with a layer that is only in the store. There is no real control plane call or upload. Only `pplx-space-disk-mergejob` calls the crate, and nothing calls that.
- The newest layer and a layer that holds a point are never in a run, so no merge lowers the mappings in those.
- A source file is hashed once, before the build. A change of its bytes after that is not seen, as the compare reads the same file.
- The job hands the size and the digest of the merged file to the upload and checks neither value itself. It checks only that the digest is 64 lower-case hex characters.
- A planned job whose run gained a point is dropped before a build is handed out. After that it does not look at points again: the control plane refuses a register when it must, and the caller takes no offer whose run holds one.
- It does not decide when to run or how long to wait between tries; `pplx-space-disk-mergejob` does.
- The merged file of an offered job that is dropped stays on the node until a caller of the sweep removes it. Nothing calls the sweep yet.
- A discarded job file that could not be read may leave a merged file and a prepared row behind. So does a `discard` by a build older than the job file, which reads it as of another version.
