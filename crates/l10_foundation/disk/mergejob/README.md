# pplx-space-disk-mergejob

`pplx-space-disk-merge` holds the steps of one volume's merge and starts no task or timer. This crate is the one task that runs those steps for many volumes and says when a volume's merge is stuck. Nothing calls it yet.

## What the caller gives

`ServedLists` says which volumes are served. For each it gives the directory, the list of layers, the fence number, whether the record marks the volume as moved, an `epoch`, a number that grows each time the volume is served anew, and an `ended` flag, one for each serving, that the caller sets when the serving ends. Its `changes` channel says when any of that changed. The caller also fills the merge's `Helper`, `Registry`, `Uploader` and `LayerIds`, and hands over one `HelperGate`.

`with_served` calls back under the lock that guards the volume's list, and the driver takes its own lock inside that call. So a caller may hold its list lock while it calls a method of `Driver`. The driver puts the result of an act back inside that call too, so a serving cannot end between the check of its flag and the write. It takes no other order of the two.

`Helper::build` and `Uploader::upload` must end their work when their future is dropped. The driver drops an act at its time limit, at a volume that moved, at a volume that left and at one that is served anew. A volume served anew is taken up again, and its alarm counts start again. A dropped act runs on until its task has really ended. Until then the driver takes up, decides and starts nothing for that volume, also for a next serving of it; other volumes go on. A dropped build keeps its place at the helper gate until it ends. With one place, no other volume builds until then. A `HelperProcess` kills its helper after that, and a later start of a helper waits until it is reaped, unless the runtime of the build was shut down (see `HelperProcess` below).

The driver also drops the act of a serving whose `ended` flag is set. An act whose task first runs after the flag is set is dropped unrun; one that already started goes on until the driver drops it. Such a serving that stays in the list is driven no more: no act, no try, no call, no file write and no alarm. The next serving needs a new flag; one that is given a set flag is not driven either.

The caller keeps the epoch of each serving it started and passes it with every call about that serving. `ready_merge` gives nothing for another serving than the driver holds. `adopted`, `refused`, `not_taken`, `list_cut` and `drop_job` refuse it with `OtherEpoch`, and with `NotTakenUp` when the driver holds none. `moved` refuses an earlier serving, and keeps a later one in mind until the driver looks at it, so it is not lost when it comes first.

Until the driver has looked at a new serving it still holds the one before. The `ended` flag closes that gap: once it is set, `ready_merge` gives nothing, the other calls refuse that serving with `ServingEnded`, and the answer of an act that is still in flight is not written. The caller sets the flag under the lock of `with_served`, before it starts the next serving, and makes its calls under that lock too, or a serving can end while a call runs. The driver only reads the flag and calls nothing back. A caller that does not set it can act on the job of the next serving until the driver looks at that one.

Before an ordinary detach the caller calls `Driver::detach`, under the lock of `with_served`. It drops the job, and from then on the driver plans no new one for that serving. It answers `Detach::NotYet` while a job is left, and until then the caller keeps the serving in the list and asks again: a sent register still needs its clear, which the driver repeats until it is answered. Asking again does not bring a retry forward. An offer must be answered first.

With no job left the answer is one of three, and the serving may end on all of them:

| Answer | The first caller |
|---|---|
| `Detach::Done` | Ends the serving. |
| `Detach::DoneClearRefused` | Ends the serving, does not take the prepared row as removed, notes the volume and has the row removed by other means. |
| `Detach::DoneClearUnknown` | Ends the serving, does not take the row as removed, notes the volume and has the row checked by other means. |

The control plane answers a clear with no when the row is not this serving's to remove. The merge then ends the job and, as a rule, the driver does not send that clear again. It does send it again when the merge could not write the job file after the answer, or got no result because the serving ended, and a later serving finds the job in the same directory. Each refusal that the driver hears is a WARN line with the volume, the merged layer and the reason.

The driver notes a row when it sends a register or a clear for it, or takes up a job that says a register was sent, by volume and merged layer. It notes a refusal the moment it hears it, and keeps both in memory across servings, moves, a new call of `run` and a volume that leaves the list and comes back. A note goes only when a clear of that same row is answered as done, when the record is seen to hold the row's layer, by `adopted` or in the list, or when the control plane refuses the only register ever sent for it: after one with no answer, which may still land, the note stays. So `DoneClearUnknown` is also the answer after a move that comes once a register was sent, answered or not; a refusal of the same volume comes first. A good clear of another row changes nothing, and a removal by other means is not seen, so later servings of the volume answer the same until the process ends. The notes belong to one `Driver`, so a process runs one driver. Memory grows by one note per row that never goes, also for volumes that left for good. A new process starts with none, so `Done` does not prove that no row is left.

A serving that ends before `detach` gave an answer other than `NotYet`, at a stop of the process or a forced detach, leaves the clear to whoever opens the same directory next; for a volume that never comes back the caller has to remove the row by other means.

A volume that comes back with a new directory leaves the job file, the merged file and any prepared row of its first serving behind. The driver reads only the new directory and calls no clear for the old job.

## What the driver does

`Driver::run` takes up each volume, with the moved flag, and then repeats decide, act and commit. `set_planning(false)` stops the planning of new jobs for all volumes, while open jobs go on; it is kept in memory only, so a caller that wants it off after a start of the process calls it before `run`. Volumes are asked fullest list first, but one whose build has waited an hour for the helper gate goes ahead of the others, the longest wait first, so that builds which never end cannot keep the gate from it. Acts of different volumes run side by side. Run one `run` per `Driver`.

Seals stay with the caller: `ready_merge` gives the offer, and the caller answers `adopted`, `refused` or `not_taken`. `list_cut`, `drop_job` and `moved` pass the merge's calls through.

`refused` says that the caller no longer holds the volume, so the driver plans no new job for that serving.

When the store answers that a volume moved, the caller calls `Driver::moved`, before any `refused`. Call `Driver::moved` before any other call for that volume. After a move, `refused`, `drop_job` and a `list_cut` that takes a layer of the run are refused with the merge's `DropAfterMove`, and a detach takes that error as done. `not_taken` is refused with `NotTakenAfterMove`, and `adopted` of the offered layer answers and writes nothing. `adopted`, `refused`, `not_taken`, `list_cut` and `drop_job` about a volume that the driver has not taken up yet answer `NotTakenUp`, moved or not.

| Case | Asked again |
|---|---|
| A step succeeded | At once |
| The job could not be taken up | After 1 minute, doubled with each failure in a row, at most 15 |
| A build, a register or an upload failed or had no answer in time | After 1 minute |
| A clear failed or had no answer in time | After 1 minute, doubled with each failure, at most 15 |
| A drop was counted | After 1 minute, doubled with each drop in a row, at most 15 |
| No run, unproven layers, an offer waits, or a build gained too little | At the next change |
| The helper gate is full | When an act of this call of `run` ends, at the next change, or after 1 minute |

A job that the merge gives up counts as a drop. One that the caller drops with `drop_job` or `refused`, one whose run left the list and one whose build gained too little do not count.

A list above 64 layers is never given up. A list of 64 layers or fewer gets no new job with the default settings, and a job it already has ends after its tries. A clear that is owed is repeated until it is answered, however short the list. A panic inside an act ends that act only and frees its place at the gate. In a build, a register or an upload it counts as a try.

The task wakes for a change, a call of the caller, the end of an act, a retry that is due, an alarm that holds and, for a volume whose current serving has not ended, the time limit of a dropped act that goes on. While an act of an earlier call of `run` goes on for such a volume, it also wakes each second. It wakes for nothing else. A save that wrote nothing adds no layer and must not send a change, so it wakes nothing: no pick, no job and no file write.

| Act | Time limit |
|---|---|
| Build, upload | 1 hour |
| Register, clear | 1 minute |

The driver sets these limits by dropping the act's future; the merge crate has none of its own. Only a build holds a place at the helper gate, so a hung upload holds back its own volume only.

## The helper process

`HelperProcess` is a `Helper` that builds in a process of its own: it runs `program args.. merge-layers`, which must call `confine_helper` before it reads the request: the starter does not call it. That call makes the helper end with the process that started it, ask the host to kill it first when memory is short (where that cannot be set, it says so on stderr and builds all the same), limit its data memory (`MemoryLimit`) and hold the lock of the volume's directory while it lives. A program that skips the call gets none of these. If `confine_helper` returns an `Err`, the program must end as failed, with nothing built. Nothing of the starter's own environment is passed on. Its variables are set in this order, a later one over an earlier one of the same name: `TOKIO_WORKER_THREADS=2`; those that the caller names; the pace variables, if `with_pace` was used; and `PPLX_MERGE_HELPER_DIRECTORY`, `PPLX_MERGE_HELPER_DATA_LIMIT` and `PPLX_MERGE_HELPER_PARENT`, which the starter sets. Its starter refuses, as `NoRoom`, a build that may add more than the ceiling of `Room` or could leave less than its reserve free. It looks at the free space once a second while a helper runs, and ends one, also as `NoRoom`, when less than the reserve is free. It ends a helper that reads and writes nothing for too long (`STALL_LIMIT` unless set): a wait for the lock of the folder counts, and where `/proc/<pid>/io` cannot be read, no helper is ended for this. It reports a build that was refused memory, as at its limit, as `OutOfMemory`; one that the host's memory killer ends is `Failed`. Dropping the act kills the helper. A helper of the process that is asked for later waits until that one is reaped; a start that is already past this wait is not held. The starter resolves the path of the folder once for each build, and the helper and the cleanup after it use what it resolved to, so a link that changes during a build does not move their work. The job itself goes on using the path that the caller gave, and a resolved folder that is renamed or replaced is not followed. A caller that is about to unmount or delete a volume's folder calls `end_helper`, which returns once the helpers of the folder are reaped. They are those of the folder that the path names, and those that were started with the same spelling of the path. Until an `open_helper`, none starts in those folders, and none is started by the path that was ended, whatever it names by then. All this is of the helpers of the process that calls: it does not know those of another. `open_helper` lifts the ends asked before it by the same spelling, or by a path that still names the folder it ended; where an end found no folder, also by a path that reaches what its spelling names by then. It first waits until the helpers of those ends are reaped. A path that was only used to start a helper neither holds an end nor lifts one by itself. A link that changed, or a folder that is gone, is found only by a spelling that a running helper was started with, or that an end was asked by, and a folder that was renamed is not followed. Every wait for a reap above holds while the task that watches the helper lives, that is, while the runtime of the build is not shut down. When it is shut down, the helper is sent `SIGKILL` and is not waited for, so `end_helper`, `open_helper` and a later start can go on before its process has exited; a helper that is being started just then may be sent it only after that. A temporary file that a helper left is removed only with the lock of the folder. Linux only.

## The alarm

One ERROR line and one count of the metric `space_volume_merge_stuck`, when

- the list has 200 layers or more, or
- 3 jobs in a row were dropped and the list is above 64 layers. A refused list version counts as a drop, although the job is kept for its next try, or
- an act that the driver dropped before its time limit has not ended when that limit, counted from its start, is over. An act that was not dropped before and blocks past its limit does not raise this.

It is sent again every 15 minutes while it holds, and at once when its reason changes. A merge that the record adopted, also one that lands after its job was dropped, clears the count of drops. The metric is tagged with `reason` only. The line carries the volume, the layer count and the reason.

| Reason | Meaning |
|---|---|
| `stops` | Tries ran out with no answer, or no failure is known to this process. |
| `clear_waits` | The clear of a dropped job gets no answer. |
| `mismatch` | The merged file differs from the run, or from its size or digest. |
| `points` | A register was refused, or a list of 200 layers or more has no run to merge. |
| `list_version` | A register answered another list version than the job holds. |
| `no_digest` | The digest of layers of the run is not known, or a layer of the list has a digest of a wrong form. |
| `helper` | The build failed or ran past its limit, it waits for the gate, or an act panicked. |
| `upload_refused` | The store refused the merged file for good; the job is held. |
| `store` | A call to the record or the store failed, the job or the list could not be used, or an offer is not taken. |
| `old_act` | A dropped act has not ended within its time limit, and the volume waits for it. |

The counts are in memory. After a start of the process only the layer count or a dropped act that goes on raises the alarm, until jobs are dropped again. A volume that moved raises none.
