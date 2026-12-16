//! The `DrainNode` handler: seal or cancel, read, plan, start and report.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::planner::*;
use crate::activation_seal::ActivationSealStatus;
use crate::proto::drain_node_request::{Cancel, Drain, Op};
use crate::proto::drain_node_response::{Result as DrainResult, RetiredPod, SealedEmpty};
use crate::proto::{
    CancelResult, DrainBlocked, DrainEvacuated, DrainNodeRequest, DrainNodeResponse, DrainPending,
    DrainReport, PreviewDrainNodeRequest, PreviewDrainNodeResponse,
};
use crate::service::*;

/// How long one call may spend reading node-manager's whole orphan
/// inventory, so a slow node-manager is reported `blocked` after a bounded
/// wait rather than holding the call. The drain's work goes on between
/// calls.
pub(super) const ORPHAN_INVENTORY_DEADLINE: Duration = Duration::from_secs(20);

/// How long a call waits before asking a busy orphan inventory again.
const ORPHAN_INVENTORY_BUSY_RETRY: Duration = Duration::from_millis(200);

const UNRECORDED_SNAPSHOTS: &str =
    "its cache holds user snapshots missing from the artifact registry";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InventoryMode {
    Live,
    Diagnostic,
}

#[derive(Clone, Copy, Debug)]
enum EvidenceError {
    OrphanInventoryIncomplete,
    NodeReadFailed,
    RecheckRequired,
}

impl EvidenceError {
    fn mark(self, mut status: Status) -> Status {
        use pplx_space_rpc_contracts::drain_node_signals::*;
        let value = match self {
            Self::OrphanInventoryIncomplete => PREVIEW_ORPHAN_INVENTORY_INCOMPLETE,
            Self::NodeReadFailed => PREVIEW_NODE_READ_FAILED,
            Self::RecheckRequired => PREVIEW_RECHECK_REQUIRED,
        };
        status.metadata_mut().insert(
            PREVIEW_EVIDENCE_ERROR_METADATA,
            tonic::metadata::MetadataValue::from_static(value),
        );
        status
    }

    fn node_status(status: Status) -> Status {
        if status.code() == tonic::Code::Internal {
            Self::NodeReadFailed.mark(status)
        } else {
            status
        }
    }
}

/// What one pass of the drain read and decided.
pub(super) struct DrainPass {
    pub(super) plan: DrainPlan,
    /// The ids of the rows it read.
    pub(super) rows: BTreeSet<String>,
    /// When each row it read entered its status, in Unix seconds: the
    /// `since` of the row's pending entries.
    pub(super) entered: BTreeMap<String, Option<u64>>,
    /// The ids of the rows it read that are warm-pool members: their
    /// pending entries say so.
    pub(super) pool_members: BTreeSet<String>,
}

/// What every pass reads ([`SandboxManagerService::read_plan_reads`]).
pub(super) struct PlanReads {
    pub(super) rows: Vec<DrainRow>,
    /// When each row entered its status, by id, in Unix seconds.
    pub(super) entered: BTreeMap<String, Option<u64>>,
    pub(super) inputs: PlanInputs,
}

impl PlanReads {
    /// The reads with the drain's `work` to plan from. A pass reads the work
    /// before the rows; a full preview's confirm pairs the first rows with a
    /// disk reading taken after them, then re-reads the rows and requires
    /// them unchanged ([`SandboxManagerService::finish_full_preview`]).
    pub(super) fn with_work(mut self, work: DrainWork) -> Self {
        self.inputs.running = work.running;
        // Full previews require a successful read before reaching this fallback.
        self.inputs.disk_headroom = work.disk_headroom.unwrap_or(Some(0));
        self
    }
}

/// The drain's own work in flight and the cache disk's headroom, read before
/// a pass reads the rows ([`SandboxManagerService::read_drain_work`]); a full
/// preview's confirm replaces the headroom with a reading taken after its
/// orphan walk. It has no default, so a pass can't plan without it.
#[derive(Clone, Debug)]
pub(super) struct DrainWork {
    /// The drain's work in flight in this process, with what each action
    /// reserves.
    pub(super) running: BTreeMap<String, RunningAction>,
    /// The bytes of cache disk the drain may commit to new snapshots
    /// ([`drain_disk_headroom`]); `None` when the node admits cache
    /// allocations without measuring.
    pub(super) disk_headroom: Result<Option<u64>, Arc<DiskReadError>>,
}

impl SandboxManagerService {
    /// One call at a time: a call that arrives while another is in progress
    /// fails at once with `Aborted` and changes nothing. A call ends within
    /// the drain's call timeout; one that runs out answers
    /// `DeadlineExceeded`, and the next call starts over.
    pub(in crate::service) async fn drain_node(
        &self,
        request: Request<DrainNodeRequest>,
    ) -> Result<Response<DrainNodeResponse>, Status> {
        self.authorize_peer(&request, "DrainNode", ALLOW_NODE_DRAIN)?;
        let DrainNodeRequest { generation, op } = request.into_inner();
        let op = op.ok_or_else(|| {
            Status::invalid_argument("a DrainNode call needs an op: drain or cancel")
        })?;
        let _call = self.drain_actions.enter_call()?;
        let timeout = self.drain_actions.call_timeout;
        let answer = tokio::time::timeout(timeout, async {
            match op {
                Op::Drain(Drain {
                    evacuate,
                    worker_id,
                }) => {
                    if let Some(expected) = worker_id.as_deref()
                        && !self
                            .local_node_id
                            .is_some_and(|node| node.to_string() == expected)
                    {
                        return Err(Status::failed_precondition("drain names another worker"));
                    }
                    let first = self.begin_drain(generation, evacuate)?;
                    self.drain_actions.set_cleanup_generation(
                        (evacuate
                            && worker_id.is_some()
                            && self.node_managed_by == Some(NodeManagedBy::Kubernetes))
                        .then_some(generation),
                    );
                    let empty_before = self.drain_actions.cleaning(generation)
                        && first.in_flight.is_empty()
                        && first.producers_in_flight.is_empty()
                        && self.drain_actions.running().is_empty()
                        && self.sealed_store_empty(generation).await;
                    let orphans = self.read_orphan_inventory().await;
                    let scans = DrainScans {
                        blocked: orphans.blocked,
                        orphan_dirs: orphans.dirs,
                    };
                    let work = self.read_drain_work().await;
                    let idle = work.running.is_empty();
                    let report = self.finish_drain(generation, &first, scans, work).await;
                    let finished = report.pending.is_empty() && report.blocked.is_empty();
                    let history = if finished {
                        self.retired_drain_pods(generation).await
                    } else {
                        None
                    };
                    let history_read = history.is_some();
                    let (retired_pods, completed_disposals) = history.unwrap_or_default();
                    // Don't certify the pass that *became* empty. The next
                    // pass must see quiescence before the first inventory page.
                    let sealed_empty = if empty_before
                        && idle
                        && orphans.empty_walk
                        && history_read
                        && report.evacuated.is_empty()
                        && self.sealed_store_empty(generation).await
                        && self.activation_seal.status() == first
                        && self.drain_actions.running().is_empty()
                    {
                        self.empty_worker_identity(completed_disposals).await
                    } else {
                        None
                    };
                    Ok(DrainNodeResponse {
                        generation,
                        sealed_empty,
                        result: Some(DrainResult::Drain(report)),
                        retired_pods,
                    })
                }
                Op::Cancel(Cancel {}) => Ok(DrainNodeResponse {
                    generation: self.cancel_drain(generation)?,
                    sealed_empty: None,
                    result: Some(DrainResult::Cancel(CancelResult {})),
                    retired_pods: self
                        .retired_drain_pods(generation)
                        .await
                        .unwrap_or_default()
                        .0,
                }),
            }
        })
        .await
        .map_err(|_| {
            Status::deadline_exceeded(format!(
                "the DrainNode call under generation {generation} didn't finish within {}s",
                timeout.as_secs()
            ))
        })?;
        answer.map(Response::new)
    }

    async fn sealed_store_empty(&self, generation: u64) -> bool {
        self.storage(move |db| {
            crate::db::read::sealed_store_empty(db, generation)
                .map_err(|e| Status::internal(format!("check sealed inventory: {e}")))
        })
        .await
        .unwrap_or(false)
    }

    async fn empty_worker_identity(
        &self,
        completed_disposals: Vec<RetiredPod>,
    ) -> Option<SealedEmpty> {
        let boot = tokio::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .await
            .ok()?;
        let id = boot.trim().parse::<uuid::Uuid>().ok()?;
        (!id.is_nil()).then_some(SealedEmpty {
            worker_id: self.local_node_id?.to_string(),
            boot_id: id.to_string(),
            completed_disposals,
        })
    }

    async fn retired_drain_pods(
        &self,
        generation: u64,
    ) -> Option<(Vec<RetiredPod>, Vec<RetiredPod>)> {
        let jobs = self
            .storage(move |db| {
                crate::db::read::retired_drain_pods(db, generation)
                    .map_err(|e| Status::internal(format!("list retired pods: {e}")))
            })
            .await;
        match jobs {
            Err(error) => {
                tracing::warn!(%error, "could not report retired pods");
                None
            }
            Ok(jobs) => {
                let mut hints = Vec::new();
                let mut completed = Vec::new();
                for (job, confirmed) in jobs {
                    let (Some(pod), Some(execution)) = (job.retired_pod, job.execution_generation)
                    else {
                        continue;
                    };
                    let identity = RetiredPod {
                        sandbox_id: job.sandbox_id.to_string(),
                        execution_generation: execution.get(),
                        pod_uid: pod.uid.to_string(),
                        route_activation_id: pod.route.to_string(),
                    };
                    if confirmed {
                        completed.push(identity.clone());
                    }
                    hints.push(identity);
                }
                Some((hints, completed))
            }
        }
    }

    /// A drain call's seal: under `generation`, and evacuating under it from
    /// now on when `evacuate` says so. The seal as it stands then.
    ///
    /// The seal row is written under a state-writer lease, so a restart
    /// handoff waits for the write, and its successor reads the row it left.
    /// Once a handoff has begun the call changes nothing and answers that
    /// it be retried on the successor. Only the write holds the lease: the
    /// call's reads and the work it starts don't.
    pub(super) fn begin_drain(
        &self,
        generation: u64,
        evacuate: bool,
    ) -> Result<ActivationSealStatus, Status> {
        let seal_writer = self.state_writer_lease("DrainNode")?;
        self.activation_seal.seal(&self.db, generation)?;
        drop(seal_writer);
        if evacuate {
            self.drain_actions.evacuate(generation);
        }
        Ok(self.activation_seal.status())
    }

    /// Cancel `generation`: unsealed, and the evacuating cleared with it.
    /// Nothing is started, stopped or handed back, so the answer comes at
    /// once: the tombstone, the generation at or below which the node now
    /// refuses seals. The cancel writes the seal row under a state-writer
    /// lease, as [`Self::begin_drain`] does: a successor that read the row
    /// sealed is never answered done by its predecessor's cancel. A cancel
    /// refused there still stops this process evacuating, in memory, so a
    /// drain suspend queued on a started sandbox's locks leaves it running;
    /// the successor starts evacuating nothing.
    pub(super) fn cancel_drain(&self, generation: u64) -> Result<u64, Status> {
        let seal_writer = self
            .state_writer_lease("DrainNode")
            .inspect_err(|_| self.drain_actions.stop_evacuating())?;
        let tombstone = self.activation_seal.unseal(&self.db, generation)?;
        drop(seal_writer);
        self.drain_actions.stop_evacuating();
        Ok(tombstone)
    }

    /// One cheap and one full preview at a time: another of the same kind
    /// that arrives meanwhile fails at once with `Aborted`. Bounded by the
    /// drain's call timeout, as a drain call is.
    pub(in crate::service) async fn preview_drain_node(
        &self,
        request: Request<PreviewDrainNodeRequest>,
    ) -> Result<Response<PreviewDrainNodeResponse>, Status> {
        self.preview_drain_node_with_work(
            request,
            self.read_drain_work(),
            read_cache_disk_headroom(),
        )
        .await
    }

    /// A preview from `work`, read first. A full preview awaits
    /// `confirm_disk` only after the orphan inventory walk, and plans its
    /// receipt with that reading of the cache disk, not `work`'s; a cheap
    /// preview never awaits it.
    pub(super) async fn preview_drain_node_with_work(
        &self,
        request: Request<PreviewDrainNodeRequest>,
        work: impl std::future::Future<Output = DrainWork>,
        confirm_disk: impl std::future::Future<Output = Result<Option<u64>, Arc<DiskReadError>>>,
    ) -> Result<Response<PreviewDrainNodeResponse>, Status> {
        // It changes nothing, but answers what a drain would find on the
        // whole node, so it takes the drain's authority.
        self.authorize_peer(&request, "PreviewDrainNode", ALLOW_NODE_DRAIN)?;
        let PreviewDrainNodeRequest {
            include_orphan_inventory,
        } = request.into_inner();
        self.refuse_preview_while_sealed().map_err(|status| {
            if include_orphan_inventory {
                EvidenceError::node_status(status)
            } else {
                status
            }
        })?;
        let _preview = if include_orphan_inventory {
            self.drain_actions
                .enter_full_preview()
                .map_err(|status| EvidenceError::RecheckRequired.mark(status))?
        } else {
            self.drain_actions.enter_preview()?
        };
        let timeout = self.drain_actions.call_timeout;
        // Tagged, so what the drain's scans log during a preview says it came
        // from one.
        let span = tracing::info_span!("drain_node_preview", preview = true);
        let response = tokio::time::timeout(timeout, async {
            let work = work.instrument(span.clone()).await;
            if include_orphan_inventory {
                work.require_disk_read()?;
                let first = span
                    .in_scope(|| self.read_plan_reads())
                    .map_err(|error| EvidenceError::NodeReadFailed.mark(Status::internal(error)))?;
                let seal = self.activation_seal.status();
                let orphans = self
                    .read_orphan_inventory_mode(InventoryMode::Diagnostic)
                    .instrument(span.clone())
                    .await
                    .map_err(|status| EvidenceError::OrphanInventoryIncomplete.mark(status))?;
                // The walk can take long enough for cache allocations to
                // change the disk, so the receipt plans with a reading taken
                // after it.
                let disk = confirm_disk.instrument(span.clone()).await;
                self.finish_full_preview(first, seal, orphans, work, disk)
                    .instrument(span.clone())
                    .await
                    .map_err(EvidenceError::node_status)
            } else {
                let report = span.in_scope(|| self.finish_preview(DrainScans::default(), work))?;
                Ok(PreviewDrainNodeResponse {
                    report: Some(report),
                    full_evidence: None,
                })
            }
        })
        .await
        .map_err(|_| {
            let status = Status::deadline_exceeded(format!(
                "the drain preview didn't finish within {}s",
                timeout.as_secs()
            ));
            if include_orphan_inventory {
                EvidenceError::OrphanInventoryIncomplete.mark(status)
            } else {
                status
            }
        })??;
        Ok(Response::new(response))
    }

    /// Confirm the same local planner evidence under artifact read locks, and
    /// plan the receipt with `disk`, the cache disk read again after the
    /// orphan inventory walk in place of `work`'s reading: a failed reading
    /// fails the preview. The rows are read again after it, under the locks,
    /// so the confirmed reads keep the drain's order: work, then disk, then
    /// rows. Full previews check every row's on-disk snapshots, including
    /// those of sandboxes still moving. The orphan inventory remains a
    /// bounded live walk, never an atomic host snapshot.
    ///
    /// The locks, the second read and its comparisons run together on a
    /// blocking thread, in the caller's span, since no await interrupts the
    /// read's SQLite scans and file reads: the call's timeout answers without
    /// waiting for them. Cancellation is cooperative: the confirm asks
    /// before each lock and snapshot listing, and inside the read
    /// ([`Self::read_plan_reads_while`]). Once given up it drops its locks
    /// and stops. A confirm abandoned before it starts takes no lock and
    /// starts no read. One already running keeps its locks past the call
    /// for at most the step in progress: the wait for the database connection
    /// and the scans, one upload job's lookup, one row's files or snapshot
    /// listing, in-memory work up to the next check, or, after the read's
    /// last check, the comparisons and final reads of the seal, which wait
    /// while a concurrent seal is persisted.
    pub(super) async fn finish_full_preview(
        &self,
        first: PlanReads,
        seal: ActivationSealStatus,
        orphans: OrphanFindings,
        work: DrainWork,
        disk: Result<Option<u64>, Arc<DiskReadError>>,
    ) -> Result<PreviewDrainNodeResponse, Status> {
        use crate::proto::{DrainFindingCode, DrainPreviewEvidence};
        self.refuse_preview_while_sealed()?;
        let work = DrainWork {
            disk_headroom: disk,
            ..work
        };
        work.require_disk_read()?;
        let abandoned = tokio_util::sync::CancellationToken::new();
        let _abandon_on_drop = abandoned.clone().drop_guard();
        let span = tracing::Span::current();
        let service = self.clone();
        let (first, seal, work, unrecorded) = tokio::task::spawn_blocking(move || {
            let _span = span.entered();
            let wanted = || !abandoned.is_cancelled();
            let gone = || Status::cancelled("the drain preview's caller has gone");
            if !wanted() {
                return Err(gone());
            }
            let guards = first
                .rows
                .iter()
                .map(|row| {
                    if !wanted() {
                        return Err(gone());
                    }
                    service
                        .write_gate
                        .try_lock_for_read(&row.sandbox_id, write_gate::Reader::DrainConfirm)
                        .ok_or_else(|| {
                            EvidenceError::RecheckRequired
                                .mark(Status::aborted("drain preview artifacts are busy; retry"))
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            // The orphan walk accounts for a tracked cache directory by its
            // sandbox id, not for snapshots written before publication failed.
            let mut unrecorded = Vec::new();
            for row in &first.rows {
                if !wanted() {
                    return Err(gone());
                }
                let names = service
                    .unrecorded_snapshot_names(&row.sandbox_id)
                    .map_err(|status| EvidenceError::NodeReadFailed.mark(status))?;
                if !names.is_empty() {
                    unrecorded.push(row.sandbox_id.clone());
                }
            }
            let again = service
                .read_plan_reads_while(wanted)
                .map_err(|error| EvidenceError::NodeReadFailed.mark(Status::internal(error)))?;
            if !wanted() {
                return Err(gone());
            }
            if first.rows != again.rows
                || first.entered != again.entered
                || first.inputs.local_only != again.inputs.local_only
                || first.inputs.pending_backups != again.inputs.pending_backups
                || first.inputs.active_uploads != again.inputs.active_uploads
                || seal != service.activation_seal.status()
                || work.running != service.drain_actions.running()
            {
                return Err(EvidenceError::RecheckRequired
                    .mark(Status::aborted("drain preview evidence changed; retry")));
            }
            service.refuse_preview_while_sealed()?;
            drop(guards);
            Ok((first, seal, work, unrecorded))
        })
        .await
        .map_err(|error| {
            EvidenceError::NodeReadFailed.mark(Status::internal(format!(
                "the drain preview's confirm failed: {error}"
            )))
        })??;
        let ids = row_ids(&first.rows);
        let mut findings: Vec<_> = orphans
            .evidence
            .unwrap_or_default()
            .into_iter()
            .filter(|finding| {
                !matches!(
                    finding.code(),
                    DrainFindingCode::OrphanCacheDir | DrainFindingCode::OrphanRunDir
                ) || !finding
                    .sandbox_id
                    .as_ref()
                    .is_some_and(|id| ids.contains(id))
            })
            .collect();
        let reads = first.with_work(work);
        let mut plan = plan_with_findings(&reads.rows, &reads.inputs, Some(&mut findings));
        for id in unrecorded {
            plan.recheck(&id, UNRECORDED_SNAPSHOTS);
        }
        let evidence = DrainPreviewEvidence {
            rows: reads.rows.iter().map(DrainRow::evidence).collect(),
            findings,
            orphan_inventory_coverage: orphans.coverage,
        };
        fold_scans(
            &mut plan,
            &ids,
            DrainScans {
                blocked: orphans.blocked,
                orphan_dirs: orphans.dirs,
            },
            &seal,
        );
        Ok(PreviewDrainNodeResponse {
            report: Some(report(plan, &reads.entered, &pool_member_ids(&reads.rows))),
            full_evidence: Some(evidence),
        })
    }

    /// The drain's own work in flight, with what each action reserves, then
    /// the cache disk's headroom, in that order and before the pass reads
    /// the rows: work that ends between the reads is never missed. The disk
    /// may count it twice, by the action's reservation and by the snapshot
    /// it left on the disk; the window counts its sandbox once, by the
    /// action or by the upload it left in the rows. Outside tests, every
    /// [`DrainWork`] starts here; a full preview's confirm only replaces its
    /// headroom with a fresh reading.
    pub(super) async fn read_drain_work(&self) -> DrainWork {
        let running = self.drain_actions.running();
        DrainWork {
            running,
            disk_headroom: read_cache_disk_headroom().await,
        }
    }

    /// Run a pass under the call's `generation` ([`Self::run_drain_pass`])
    /// and report it. `first` is the seal as the call read it right after
    /// sealing, before its scans; `scans` are what the scans that ran
    /// outside the rows found. Every reason the drain isn't finished is an
    /// entry, so it is finished exactly when nothing is pending or blocked.
    pub(super) async fn finish_drain(
        &self,
        generation: u64,
        first: &ActivationSealStatus,
        scans: DrainScans,
        work: DrainWork,
    ) -> DrainReport {
        let DrainPass {
            mut plan,
            rows,
            entered,
            pool_members,
        } = self
            .run_drain_pass(generation, work)
            .await
            .unwrap_or_else(read_failed);
        fold_scans(&mut plan, &rows, scans, first);
        // A cancelled generation is never sealed again, so the same
        // generation at both reads is one continuous seal. One call runs at a
        // time, so nothing unseals the node during this one; were it to, the
        // walk proves nothing and the report says so.
        let last = self.activation_seal.status();
        if first.sealed_generation != Some(generation) || last.sealed_generation != Some(generation)
        {
            plan.blocked.insert(
                0,
                format!(
                    "the seal under generation {generation} didn't hold for the whole call: \
                     the node was sealed under {} at its start and {} at its end",
                    seal_name(first.sealed_generation),
                    seal_name(last.sealed_generation),
                ),
            );
        }
        report(plan, &entered, &pool_members)
    }

    /// What an evacuating drain would find on this unsealed node now,
    /// changing nothing: the plan [`Self::read_preview_plan`] makes, with
    /// what a drain would start reported `pending` and none of it started.
    /// A node sealed under a generation refuses it with `FailedPrecondition`
    /// naming the generation, before its reads or after them, since a
    /// preview describes an unsealed node; one whose seal row is unreadable
    /// refuses it with `Internal`.
    pub(super) fn finish_preview(
        &self,
        scans: DrainScans,
        work: DrainWork,
    ) -> Result<DrainReport, Status> {
        self.refuse_preview_while_sealed()?;
        let seal = self.activation_seal.status();
        let DrainPass {
            mut plan,
            rows,
            entered,
            pool_members,
        } = self.read_preview_plan(work).unwrap_or_else(read_failed);
        fold_scans(&mut plan, &rows, scans, &seal);
        self.refuse_preview_while_sealed()?;
        Ok(report(plan, &entered, &pool_members))
    }

    /// The refusal of a preview on a node whose seal is unreadable, or that
    /// is sealed under a generation.
    fn refuse_preview_while_sealed(&self) -> Result<(), Status> {
        if let Some(error) = self.activation_seal.read_error() {
            return Err(Status::internal(format!(
                "activation seal unreadable: {error}"
            )));
        }
        match self.activation_seal.status().sealed_generation {
            Some(generation) => Err(Status::failed_precondition(format!(
                "{} (generation {generation}); a drain preview reads only an unsealed node",
                pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER
            ))),
            None => Ok(()),
        }
    }

    /// A pass's reads and plan for a preview, which starts and notes
    /// nothing. It plans as an evacuating drain would, so no started
    /// sandbox is held. An unsealed node has no drain to continue, and a
    /// drain call there would start with no failures, so the plan has none.
    fn read_preview_plan(&self, work: DrainWork) -> Result<DrainPass, String> {
        let PlanReads {
            rows,
            entered,
            inputs,
        } = self.read_plan_reads()?.with_work(work);
        Ok(DrainPass {
            plan: plan(&rows, &inputs),
            rows: row_ids(&rows),
            entered,
            pool_members: pool_member_ids(&rows),
        })
    }

    /// One pass of the drain under a call's `generation`, from the drain's
    /// `work` in flight and the cache disk's headroom, both read before it
    /// ([`Self::read_drain_work`]). One call runs at a time, so a pass
    /// plans with the work earlier calls started. It reads the seal and,
    /// while the seal is still under `generation`, reads every row, plans
    /// (holding the started rows unless a call under `generation` has said
    /// to evacuate), and starts what the plan asks for.
    /// A seal no longer under `generation` starts nothing and touches none
    /// of the drain's memory. An error is the scan that failed.
    pub(super) async fn run_drain_pass(
        &self,
        generation: u64,
        work: DrainWork,
    ) -> Result<DrainPass, String> {
        let sealed = self.activation_seal.status().sealed_generation == Some(generation);
        let PlanReads {
            rows,
            entered,
            mut inputs,
        } = self.read_plan_reads()?.with_work(work);
        inputs.hold_running = !(sealed && self.drain_actions.evacuating(generation));
        inputs.dispose_unpublished = sealed && self.drain_actions.cleaning(generation);
        inputs.dispose_suspended = inputs.dispose_unpublished && self.drain_retain_paused_capture;
        if sealed {
            // Read after the work's running actions: `DrainActions::finish`
            // records a failure before its action leaves `running`, and
            // relies on that order.
            inputs.failures = self.drain_actions.failures(generation);
            inputs.now = self.drain_actions.now();
        }
        let mut plan = plan(&rows, &inputs);
        self.confirm_finished_rows(&mut plan, &rows, &inputs).await;
        if sealed {
            // A failure counts while the drain still works on its sandbox,
            // starting it or waiting for it. Keep a declined handoff while
            // reporting that exact capture evacuated, or confirmation would
            // restart disposal and turn the finished report back to pending.
            let working = plan
                .actions
                .iter()
                .map(|action| action.target().0.to_owned())
                .chain(inputs.running.keys().cloned())
                .chain(plan.pending.iter().map(|wait| wait.sandbox_id.clone()))
                .chain(
                    plan.evacuated
                        .iter()
                        .filter(|(id, _, artifact)| inputs.disposal_declined(id, artifact))
                        .map(|(id, _, _)| id.clone()),
                )
                .collect();
            self.drain_actions.keep_failures_of(&working);
            self.start_actions(generation, &mut plan);
        } else {
            plan.actions.clear();
        }
        Ok(DrainPass {
            plan,
            rows: row_ids(&rows),
            entered,
            pool_members: pool_member_ids(&rows),
        })
    }

    /// Confirm, under each sandbox's artifact lock, the rows `plan` read from
    /// `rows` and `inputs` and found finished: evacuated, or with nothing
    /// left to keep (a failed row, a warm-pool member without a VM). Every
    /// writer of a sandbox's artifacts (a publication, a pin, a backup's
    /// registration, a rollback, a suspend, an eviction) holds that lock, so a
    /// row read under it can't move until the lock is dropped. Each lock is
    /// only tried, never waited for, and before the database's: writers take
    /// the wake lock, then the artifact lock, then the database, so the
    /// call never waits on a writer while holding what it waits for. A busy
    /// lock leaves its row pending. With the locks held the rows are read
    /// again, and a row whose own record, artifacts without a durable copy or
    /// pending backups changed since the plan's read is left pending too.
    /// Even unchanged rows must account for their user snapshots on disk.
    /// The locks are dropped before the plan's work starts.
    ///
    /// The locks, the second read and its comparisons run together on a
    /// blocking thread, in the caller's span, since no await interrupts the
    /// read's SQLite scans and file reads: the call's timeout answers without
    /// waiting for them, and a pass whose call has ended starts nothing.
    /// Cancellation is cooperative: the confirm asks before each lock, inside
    /// the read ([`Self::read_plan_reads_while`]) and before each row's
    /// comparison, and once given up it drops its locks and stops. A confirm
    /// whose caller has gone before it starts takes no lock and starts no
    /// read; one under way keeps its locks past the call by at most the one
    /// step in progress: the wait for the database connection and the scans,
    /// one upload job's lookup, one row's files, or the in-memory work up to
    /// the next check. A row's snapshot listing is one synchronous step:
    /// cancellation doesn't interrupt it between directory entries.
    pub(super) async fn confirm_finished_rows(
        &self,
        plan: &mut DrainPlan,
        rows: &[DrainRow],
        inputs: &PlanInputs,
    ) {
        let waiting: BTreeSet<String> = plan
            .pending
            .iter()
            .map(|wait| wait.sandbox_id.clone())
            .collect();
        let finished = || rows.iter().filter(|row| !waiting.contains(&row.sandbox_id));
        if finished().next().is_none() {
            return;
        }
        let abandoned = tokio_util::sync::CancellationToken::new();
        let _abandon_on_drop = abandoned.clone().drop_guard();
        let span = tracing::Span::current();
        let service = self.clone();
        let candidates: Vec<DrainRow> = finished().cloned().collect();
        let (local_only, pending_backups) =
            (inputs.local_only.clone(), inputs.pending_backups.clone());
        let rechecks = tokio::task::spawn_blocking(move || {
            let _span = span.entered();
            service.confirm_rows_while(&candidates, &local_only, &pending_backups, || {
                !abandoned.is_cancelled()
            })
        })
        .await;
        let rechecks = match rechecks {
            Ok(Some(rechecks)) => rechecks,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            // Given up, which only a caller that has gone leaves, or never run:
            // nothing is confirmed.
            not_run => {
                let why = match not_run {
                    Err(error) => {
                        format!("its confirm under its artifact lock didn't run: {error}")
                    }
                    Ok(_) => "its confirm under its artifact lock was given up".to_owned(),
                };
                finished()
                    .map(|row| (row.sandbox_id.clone(), why.clone()))
                    .collect()
            }
        };
        for (id, why) in rechecks {
            plan.recheck(&id, &why);
        }
    }

    /// [`Self::confirm_finished_rows`]' locks, read and comparisons of the
    /// finished `rows`, read with `local_only` and `pending_backups`, while
    /// `wanted` answers true: each row left pending, in order, with why.
    /// `None` once `wanted` has answered false, which is kept, as the read
    /// keeps it: the locks taken are dropped at once and nothing is
    /// confirmed.
    pub(super) fn confirm_rows_while(
        &self,
        rows: &[DrainRow],
        local_only: &LocalOnlyArtifacts,
        pending_backups: &BTreeMap<String, BTreeSet<String>>,
        wanted: impl Fn() -> bool,
    ) -> Option<Vec<(String, String)>> {
        let given_up = std::cell::Cell::new(false);
        let wanted = || {
            given_up.set(given_up.get() || !wanted());
            !given_up.get()
        };
        let recheck = |row: &DrainRow, why: &str| (row.sandbox_id.clone(), why.to_owned());
        let mut rechecks = Vec::new();
        let mut guards = Vec::new();
        let mut held = Vec::new();
        for row in rows {
            if !wanted() {
                return None;
            }
            match self
                .write_gate
                .try_lock_for_read(&row.sandbox_id, write_gate::Reader::DrainConfirm)
            {
                Some(guard) => {
                    guards.push(guard);
                    held.push(row);
                }
                None => rechecks.push(recheck(row, "another writer holds its artifacts")),
            }
        }
        if held.is_empty() {
            return Some(rechecks);
        }
        let again = match self.read_plan_reads_while(wanted) {
            Ok(again) => again,
            Err(_) if !wanted() => return None,
            Err(error) => {
                let why = format!("its read under its artifact lock failed: {error}");
                rechecks.extend(held.into_iter().map(|row| recheck(row, &why)));
                return Some(rechecks);
            }
        };
        // Each id's first row, as a search of the rows in order finds it.
        let mut read_rows = std::collections::HashMap::with_capacity(again.rows.len());
        for read in &again.rows {
            read_rows.entry(read.sandbox_id.as_str()).or_insert(read);
        }
        for row in held {
            if !wanted() {
                return None;
            }
            let id = &row.sandbox_id;
            let unchanged = read_rows.get(id.as_str()) == Some(&row)
                && again.inputs.local_only.get(id) == local_only.get(id)
                && again.inputs.pending_backups.get(id) == pending_backups.get(id);
            if !unchanged {
                rechecks.push(recheck(row, "its row changed while the drain read it"));
                continue;
            }
            match self.unrecorded_snapshot_names(id) {
                Ok(names) if names.is_empty() => {}
                Ok(_) => rechecks.push(recheck(row, UNRECORDED_SNAPSHOTS)),
                Err(status) => rechecks.push(recheck(row, status.message())),
            }
        }
        drop(guards);
        Some(rechecks)
    }

    /// Read node-manager's whole orphan inventory, one page at a time,
    /// within [`ORPHAN_INVENTORY_DEADLINE`].
    async fn read_orphan_inventory(&self) -> OrphanFindings {
        self.read_orphan_inventory_mode(InventoryMode::Live)
            .await
            .unwrap_or_else(|error| OrphanFindings {
                blocked: vec![error.message().to_owned()],
                ..OrphanFindings::default()
            })
    }

    /// Both walks share one deadline across the dial, pages and retries.
    /// A failed live walk keeps its findings and blocks the drain; a
    /// diagnostic returns the error instead of a partial receipt.
    async fn read_orphan_inventory_mode(
        &self,
        mode: InventoryMode,
    ) -> Result<OrphanFindings, Status> {
        use pplx_space_node_mgr_client::proto::DIAGNOSTIC_ORPHAN_START;

        let mut findings = OrphanFindings {
            evidence: (mode == InventoryMode::Diagnostic).then(Vec::new),
            ..OrphanFindings::default()
        };
        let gateway_run_root = pplx_space_host_layout::paths::NET_GATEWAY_RUN_DIR;
        // The retryable refusal node-manager answered the page being asked,
        // if any, so a diagnostic that times out says it was refused, not
        // left waiting.
        let mut last_refusal = None;
        let read = async {
            let mut client = self.node_manager.connect().await.map_err(|error| {
                Status::unavailable(format!(
                    "can't reach node-manager's orphan inventory: {error}"
                ))
            })?;
            let mut page_token = match mode {
                InventoryMode::Live => String::new(),
                InventoryMode::Diagnostic => DIAGNOSTIC_ORPHAN_START.to_owned(),
            };
            let mut seen = BTreeSet::new();
            let mut saw_warning = false;
            let mut empty = true;
            loop {
                let page = match client
                    .list_orphan_candidates(
                        pplx_space_node_mgr_client::proto::ListOrphanCandidatesRequest {
                            page_token: page_token.clone(),
                        },
                    )
                    .await
                {
                    Ok(page) => {
                        last_refusal = None;
                        page.into_inner()
                    }
                    // Only refusals before cursor access leave the same
                    // single-use token safe to ask for again.
                    Err(status)
                        if status.code() == tonic::Code::ResourceExhausted
                            && is_retryable_inventory_refusal(status.message()) =>
                    {
                        last_refusal = Some(status.message().to_owned());
                        tokio::time::sleep(ORPHAN_INVENTORY_BUSY_RETRY).await;
                        continue;
                    }
                    Err(status) if mode == InventoryMode::Diagnostic => return Err(status),
                    Err(status) => {
                        return Err(Status::new(
                            status.code(),
                            format!("orphan inventory failed: {status}"),
                        ));
                    }
                };
                saw_warning |= !page.warnings.is_empty();
                empty &= page.no_sandbox_owners
                    && page.orphaned_namespaces.is_empty()
                    && page.orphaned_cgroups.is_empty()
                    && page.orphaned_run_dirs.is_empty()
                    && page.orphaned_cache_dirs.is_empty()
                    && page.orphaned_nft_rules.is_empty()
                    && page.orphaned_processes.is_empty();
                classify_orphan_page(&page, gateway_run_root, &mut findings);
                if saw_warning && mode == InventoryMode::Diagnostic {
                    return Err(Status::unavailable(
                        "orphan inventory incomplete or warning-bearing",
                    ));
                }
                if saw_warning && page.complete {
                    return Err(Status::unavailable(
                        "contradictory orphan inventory: marked complete despite a scanner warning",
                    ));
                }
                if page.next_page_token.is_empty() {
                    // A scanner failure clears `complete` for the entire walk.
                    // Warnings are capped per page; we rely on node-manager
                    // emitting the first warning of a failed scan.
                    // The classifier decides which warnings block a live drain.
                    if !page.complete && !saw_warning {
                        return Err(Status::unavailable(
                            "orphan inventory incomplete without a warning",
                        ));
                    }
                    findings.empty_walk = empty
                        && page.complete
                        && !saw_warning
                        && map_orphan_coverage(page.orphan_inventory_coverage).is_ok();
                    if mode == InventoryMode::Diagnostic {
                        findings.coverage =
                            Some(map_orphan_coverage(page.orphan_inventory_coverage)?);
                    }
                    return Ok(());
                }
                if page.complete
                    || page.next_page_token == DIAGNOSTIC_ORPHAN_START
                    || !seen.insert(page.next_page_token.clone())
                {
                    return Err(Status::data_loss("malformed orphan inventory page"));
                }
                if page.orphan_inventory_coverage.is_some() {
                    return Err(Status::data_loss("orphan coverage on nonterminal page"));
                }
                page_token = page.next_page_token;
            }
        };
        match tokio::time::timeout(ORPHAN_INVENTORY_DEADLINE, read).await {
            Ok(Ok(())) => Ok(findings),
            Ok(Err(error)) if mode == InventoryMode::Live => {
                findings.blocked.push(error.message().to_owned());
                Ok(findings)
            }
            Ok(Err(error)) => Err(error),
            Err(_) if mode == InventoryMode::Live => {
                findings.blocked.push(format!(
                    "orphan inventory didn't finish within {}s",
                    ORPHAN_INVENTORY_DEADLINE.as_secs()
                ));
                Ok(findings)
            }
            Err(_) => Err(Status::deadline_exceeded(match last_refusal {
                Some(refusal) => format!(
                    "orphan inventory deadline exceeded; node-manager last answered: {refusal}"
                ),
                None => "orphan inventory deadline exceeded".to_owned(),
            })),
        }
    }

    /// The reads every pass makes of the rows: every row, when each entered
    /// its status, the artifacts without a durable copy and their upload
    /// jobs, as the planner reads them, with none of the drain's memory of
    /// earlier passes; a plan takes the drain's work too
    /// ([`PlanReads::with_work`]). Only reads. An error is the scan that
    /// failed.
    pub(super) fn read_plan_reads(&self) -> Result<PlanReads, String> {
        self.read_plan_reads_while(|| true)
    }

    /// [`Self::read_plan_reads`], given up with an error once `wanted`
    /// answers false. It asks before it waits for the database connection,
    /// before each upload job's lookup and each row's reads, and at the end,
    /// every time; the first false is kept, so no later answer resumes a read
    /// given up or lets a cut one return.
    pub(super) fn read_plan_reads_while(
        &self,
        wanted: impl Fn() -> bool,
    ) -> Result<PlanReads, String> {
        let given_up = std::cell::Cell::new(false);
        let wanted = || {
            given_up.set(!wanted() | given_up.get());
            !given_up.get()
        };
        let abandoned = || "the read was given up before it finished".to_owned();
        if !wanted() {
            return Err(abandoned());
        }
        let (sandboxes, entered, local_only_rows, pending_rows) = {
            let conn = self
                .db_conn()
                .map_err(|status| status.message().to_owned())?;
            // One lock, so no row or artifact lands between the reads.
            let sandboxes = crate::db::scan::all_sandboxes(&conn, crate::db::scan::StrictRows)
                .map_err(|error| format!("sandbox scan failed: {error}"))?;
            let entered = crate::db::scan::status_entered_at(&conn)
                .map_err(|error| format!("status stamp scan failed: {error}"))?;
            let local_only = crate::db::scan::local_only_artifacts(&conn)
                .map_err(|error| format!("local artifact scan failed: {error}"))?;
            let pending = crate::db::scan::pending_backups(&conn)
                .map_err(|error| format!("pending backup scan failed: {error}"))?;
            (sandboxes, entered, local_only, pending)
        };
        let mut local_only = LocalOnlyArtifacts::new();
        for artifact in local_only_rows {
            local_only.entry(artifact.sandbox_id).or_default().push((
                artifact.local_artifact_id.to_string(),
                artifact.artifact_kind,
            ));
        }
        let mut pending_backups: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for pending in pending_rows {
            pending_backups
                .entry(pending.sandbox_id)
                .or_default()
                .insert(pending.local_artifact_id.to_string());
        }
        let active_uploads = pending_backups
            .values()
            .flatten()
            .chain(local_only.values().flatten().map(|(artifact, _)| artifact))
            .take_while(|_| wanted())
            .filter(|artifact| self.upload_job_active(artifact))
            .cloned()
            .collect();
        // A snapshot without a recorded guest memory is sized as disk
        // admission sizes an allocation it can't measure.
        let unknown_snapshot_bytes =
            pplx_space_node_disk_admission::CacheDiskAdmissionConfig::from_env()
                .allocation_reservation_bytes;
        let rows: Vec<DrainRow> = sandboxes
            .iter()
            .take_while(|_| wanted())
            .map(|row| DrainRow {
                sandbox_id: row.id.clone(),
                lifecycle: row.state,
                erase_safety: row.erase_safety(),
                pool_member: row.pool_template.is_some(),
                pin: row
                    .current_local_artifact_id
                    .zip(row.current_local_artifact_kind)
                    .map(|(artifact, kind)| (artifact.to_string(), kind)),
                suspend_refusal: matches!(
                    row.state,
                    SandboxStatus::Unowned(SandboxState::Started | SandboxState::Paused)
                )
                .then(|| self.drain_suspend_refusal(row))
                .flatten(),
                capture_hold: self.suspend_capture_hold(row, pending_backups.contains_key(&row.id)),
                snapshot_bytes: if matches!(
                    row.state,
                    SandboxStatus::Unowned(SandboxState::Started | SandboxState::Paused)
                ) {
                    crate::service::tail_support::sandbox_guest_memory(&row.id)
                        .map_or(unknown_snapshot_bytes, |memory| memory.as_bytes())
                } else {
                    0
                },
            })
            .collect();
        if !wanted() {
            return Err(abandoned());
        }
        let inputs = PlanInputs {
            interrupted_downloads: sandboxes
                .iter()
                .filter(|r| r.is_retryable_interrupted_restore())
                .map(|r| r.id.clone())
                .collect(),
            pending_backups,
            local_only,
            window: self.drain_actions.window,
            active_uploads,
            ..PlanInputs::default()
        };
        Ok(PlanReads {
            rows,
            entered,
            inputs,
        })
    }

    /// Why the Suspend RPC would refuse to suspend `row`, as the drain
    /// reports it.
    fn drain_suspend_refusal(&self, row: &crate::db::SandboxRow) -> Option<String> {
        // Pool members never reach here: the planner leaves them to the
        // warm-pool reconciler.
        self.ensure_memory_state_supported(row, "suspend")
            .and_then(|()| self.ensure_no_plaintext_pool_cow_for_snapshots(row, "suspend"))
            .and_then(|()| self.ensure_snapshot_restore_supported("suspend"))
            .err()
            .map(|status| format!("can't be made durable: {}", status.message()))
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum DiskReadError {
    #[error("can't measure the cache disk: {0}")]
    Probe(#[from] pplx_space_node_disk_admission::CacheDiskProbeError),
    #[error("the cache disk probe worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),
}

impl DrainWork {
    fn require_disk_read(&self) -> Result<(), Status> {
        if let Err(error) = &self.disk_headroom {
            let mut status = Status::internal(error.to_string());
            status.set_source(error.clone());
            return Err(EvidenceError::NodeReadFailed.mark(status));
        }
        Ok(())
    }
}

/// The cache disk's headroom as the node's disk admission measures it
/// ([`read_disk_headroom`]).
async fn read_cache_disk_headroom() -> Result<Option<u64>, Arc<DiskReadError>> {
    read_disk_headroom(
        pplx_space_node_disk_admission::CacheDiskAdmissionConfig::from_env(),
        pplx_space_node_disk_admission::read_cache_disk_measurement,
    )
    .await
    .map_err(Arc::new)
}

/// `None` means explicitly disabled admission; an enabled failed probe is not
/// evidence of a measured deficit. Live and cheap planning still reserve zero.
pub(super) async fn read_disk_headroom(
    config: pplx_space_node_disk_admission::CacheDiskAdmissionConfig,
    probe: impl FnOnce() -> Result<
        pplx_space_node_disk_admission::CacheDiskMeasurement,
        pplx_space_node_disk_admission::CacheDiskProbeError,
    > + Send
    + 'static,
) -> Result<Option<u64>, DiskReadError> {
    if !config.enabled {
        return Ok(None);
    }
    let measured = async {
        let measurement = tokio::task::spawn_blocking(probe).await??;
        Ok(Some(drain_disk_headroom(config, measurement)))
    }
    .await;
    if let Err(error) = &measured {
        tracing::warn!(%error, "node drain: cache disk read failed; no suspend starts");
    }
    measured
}

/// The pass of a call whose read of the rows failed with `reason`.
fn read_failed(reason: String) -> DrainPass {
    DrainPass {
        plan: DrainPlan {
            blocked: vec![reason],
            ..DrainPlan::default()
        },
        rows: BTreeSet::new(),
        entered: BTreeMap::new(),
        pool_members: BTreeSet::new(),
    }
}

fn row_ids(rows: &[DrainRow]) -> BTreeSet<String> {
    rows.iter().map(|row| row.sandbox_id.clone()).collect()
}

fn pool_member_ids(rows: &[DrainRow]) -> BTreeSet<String> {
    rows.iter()
        .filter(|row| row.pool_member)
        .map(|row| row.sandbox_id.clone())
        .collect()
}

/// A seal as a report names it.
fn seal_name(sealed: Option<u64>) -> String {
    sealed.map_or_else(
        || "no generation".to_owned(),
        |generation| format!("generation {generation}"),
    )
}

/// Put what the scans outside the rows found ahead of what the rows gave:
/// each blocks, and an orphan directory only when no row in `rows` accounts
/// for it. The activations and the artifact producers in flight at `first`
/// go ahead of the pending: until a producer ends, its artifact isn't there
/// for a pass to see.
pub(super) fn fold_scans(
    plan: &mut DrainPlan,
    rows: &BTreeSet<String>,
    scans: DrainScans,
    first: &ActivationSealStatus,
) {
    let orphan_dirs = scans
        .orphan_dirs
        .into_iter()
        .filter(|(sandbox_id, _)| !rows.contains(sandbox_id))
        .map(|(_, reason)| reason);
    plan.blocked
        .splice(0..0, scans.blocked.into_iter().chain(orphan_dirs));
    // An activation admitted before the seal can still launch or resume a
    // VM until it settles.
    let activations = first.in_flight.iter().map(|sandbox_id| DrainWait {
        sandbox_id: sandbox_id.clone(),
        wait: Wait::Activation,
        reason: None,
    });
    let producers = first
        .producers_in_flight
        .iter()
        .map(|sandbox_id| DrainWait {
            sandbox_id: sandbox_id.clone(),
            wait: Wait::Snapshot,
            reason: None,
        });
    plan.pending.splice(0..0, activations.chain(producers));
}

/// The report of `plan`: each pending entry is `running` when its row was a
/// started VM at the plan's read, a `pool_member` when its row is one of
/// `pool_members`, and its `since` is when its row entered its status, from
/// `entered`.
pub(super) fn report(
    plan: DrainPlan,
    entered: &BTreeMap<String, Option<u64>>,
    pool_members: &BTreeSet<String>,
) -> DrainReport {
    let timestamp = |seconds: i64| prost_types::Timestamp { seconds, nanos: 0 };
    DrainReport {
        evacuated: plan
            .evacuated
            .into_iter()
            .map(|(sandbox_id, kind, artifact_id)| DrainEvacuated {
                sandbox_id,
                artifact_kind: crate::proto::ArtifactKind::from(kind) as i32,
                artifact_id,
            })
            .collect(),
        pending: plan
            .pending
            .into_iter()
            .map(|wait| DrainPending {
                since: entered
                    .get(&wait.sandbox_id)
                    .copied()
                    .flatten()
                    .and_then(|seconds| i64::try_from(seconds).ok())
                    .map(timestamp),
                wait: wait.wait.kind() as i32,
                running: plan.started.contains(&wait.sandbox_id),
                pool_member: pool_members.contains(&wait.sandbox_id),
                reason: wait.reason(),
                reason_code: wait.wait.reason_code() as i32,
                sandbox_id: wait.sandbox_id,
            })
            .collect(),
        blocked: plan
            .blocked
            .into_iter()
            .map(|reason| DrainBlocked { reason })
            .collect(),
    }
}

/// Whether a `ResourceExhausted` message is one of node-manager's two
/// refusals that run no page. The wire carries no other signal, so the
/// whole message must match: old node-managers send these texts too.
fn is_retryable_inventory_refusal(message: &str) -> bool {
    use pplx_space_node_mgr_client::proto::{
        NODE_DIAGNOSTIC_CAPACITY_REFUSAL, ORPHAN_INVENTORY_BUSY_REFUSAL,
    };
    message == NODE_DIAGNOSTIC_CAPACITY_REFUSAL || message == ORPHAN_INVENTORY_BUSY_REFUSAL
}

// Decode explicitly: default/forward-unknown states cannot certify a full preview.
fn map_orphan_coverage(
    coverage: Option<pplx_space_node_mgr_client::proto::OrphanInventoryCoverage>,
) -> Result<crate::proto::DrainOrphanInventoryCoverage, Status> {
    use crate::proto::{DrainOrphanInventoryCoverage, DrainOrphanResourceState as Drain};
    use pplx_space_node_mgr_client::proto::OrphanResourceState as Node;
    let invalid = || Status::unavailable("orphan inventory coverage missing or invalid");
    let coverage = coverage.ok_or_else(invalid)?;
    let state = |value| match Node::try_from(value) {
        Ok(Node::Enumerated) => Ok(i32::from(Drain::Enumerated)),
        Ok(Node::Absent) => Ok(i32::from(Drain::Absent)),
        Ok(Node::Unspecified) | Err(_) => Err(invalid()),
    };
    Ok(DrainOrphanInventoryCoverage {
        gateway_run_dirs: state(coverage.gateway_run_dirs)?,
        root_forward_chain: state(coverage.root_forward_chain)?,
    })
}
