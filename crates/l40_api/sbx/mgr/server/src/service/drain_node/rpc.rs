//! The `DrainNode` handler: seal or cancel, read, plan, start and report.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::planner::*;
use crate::activation_seal::ActivationSealStatus;
use crate::proto::drain_node_request::{Cancel, Drain, Op};
use crate::proto::drain_node_response::Result as DrainResult;
use crate::proto::{
    CancelResult, DrainAbandonedRestore, DrainBlocked, DrainEvacuated, DrainNodeRequest,
    DrainNodeResponse, DrainPending, DrainReport, PreviewDrainNodeRequest,
    PreviewDrainNodeResponse,
};
use crate::service::*;

/// How long one call may spend reading node-manager's whole orphan
/// inventory, so a slow node-manager is reported `blocked` after a bounded
/// wait rather than holding the call. The drain's work goes on between
/// calls.
pub(super) const ORPHAN_INVENTORY_DEADLINE: Duration = Duration::from_secs(20);

/// How long a call waits before asking a busy orphan inventory again.
const ORPHAN_INVENTORY_BUSY_RETRY: Duration = Duration::from_millis(200);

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
    /// The pins that name no artifact row and that the node holds no bytes
    /// of, left out of `inputs`' pending backups: there is nothing to
    /// upload, and a pass logs and counts them.
    pub(super) unheld_pins: Vec<crate::db::local_artifact_leases::PendingBackup>,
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
                    report_abandoned_restores_separately,
                }) => {
                    let first = self.begin_drain(generation, evacuate)?;
                    let scans = self.read_drain_scans().await;
                    let work = self.read_drain_work().await;
                    Ok(DrainNodeResponse {
                        generation,
                        result: Some(DrainResult::Drain(self.finish_drain_reporting(
                            generation,
                            &first,
                            scans,
                            work,
                            report_abandoned_restores_separately,
                        ))),
                    })
                }
                Op::Cancel(Cancel {}) => Ok(DrainNodeResponse {
                    generation: self.cancel_drain(generation)?,
                    result: Some(DrainResult::Cancel(CancelResult {})),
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

    /// One preview at a time: another that arrives meanwhile fails at once
    /// with `Aborted`. Bounded by the drain's call timeout, as a drain call
    /// is.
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
        let _preview = self.drain_actions.enter_preview().map_err(|status| {
            if include_orphan_inventory {
                EvidenceError::RecheckRequired.mark(status)
            } else {
                status
            }
        })?;
        let timeout = self.drain_actions.call_timeout;
        // Tagged, so what the drain's scans log during a preview says it came
        // from one.
        let span = tracing::info_span!("drain_node_preview", preview = true);
        let response = tokio::time::timeout(timeout, async {
            let work = work.instrument(span.clone()).await;
            if include_orphan_inventory {
                work.require_disk_read()?;
                let first = self
                    .read_plan_reads()
                    .map_err(|error| EvidenceError::NodeReadFailed.mark(Status::internal(error)))?;
                let seal = self.activation_seal.status();
                let orphans = self
                    .read_orphan_inventory_mode(InventoryMode::Diagnostic)
                    .await
                    .map_err(|status| EvidenceError::OrphanInventoryIncomplete.mark(status))?;
                // The walk can take long enough for cache allocations to
                // change the disk, so the receipt plans with a reading taken
                // after it.
                let disk = confirm_disk.instrument(span.clone()).await;
                self.finish_full_preview(first, seal, orphans, work, disk)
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
    /// rows. The orphan inventory remains a bounded live walk, never an
    /// atomic host snapshot.
    pub(super) fn finish_full_preview(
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
        let guards = first
            .rows
            .iter()
            .map(|row| {
                self.write_gate
                    .try_lock_for_read(&row.sandbox_id, write_gate::Reader::DrainConfirm)
                    .ok_or_else(|| {
                        EvidenceError::RecheckRequired
                            .mark(Status::aborted("drain preview artifacts are busy; retry"))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let again = self
            .read_plan_reads()
            .map_err(|error| EvidenceError::NodeReadFailed.mark(Status::internal(error)))?;
        if first.rows != again.rows
            || first.entered != again.entered
            || first.inputs.local_only != again.inputs.local_only
            || first.inputs.pending_backups != again.inputs.pending_backups
            || first.inputs.active_uploads != again.inputs.active_uploads
            || seal != self.activation_seal.status()
            || work.running != self.drain_actions.running()
        {
            return Err(EvidenceError::RecheckRequired
                .mark(Status::aborted("drain preview evidence changed; retry")));
        }
        self.refuse_preview_while_sealed()?;
        drop(guards);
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
                cache: CacheScan::NotRead,
            },
            &seal,
        );
        Ok(PreviewDrainNodeResponse {
            report: Some(report(plan, &reads.entered, &pool_member_ids(&reads.rows))),
            full_evidence: Some(evidence),
        })
    }

    /// What a drain call scans outside the rows: node-manager's orphan
    /// inventory. Only reads.
    async fn read_drain_scans(&self) -> DrainScans {
        let orphans = self.read_orphan_inventory().await;
        DrainScans {
            blocked: orphans.blocked,
            orphan_dirs: orphans.dirs,
            cache: self.read_drain_cache(),
        }
    }

    /// The call's own listing of the cache directory, read after the seal and
    /// before the rows, as node-manager's inventory is: the sandbox-named
    /// directories in it, when one btrfs mount held it throughout the listing
    /// ([`crate::service::cache_cleanup::with_cache_entries`]).
    fn read_drain_cache(&self) -> CacheScan {
        match crate::service::cache_cleanup::with_cache_entries(self.inventory_paths(), |names| {
            names
                .iter()
                .filter(|name| name.parse::<pplx_space_sandbox_model::SandboxId>().is_ok())
                .cloned()
                .collect()
        }) {
            Some((sandboxes, _)) => CacheScan::Listed(sandboxes),
            None => CacheScan::Unverified,
        }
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
    #[cfg(test)]
    pub(super) fn finish_drain(
        &self,
        generation: u64,
        first: &ActivationSealStatus,
        scans: DrainScans,
        work: DrainWork,
    ) -> DrainReport {
        self.finish_drain_reporting(generation, first, scans, work, false)
    }

    /// The pass [`Self::finish_drain`] describes, for a call that may ask for
    /// abandoned remote restores in their own list
    /// (`report_abandoned_restores`, [`PlanInputs::report_abandoned_restores`]);
    /// a call that doesn't gets them pending, as a node that predates the
    /// field reports them.
    pub(super) fn finish_drain_reporting(
        &self,
        generation: u64,
        first: &ActivationSealStatus,
        scans: DrainScans,
        work: DrainWork,
        report_abandoned_restores: bool,
    ) -> DrainReport {
        let DrainPass {
            mut plan,
            rows,
            entered,
            pool_members,
        } = self
            .run_drain_pass(generation, work, report_abandoned_restores)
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
            ..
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
    pub(super) fn run_drain_pass(
        &self,
        generation: u64,
        work: DrainWork,
        report_abandoned_restores: bool,
    ) -> Result<DrainPass, String> {
        let sealed = self.activation_seal.status().sealed_generation == Some(generation);
        let PlanReads {
            rows,
            entered,
            mut inputs,
            unheld_pins,
        } = self.read_plan_reads()?.with_work(work);
        if sealed {
            report_unheld_pins(&unheld_pins);
        }
        inputs.hold_running = !(sealed && self.drain_actions.evacuating(generation));
        inputs.report_abandoned_restores = report_abandoned_restores;
        if sealed {
            // Read after the work's running actions: `DrainActions::finish`
            // records a failure before its action leaves `running`, and
            // relies on that order.
            inputs.failures = self.drain_actions.failures(generation);
        }
        let mut plan = plan(&rows, &inputs);
        self.confirm_finished_rows(&mut plan, &rows, &inputs);
        if sealed {
            // A failure counts while the drain still works on its sandbox,
            // starting it or waiting for it; one that succeeded, or moved
            // on, is forgotten.
            let working = plan
                .actions
                .iter()
                .map(|action| action.target().0.to_owned())
                .chain(inputs.running.keys().cloned())
                .chain(plan.pending.iter().map(|wait| wait.sandbox_id.clone()))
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
    /// pending backups changed since the plan's read is left pending too; the
    /// next call plans both again. The locks are dropped before the plan's
    /// work starts.
    pub(super) fn confirm_finished_rows(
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
        let mut guards = Vec::new();
        let mut held = Vec::new();
        for row in rows.iter().filter(|row| !waiting.contains(&row.sandbox_id)) {
            match self
                .write_gate
                .try_lock_for_read(&row.sandbox_id, write_gate::Reader::DrainConfirm)
            {
                Some(guard) => {
                    guards.push(guard);
                    held.push(row);
                }
                None => plan.recheck(&row.sandbox_id, "another writer holds its artifacts"),
            }
        }
        if held.is_empty() {
            return;
        }
        let again = match self.read_plan_reads() {
            Ok(again) => again,
            Err(error) => {
                for row in held {
                    plan.recheck(
                        &row.sandbox_id,
                        &format!("its read under its artifact lock failed: {error}"),
                    );
                }
                return;
            }
        };
        for row in held {
            let id = &row.sandbox_id;
            let unchanged = again.rows.iter().find(|read| read.sandbox_id == *id) == Some(row)
                && again.inputs.local_only.get(id) == inputs.local_only.get(id)
                && again.inputs.pending_backups.get(id) == inputs.pending_backups.get(id);
            if !unchanged {
                plan.recheck(id, "its row changed while the drain read it");
            }
        }
        drop(guards);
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

    async fn read_orphan_inventory_mode(
        &self,
        mode: InventoryMode,
    ) -> Result<OrphanFindings, Status> {
        let mut findings = OrphanFindings {
            evidence: (mode == InventoryMode::Diagnostic).then(Vec::new),
            ..OrphanFindings::default()
        };
        let gateway_run_root = pplx_space_host_layout::paths::NET_GATEWAY_RUN_DIR;
        let read = async {
            let mut client = self.node_manager.connect().await.map_err(|error| {
                Status::unavailable(format!(
                    "can't reach node-manager's orphan inventory: {error}"
                ))
            })?;
            let mut page_token = match mode {
                InventoryMode::Live => String::new(),
                InventoryMode::Diagnostic => {
                    pplx_space_node_mgr_client::proto::DIAGNOSTIC_ORPHAN_START.to_owned()
                }
            };
            let mut seen = BTreeSet::new();
            loop {
                let page = match client
                    .list_orphan_candidates(
                        pplx_space_node_mgr_client::proto::ListOrphanCandidatesRequest {
                            page_token: page_token.clone(),
                        },
                    )
                    .await
                {
                    Ok(page) => page.into_inner(),
                    // Node-manager serves one inventory page at a time and
                    // answers a page asked while another caller's (an
                    // overlapping `:terminate` probe, or node-ctl) is served
                    // busy: ask again within the deadline.
                    Err(status)
                        if mode == InventoryMode::Live
                            && status.code() == tonic::Code::ResourceExhausted =>
                    {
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
                if mode == InventoryMode::Diagnostic {
                    if !page.warnings.is_empty()
                        || (page.next_page_token.is_empty() && !page.complete)
                    {
                        return Err(Status::unavailable(
                            "orphan inventory incomplete or warning-bearing",
                        ));
                    }
                    if (!page.next_page_token.is_empty() && page.complete)
                        || (!page.next_page_token.is_empty()
                            && !seen.insert(page.next_page_token.clone()))
                        || page.next_page_token
                            == pplx_space_node_mgr_client::proto::DIAGNOSTIC_ORPHAN_START
                    {
                        return Err(Status::data_loss("malformed orphan inventory page"));
                    }
                    if page.next_page_token.is_empty() {
                        findings.coverage =
                            Some(map_orphan_coverage(page.orphan_inventory_coverage)?);
                    } else if page.orphan_inventory_coverage.is_some() {
                        return Err(Status::data_loss("orphan coverage on nonterminal page"));
                    }
                }
                classify_orphan_page(&page, gateway_run_root, &mut findings);
                if page.next_page_token.is_empty() {
                    return Ok(());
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
            Err(_) => Err(Status::deadline_exceeded(
                "orphan inventory deadline exceeded",
            )),
        }
    }

    /// The reads every pass makes of the rows: every row, when each entered
    /// its status, the artifacts without a durable copy and their upload
    /// jobs, as the planner reads them, with none of the drain's memory of
    /// earlier passes; a plan takes the drain's work too
    /// ([`PlanReads::with_work`]). Only reads. An error is the scan that
    /// failed.
    pub(super) fn read_plan_reads(&self) -> Result<PlanReads, String> {
        let (sandboxes, entered, local_only_rows, pending_rows, rowless_pins, abandoned) = {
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
            let rowless_pins = crate::db::scan::pins_without_artifact_rows(&conn)
                .map_err(|error| format!("rowless pin scan failed: {error}"))?;
            let abandoned = crate::db::scan::abandoned_remote_restores(&conn)
                .map_err(|error| format!("abandoned restore scan failed: {error}"))?;
            (
                sandboxes,
                entered,
                local_only,
                pending,
                rowless_pins,
                abandoned,
            )
        };
        let abandoned = self.abandoned_restores(abandoned, &sandboxes);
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
        let unheld_pins = self.unheld_pins(rowless_pins);
        for pin in &unheld_pins {
            if let Some(pending) = pending_backups.get_mut(&pin.sandbox_id) {
                pending.remove(&pin.local_artifact_id.to_string());
                if pending.is_empty() {
                    pending_backups.remove(&pin.sandbox_id);
                }
            }
        }
        let active_uploads = pending_backups
            .values()
            .flatten()
            .chain(local_only.values().flatten().map(|(artifact, _)| artifact))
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
            .map(|row| DrainRow {
                sandbox_id: row.id.clone(),
                lifecycle: row.state,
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
                snapshot_bytes: if matches!(
                    row.state,
                    SandboxStatus::Unowned(SandboxState::Started | SandboxState::Paused)
                ) {
                    crate::service::tail_support::sandbox_guest_memory(&row.id)
                        .map_or(unknown_snapshot_bytes, |memory| memory.as_bytes())
                } else {
                    0
                },
                abandoned_restore: abandoned.get(&row.id).copied(),
            })
            .collect();
        let inputs = PlanInputs {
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
            unheld_pins,
        })
    }

    /// The pins among `rowless`, which name no artifact row, that the node
    /// provably holds no bytes of: the cache directory lists on one btrfs
    /// mount, unchanged from before the listing until after the checks below
    /// ([`crate::service::cache_cleanup::with_cache_entries`]), and nothing
    /// under the sandbox's directory may be the artifact
    /// ([`crate::service::suspend_snapshot_publication::sandbox_dir_may_hold_artifact`]).
    /// An unmounted or unreadable cache proves nothing, and then none is.
    fn unheld_pins(
        &self,
        rowless: Vec<crate::db::local_artifact_leases::PendingBackup>,
    ) -> Vec<crate::db::local_artifact_leases::PendingBackup> {
        if rowless.is_empty() {
            return Vec::new();
        }
        crate::service::cache_cleanup::with_cache_entries(self.inventory_paths(), |_| {
            rowless
                .into_iter()
                .filter(|pin| {
                    !crate::service::suspend_snapshot_publication::sandbox_dir_may_hold_artifact(
                        &self.cache_root().join(&pin.sandbox_id),
                        pin.local_artifact_id,
                    )
                })
                .collect()
        })
        .map(|(unheld, _)| unheld)
        .unwrap_or_default()
    }

    /// The rows among `candidates`, which the database finds abandoned by a
    /// failed restore from a remote copy, that the node holds no file of and
    /// that no operation holds the staging lock of, each with the snapshot
    /// its row's exact persisted remote source names. Files first, then the
    /// lock: a restore takes the lock before it writes, so one that starts
    /// between the two reads is seen holding it. A row whose source names no
    /// canonical attempt of its own
    /// ([`pplx_space_artifact_model::canonical_suspend_snapshot_id`]) is left
    /// out, so it stays pending.
    fn abandoned_restores(
        &self,
        candidates: Vec<String>,
        rows: &[crate::db::SandboxRow],
    ) -> BTreeMap<String, pplx_space_snapshot_model::SnapshotId> {
        crate::service::cache_cleanup::sandboxes_without_files(self.inventory_paths(), candidates)
            .map(|(without_files, _)| without_files)
            .unwrap_or_default()
            .into_iter()
            .filter(|id| self.auto_lifecycle.try_staging_guard(id).is_some())
            .filter_map(|id| {
                let row = rows.iter().find(|row| row.id == id)?;
                let snapshot = abandoned_restore_snapshot(row)?;
                Some((id, snapshot))
            })
            .collect()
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

/// Log each of `pins`, which name no artifact row and which the node holds
/// no bytes of, and count them: a drain doesn't wait for their upload, since
/// there is nothing to upload, and a sandbox whose pin is one has no local
/// copy of that artifact. Whether a remote copy holds it is the control
/// plane's to verify.
fn report_unheld_pins(pins: &[crate::db::local_artifact_leases::PendingBackup]) {
    crate::metrics::sandbox::worker::drain_unheld_pins(pins.len());
    for pin in pins {
        tracing::warn!(
            sandbox_id = %pin.sandbox_id,
            local_artifact_id = %pin.local_artifact_id,
            artifact_kind = %pin.artifact_kind,
            "node drain: the sandbox's pin names no artifact row and the node holds no bytes \
             of it; the drain doesn't wait for its upload"
        );
    }
}

/// The snapshot `row`'s persisted remote restore source names, when that
/// source is the canonical attempt directory of the row's own sandbox.
pub(in crate::service) fn abandoned_restore_snapshot(
    row: &crate::db::SandboxRow,
) -> Option<pplx_space_snapshot_model::SnapshotId> {
    let source = row.restore_operation.as_ref()?.remote_source()?.as_wire();
    pplx_space_artifact_model::canonical_suspend_snapshot_id(source, row.id.parse().ok()?)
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
    let unverified_cache =
        matches!(scans.cache, CacheScan::Unverified).then(|| CACHE_UNVERIFIED_REASON.to_owned());
    plan.blocked.splice(
        0..0,
        unverified_cache
            .into_iter()
            .chain(scans.blocked)
            .chain(orphan_dirs),
    );
    // A cache directory named for a sandbox with no row holds local bytes
    // the drain can't make durable, whatever slot node-manager keeps for it.
    let rowless = match scans.cache {
        CacheScan::Listed(sandboxes) => sandboxes
            .into_iter()
            .filter(|sandbox_id| !rows.contains(sandbox_id))
            .map(|sandbox_id| DrainWait {
                sandbox_id,
                wait: Wait::RowlessCache,
                reason: None,
            })
            .collect(),
        CacheScan::NotRead | CacheScan::Unverified => Vec::new(),
    };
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
    plan.pending
        .splice(0..0, activations.chain(producers).chain(rowless));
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
        abandoned_restores: plan
            .abandoned_restores
            .into_iter()
            .map(|(sandbox_id, snapshot_id)| DrainAbandonedRestore {
                sandbox_id,
                snapshot_id: snapshot_id.to_string(),
            })
            .collect(),
    }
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
