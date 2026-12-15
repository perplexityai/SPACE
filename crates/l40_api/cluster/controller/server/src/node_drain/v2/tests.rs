//! The v2 loop's decisions against a scripted sink and EC2.

use std::collections::HashMap;
use std::sync::Mutex;

use pplx_space_node_registration_store::drain_v2::{
    StoredV2ArtifactKind, StoredV2Evacuated, StoredV2Wait,
};
use pplx_space_sbx_mgr_client::proto::{
    CancelResult, DrainBlocked, DrainEvacuated, DrainPending, DrainPendingReason, DrainReport,
    DrainWait, drain_node_response,
};

use super::cleanup::NO_INSTANCE_TO_TERMINATE;
use super::*;

/// One pin repair batch the fake sink was asked for: the node, the
/// generation, the report it is bound to, and which rows it takes up.
type Repaired = (NodeId, u64, i64, Work);

/// The rows a pin repair batch was asked to take up ([`RepairWork`], owned).
#[derive(Clone, Debug, PartialEq, Eq)]
enum Work {
    /// The target keyset after this cursor.
    Target(Option<SandboxId>),
    /// The active-only rows after this cursor.
    Active(Option<SandboxId>),
}

#[derive(Default)]
struct FakeSink {
    nodes: Vec<V2Node>,
    /// The answer to each node's `DrainNode`, by whether the call cancels.
    responses: HashMap<(NodeId, bool), Result<DrainNodeResponse, String>>,
    records: HashMap<String, EvacuationRecord>,
    /// When set, recording a report's evacuations fails with this.
    record_error: Option<String>,
    cordon_error: Option<CordonFailure>,
    /// The cancel's finish's answer; `Ok(true)` when unset.
    finish_cancel: Option<Result<bool, String>>,
    calls: Mutex<Vec<String>>,
    /// When set, each `DrainNode` call waits here before it answers.
    barrier: Option<tokio::sync::Barrier>,
    /// When set, the first node's `DrainNode` call waits until the second
    /// node's call opens the gate.
    gate: Option<(NodeId, NodeId, tokio::sync::Notify)>,
    /// When set, every `let_go` answers this error.
    let_go_error: Option<String>,
    /// The terminate transaction's answer; `Fenced` on the node's recorded
    /// instance when unset.
    fence: Option<Fence>,
    /// Whether a Node of the name exists; none when unset.
    nodes_present: Vec<String>,
    /// The instance a present Node's `providerID` names, by Node name; none
    /// when unset.
    provider_instances: HashMap<String, String>,
    /// The terminated delete's answer; `Deleted` when unset.
    delete: Option<TerminatedDelete>,
    /// Every `DrainNode` request, in order.
    requests: Mutex<Vec<DrainNodeRequest>>,
    /// When set, every `DrainNode` call answers with this status.
    refusal: Option<tonic::Status>,
    /// The sandboxes each node's drain left suspended, as the count answers.
    still_suspended: HashMap<NodeId, u64>,
    /// Every report stored, in order.
    reports: Mutex<Vec<StoredV2Report>>,
    /// The running sandboxes and the recorded evacuations each stored report
    /// added, in order.
    added: Mutex<Vec<(Vec<String>, Vec<String>)>>,
    /// The bound of each count of sandboxes left suspended, in seconds, in
    /// order; kept out of `calls`, since every tick makes one.
    counted: Mutex<Vec<u64>>,
    /// When set, a registration replaces every node's machine right after
    /// the listing, under this Kubernetes UID: the row no longer reads as
    /// the tick listed it.
    replaced_after_listing: Option<String>,
    /// When set, a registration replaces a node's machine right after its
    /// cordon converged, under this Kubernetes UID: the cordon went through,
    /// and the row no longer reads as listed for the effects after it.
    replaced_after_cordon: Option<String>,
    /// The UID each node's row carries now, once a registration replaced it.
    registered_uid: Mutex<HashMap<NodeId, String>>,
    /// When set, the terminate transaction fails with this.
    fence_error: Option<String>,
    record_dispatch: Option<Result<bool, String>>,
    /// The return to `drained`'s answer; `Ok(true)` when unset.
    return_drained: Option<Result<bool, String>>,
    /// When set, a registration of the same machine records this instance
    /// for every node right after the listing, as one that fills a stored
    /// NULL does: a node listed with no instance no longer reads as listed.
    instance_registered_after_listing: Option<String>,
    /// The instance each node's row carries now, once a registration
    /// recorded one.
    registered_instance: Mutex<HashMap<NodeId, String>>,
    /// When set, each Node GET takes this long.
    node_lookup_takes: Option<Duration>,
    /// The pin repair's answers, in order; once they run out, each batch
    /// answers that the pass reached the last row with nothing to release.
    repairs: Mutex<std::collections::VecDeque<Result<PinRepair, String>>>,
    /// Every pin repair batch asked, in order: the node, the generation,
    /// the report it is bound to, and where it resumes. Kept out of
    /// `calls`, since every clean report asks at least one.
    repaired: Mutex<Vec<Repaired>>,
    /// What each fence was handed as the repair's held rows, in order.
    fence_held: Mutex<Vec<Vec<(SandboxId, String)>>>,
    /// When set, each `DrainNode` call reports its arrival on the sender,
    /// then waits for a permit of the semaphore.
    call_gate: Option<(
        tokio::sync::mpsc::UnboundedSender<NodeId>,
        std::sync::Arc<tokio::sync::Semaphore>,
    )>,
}

impl FakeSink {
    /// Whether `node`'s row still reads as the tick listed it: no
    /// registration replaced its machine since.
    fn still_listed(&self, node: &V2Node) -> bool {
        self.registered_uid
            .lock()
            .unwrap()
            .get(&node.id)
            .is_none_or(|uid| node.k8s_node_uid.as_ref() == Some(uid))
            && self
                .registered_instance
                .lock()
                .unwrap()
                .get(&node.id)
                .is_none_or(|instance| node.instance_id.as_ref() == Some(instance))
    }

    fn log(&self, entry: String) {
        self.calls.lock().unwrap().push(entry);
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn requests(&self) -> Vec<DrainNodeRequest> {
        self.requests.lock().unwrap().clone()
    }

    fn added(&self) -> Vec<(Vec<String>, Vec<String>)> {
        self.added.lock().unwrap().clone()
    }

    /// The last report stored.
    fn stored(&self) -> StoredV2Report {
        self.reports
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("a stored report")
    }
}

impl DrainV2Sink for FakeSink {
    async fn list_v2_nodes(&self) -> Result<Vec<V2Node>, String> {
        if let Some(uid) = &self.replaced_after_listing {
            self.registered_uid
                .lock()
                .unwrap()
                .extend(self.nodes.iter().map(|node| (node.id, uid.clone())));
        }
        if let Some(instance) = &self.instance_registered_after_listing {
            self.registered_instance
                .lock()
                .unwrap()
                .extend(self.nodes.iter().map(|node| (node.id, instance.clone())));
        }
        Ok(self.nodes.clone())
    }

    async fn ensure_cordon(&self, node: &V2Node) -> Result<(), CordonFailure> {
        if !self.still_listed(node) {
            return Err(CordonFailure::Moved);
        }
        self.log(format!("cordon {}", node.id));
        if let Some(uid) = &self.replaced_after_cordon {
            self.registered_uid
                .lock()
                .unwrap()
                .insert(node.id, uid.clone());
        }
        self.cordon_error.clone().map_or(Ok(()), Err)
    }

    async fn drain_node(
        &self,
        node: &V2Node,
        request: DrainNodeRequest,
    ) -> Result<DrainNodeResponse, DrainCallError> {
        if !self.still_listed(node) {
            return Err(DrainCallError::moved());
        }
        let node_id = node.id;
        if let Some((arrived, permits)) = &self.call_gate {
            let _ = arrived.send(node_id);
            permits
                .acquire()
                .await
                .expect("the gate stays open")
                .forget();
        }
        self.requests.lock().unwrap().push(request);
        let cancel = matches!(request.op, Some(drain_node_request::Op::Cancel(_)));
        self.log(format!(
            "drain_node {node_id} {} cancel={cancel}",
            request.generation
        ));
        if let Some(barrier) = &self.barrier {
            barrier.wait().await;
        }
        if let Some((waits, opens, gate)) = &self.gate {
            if node_id == *waits {
                gate.notified().await;
            } else if node_id == *opens {
                gate.notify_one();
            }
        }
        if let Some(refusal) = &self.refusal {
            return Err(DrainCallError::status(refusal));
        }
        self.responses
            .get(&(node_id, cancel))
            .cloned()
            .unwrap_or_else(|| Err("unscripted".into()))
            .map_err(DrainCallError::other)
    }

    async fn record_evacuations(
        &self,
        _node_id: NodeId,
        evacuated: &[DrainEvacuated],
    ) -> Result<Vec<EvacuationRecord>, String> {
        let ids: Vec<&str> = evacuated
            .iter()
            .map(|entry| entry.sandbox_id.as_str())
            .collect();
        self.log(format!("record {}", ids.join(" ")));
        if let Some(error) = &self.record_error {
            return Err(error.clone());
        }
        Ok(evacuated
            .iter()
            .map(|entry| {
                self.records
                    .get(&entry.sandbox_id)
                    .cloned()
                    .unwrap_or(EvacuationRecord::Recorded)
            })
            .collect())
    }

    async fn record_report(
        &self,
        node_id: NodeId,
        generation: u64,
        report: StoredV2Report,
        running: Vec<String>,
        evacuated: Vec<String>,
    ) -> Result<bool, String> {
        self.log(format!("report {node_id} {generation}"));
        self.reports.lock().unwrap().push(report);
        self.added.lock().unwrap().push((running, evacuated));
        Ok(true)
    }

    async fn advance_drained(&self, node_id: NodeId, generation: u64) -> Result<bool, String> {
        self.log(format!("advance {node_id} {generation}"));
        Ok(true)
    }

    async fn return_drained(
        &self,
        node: &V2Node,
        generation: u64,
        refused: &str,
    ) -> Result<bool, String> {
        self.log(format!("return {} {generation} {refused}", node.id));
        self.return_drained.clone().unwrap_or(Ok(true))
    }

    async fn finish_cancel(&self, node: &V2Node) -> Result<bool, String> {
        if !self.still_listed(node) {
            return Ok(false);
        }
        let generation = node.generation.expect("a listed cancel has a generation");
        self.log(format!("finish_cancel {} {generation}", node.id));
        self.finish_cancel.clone().unwrap_or(Ok(true))
    }

    async fn evacuated_still_suspended(
        &self,
        after: Duration,
    ) -> Result<HashMap<NodeId, u64>, String> {
        self.counted.lock().unwrap().push(after.as_secs());
        Ok(self.still_suspended.clone())
    }

    async fn write_status(
        &self,
        node_id: NodeId,
        generation: u64,
        status: Option<&str>,
    ) -> Result<bool, String> {
        self.log(match status {
            Some(status) => format!("error {node_id} {status}"),
            None => format!("clear {node_id} {generation}"),
        });
        Ok(true)
    }

    async fn repair_pins(
        &self,
        node: &V2Node,
        generation: u64,
        reported_at: i64,
        _listed: &HashMap<SandboxId, Uuid>,
        work: RepairWork,
    ) -> Result<PinRepair, String> {
        let work = match work {
            RepairWork::Target { after } => Work::Target(after),
            RepairWork::Active { after } => Work::Active(after),
        };
        self.repaired
            .lock()
            .unwrap()
            .push((node.id, generation, reported_at, work));
        self.repairs.lock().unwrap().pop_front().unwrap_or_else(|| {
            Ok(PinRepair::Batch(RepairBatch {
                end: true,
                ..RepairBatch::default()
            }))
        })
    }

    async fn fence(
        &self,
        node: &V2Node,
        generation: u64,
        _reported_at: i64,
        held: &[(SandboxId, String)],
    ) -> Result<Fence, String> {
        self.fence_held.lock().unwrap().push(held.to_vec());
        self.log(format!("fence {} {generation}", node.id));
        if let Some(error) = &self.fence_error {
            return Err(error.clone());
        }
        Ok(self
            .fence
            .clone()
            .unwrap_or_else(|| Fence::Fenced(INSTANCE.to_owned())))
    }

    async fn record_dispatched(
        &self,
        node_id: NodeId,
        generation: u64,
        instance_id: &str,
    ) -> Result<bool, String> {
        self.log(format!("dispatched {node_id} {generation} {instance_id}"));
        self.record_dispatch.clone().unwrap_or(Ok(true))
    }

    async fn record_terminated_observed(
        &self,
        node_id: NodeId,
        generation: u64,
        instance_id: &str,
    ) -> Result<bool, String> {
        self.log(format!("observed {node_id} {generation} {instance_id}"));
        Ok(true)
    }

    async fn node_exists(&self, k8s_node_name: &str) -> Result<bool, String> {
        self.log(format!("node_exists {k8s_node_name}"));
        if let Some(takes) = self.node_lookup_takes {
            tokio::time::sleep(takes).await;
        }
        Ok(self.nodes_present.iter().any(|name| name == k8s_node_name))
    }

    async fn node_machine(&self, k8s_node_name: &str) -> Result<NodeMachine, String> {
        Ok(
            if self.nodes_present.iter().any(|name| name == k8s_node_name) {
                NodeMachine::Live(self.provider_instances.get(k8s_node_name).cloned())
            } else {
                NodeMachine::Gone
            },
        )
    }

    async fn delete_terminated(
        &self,
        node: &V2Node,
        generation: u64,
        fence: &str,
    ) -> Result<TerminatedDelete, String> {
        self.log(format!("delete {} {generation} {fence}", node.id));
        Ok(self.delete.clone().unwrap_or(TerminatedDelete::Deleted))
    }

    async fn let_go(&self, node: &V2Node, generation: u64, trace: &str) -> Result<bool, String> {
        self.log(format!("let_go {} {generation} {trace}", node.id));
        self.let_go_error.clone().map_or(Ok(true), Err)
    }
}

/// The instance every test node records.
const INSTANCE: &str = "i-0000000000000c0c0";

/// EC2 and Auto Scaling, scripted: each instance answers `running` unless
/// scripted otherwise.
struct FakeAuthority {
    terminates: bool,
    answers: HashMap<String, InstanceEvidence>,
    terminate: Result<(), String>,
    lifecycle: Result<Option<LifecycleState>, String>,
    lifecycle_asked: Mutex<Vec<String>>,
    /// Every instance asked about, in order, across calls.
    described: Mutex<Vec<String>>,
    /// How many `describe_instances` calls were made.
    describe_calls: Mutex<usize>,
    terminated: Mutex<Vec<(String, bool)>>,
    /// How long each `terminate_instance` call takes.
    terminate_takes: Option<Duration>,
}

impl FakeAuthority {
    fn ok() -> Self {
        Self {
            terminates: true,
            answers: HashMap::new(),
            terminate: Ok(()),
            lifecycle: Ok(Some("InService".into())),
            lifecycle_asked: Mutex::default(),
            described: Mutex::default(),
            describe_calls: Mutex::default(),
            terminated: Mutex::default(),
            terminate_takes: None,
        }
    }

    fn answering(evidence: InstanceEvidence) -> Self {
        Self {
            answers: HashMap::from([(INSTANCE.to_owned(), evidence)]),
            ..Self::ok()
        }
    }

    fn described(&self) -> Vec<String> {
        self.described.lock().unwrap().clone()
    }

    fn terminated(&self) -> Vec<(String, bool)> {
        self.terminated.lock().unwrap().clone()
    }
}

impl V2InstanceAuthority for FakeAuthority {
    fn terminates(&self) -> bool {
        self.terminates
    }

    async fn describe_instances(
        &self,
        instance_ids: &[String],
    ) -> HashMap<String, InstanceEvidence> {
        *self.describe_calls.lock().unwrap() += 1;
        self.described
            .lock()
            .unwrap()
            .extend(instance_ids.iter().cloned());
        instance_ids
            .iter()
            .map(|instance_id| {
                let answer = self
                    .answers
                    .get(instance_id)
                    .cloned()
                    .unwrap_or_else(|| InstanceEvidence::Listed("running".to_owned()));
                (instance_id.clone(), answer)
            })
            .collect()
    }

    async fn instance_lifecycle(
        &self,
        instance_id: &str,
    ) -> Result<Option<LifecycleState>, String> {
        self.lifecycle_asked
            .lock()
            .unwrap()
            .push(instance_id.to_owned());
        self.lifecycle.clone()
    }

    async fn terminate_instance(
        &self,
        instance_id: &str,
        decrement_capacity: bool,
    ) -> Result<(), String> {
        self.terminated
            .lock()
            .unwrap()
            .push((instance_id.to_owned(), decrement_capacity));
        if let Some(takes) = self.terminate_takes {
            tokio::time::sleep(takes).await;
        }
        self.terminate.clone()
    }
}

/// One tick with a fresh state, as a controller that just started runs it.
async fn run_tick<S: DrainV2Sink, A: V2InstanceAuthority>(sink: &S, authority: &A) -> V2TickReport {
    tick(sink, authority, &V2LoopState::default()).await
}

/// The database clock every test node is listed at, in Unix seconds.
const DB_NOW: i64 = 1_800_000_000;

/// A v2 node in `phase` (`None`: a cancel pending) under `generation`,
/// past its deadline, so it evacuates.
fn node(phase: Option<&str>, generation: Option<u64>) -> V2Node {
    let id = NodeId::new();
    V2Node {
        id,
        phase: phase.map(str::to_owned),
        generation,
        deadline_at: Some(DB_NOW),
        evacuate: true,
        report: None,
        k8s_node_name: Some(format!(
            "worker-{}.synthetic.internal",
            id.as_uuid().simple()
        )),
        k8s_node_uid: Some("uid".to_owned()),
        instance_id: Some(INSTANCE.to_owned()),
        heartbeat_fresh: true,
        terminate_requested_at: (phase == Some("terminating")).then_some(DB_NOW),
        terminate_attempt: (phase == Some("terminating")).then_some(1),
        fence: None,
        dispatched_at: None,
        terminated_observed_at: None,
        terminated_observed_instance: None,
        decrement_capacity: false,
        last_error: None,
        db_now: DB_NOW,
    }
}

/// A `terminating` node fenced on [`INSTANCE`], dispatched or not, its
/// heartbeat stale.
fn fenced(dispatched: bool) -> V2Node {
    V2Node {
        fence: Some(INSTANCE.to_owned()),
        dispatched_at: dispatched.then_some(DB_NOW),
        heartbeat_fresh: false,
        ..node(Some("terminating"), Some(5))
    }
}

fn evacuated(sandbox_id: &str) -> DrainEvacuated {
    DrainEvacuated {
        sandbox_id: sandbox_id.to_owned(),
        artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32,
        artifact_id: "artifact".to_owned(),
    }
}

fn pending(sandbox_id: &str, wait: DrainWait) -> DrainPending {
    DrainPending {
        sandbox_id: sandbox_id.into(),
        wait: wait as i32,
        running: wait == DrainWait::Hold,
        ..Default::default()
    }
}

fn blocked(reason: &str) -> DrainBlocked {
    DrainBlocked {
        reason: reason.to_owned(),
    }
}

/// A drain call's answer under `generation`: `report`.
fn answer(generation: u64, report: DrainReport) -> DrainNodeResponse {
    DrainNodeResponse {
        generation,
        result: Some(drain_node_response::Result::Drain(report)),
    }
}

/// A drain call's answer under `generation` reporting each of `evacuated`
/// suspended with a full snapshot, and nothing else.
fn response(generation: u64, evacuated_ids: &[&str]) -> DrainNodeResponse {
    answer(
        generation,
        DrainReport {
            evacuated: evacuated_ids.iter().map(|id| evacuated(id)).collect(),
            ..DrainReport::default()
        },
    )
}

/// A cancel's answer.
fn cancelled(generation: u64) -> DrainNodeResponse {
    DrainNodeResponse {
        generation,
        result: Some(drain_node_response::Result::Cancel(CancelResult {})),
    }
}

/// Whether the sink saw a call starting `prefix` for `node`.
fn called(sink: &FakeSink, prefix: &str, node: &V2Node) -> bool {
    sink.calls()
        .iter()
        .any(|call| call.starts_with(&format!("{prefix} {}", node.id)))
}

/// A row without a generation gets no node call at all: the seal it would
/// set has no generation the row records.
#[tokio::test]
async fn a_v2_node_without_a_generation_gets_no_call() {
    let sink = FakeSink {
        nodes: vec![node(Some("draining"), None)],
        ..FakeSink::default()
    };
    run_tick(&sink, &FakeAuthority::ok()).await;
    assert!(sink.calls().is_empty(), "{:?}", sink.calls());
}

/// A tick calls its nodes at once: two nodes whose `DrainNode` calls each
/// wait for the other both answer, and both drain.
#[tokio::test]
async fn a_tick_calls_its_nodes_at_once() {
    let nodes = vec![
        node(Some("draining"), Some(1)),
        node(Some("draining"), Some(1)),
    ];
    let mut ids: Vec<NodeId> = nodes.iter().map(|node| node.id).collect();
    ids.sort();
    let sink = FakeSink {
        responses: nodes
            .iter()
            .map(|node| ((node.id, false), Ok(response(1, &[]))))
            .collect(),
        nodes,
        barrier: Some(tokio::sync::Barrier::new(2)),
        ..FakeSink::default()
    };
    let mut report = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        run_tick(&sink, &FakeAuthority::ok()),
    )
    .await
    .expect("the two calls wait for each other");
    report.drained.sort();
    assert_eq!(report.drained, ids);
    for id in ids {
        assert!(
            sink.calls()
                .contains(&format!("drain_node {id} 1 cancel=false")),
            "{:?}",
            sink.calls()
        );
    }
}

/// A tick's calls don't wait in order: a node's `DrainNode` call that waits
/// for one listed `NODE_CONCURRENCY` places later doesn't keep that one
/// from starting, and every node drains.
#[tokio::test]
async fn a_slow_node_holds_no_slot_from_a_later_one() {
    let nodes: Vec<V2Node> = (0..=NODE_CONCURRENCY)
        .map(|_| node(Some("draining"), Some(1)))
        .collect();
    let first = nodes.first().expect("a first node").id;
    let last = nodes.last().expect("a last node").id;
    let mut ids: Vec<NodeId> = nodes.iter().map(|node| node.id).collect();
    ids.sort();
    let sink = FakeSink {
        responses: nodes
            .iter()
            .map(|node| ((node.id, false), Ok(response(1, &[]))))
            .collect(),
        nodes,
        gate: Some((first, last, tokio::sync::Notify::new())),
        ..FakeSink::default()
    };
    let mut report = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        run_tick(&sink, &FakeAuthority::ok()),
    )
    .await
    .expect("the last node's call opens the first's");
    report.drained.sort();
    assert_eq!(report.drained, ids);
}

/// A draining node advances once its report under its own generation lists
/// nothing pending or blocked and every evacuation is recorded: not while
/// anything is pending or blocked, or an evacuation still waits. The calls
/// come in order: the cordon, the call under the row's generation, each
/// record, then the report.
#[tokio::test]
async fn draining_advances_only_on_a_finished_report_under_its_generation() {
    for (case, report, record, advances) in [
        (
            "control",
            DrainReport {
                evacuated: vec![evacuated("a")],
                ..DrainReport::default()
            },
            EvacuationRecord::Recorded,
            true,
        ),
        (
            "pending",
            DrainReport {
                evacuated: vec![evacuated("a")],
                pending: vec![pending("b", DrainWait::Moving)],
                ..DrainReport::default()
            },
            EvacuationRecord::Recorded,
            false,
        ),
        (
            "a wait this build doesn't know",
            DrainReport {
                evacuated: vec![evacuated("a")],
                pending: vec![DrainPending {
                    wait: 9,
                    ..pending("b", DrainWait::Moving)
                }],
                ..DrainReport::default()
            },
            EvacuationRecord::Recorded,
            false,
        ),
        (
            "blocked",
            DrainReport {
                evacuated: vec![evacuated("a")],
                blocked: vec![blocked("orphan inventory scan failed")],
                ..DrainReport::default()
            },
            EvacuationRecord::Recorded,
            false,
        ),
        (
            "an evacuation waiting",
            DrainReport {
                evacuated: vec![evacuated("a")],
                ..DrainReport::default()
            },
            EvacuationRecord::NotYet("uploading".into()),
            false,
        ),
    ] {
        let draining = node(Some("draining"), Some(5));
        let sink = FakeSink {
            nodes: vec![draining.clone()],
            responses: HashMap::from([((draining.id, false), Ok(answer(5, report)))]),
            records: HashMap::from([("a".to_owned(), record)]),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(report.drained == [draining.id], advances, "{case}");
        let calls = sink.calls();
        assert_eq!(
            calls.iter().any(|call| call.starts_with("advance")),
            advances,
            "{case}: {calls:?}"
        );
        let order: Vec<_> = calls
            .iter()
            .map(|call| call.split(' ').next().unwrap())
            .collect();
        assert_eq!(
            &order[..4],
            ["cordon", "drain_node", "record", "report"],
            "{case}"
        );
        assert!(calls[1].ends_with(" 5 cancel=false"), "{case}: {calls:?}");
    }
}

/// A drained node isn't called and its tick writes nothing: its only sink
/// call converges its cordon, since it is still sealed. It reads no row that
/// names the node to report its phase. A draining one's tick drains it.
#[tokio::test]
async fn a_drained_nodes_only_call_is_its_cordon() {
    let drained = node(Some("drained"), Some(5));
    let draining = node(Some("draining"), Some(6));
    let sink = FakeSink {
        responses: HashMap::from([((draining.id, false), Ok(response(6, &[])))]),
        nodes: vec![drained.clone(), draining.clone()],
        ..FakeSink::default()
    };
    run_tick(&sink, &FakeAuthority::ok()).await;
    let drained_calls: Vec<String> = sink
        .calls()
        .into_iter()
        .filter(|call| call.contains(&drained.id.to_string()))
        .collect();
    assert_eq!(drained_calls, [format!("cordon {}", drained.id)]);
    assert!(called(&sink, "drain_node", &draining), "{:?}", sink.calls());
}

/// EC2's listing of one instance id reads as one state only when it lists
/// the instance once; twice is no answer the loop acts on.
#[test]
fn ec2_states_read_as_evidence() {
    for (states, evidence) in [
        (&[][..], InstanceEvidence::NotListed),
        (&["terminated"][..], InstanceEvidence::Terminated),
        (&["shutting-down"][..], InstanceEvidence::ShuttingDown),
        (&["running"][..], InstanceEvidence::Listed("running".into())),
        (
            &["terminated", "running"][..],
            InstanceEvidence::Listed("listed 2 times".into()),
        ),
    ] {
        let states: Vec<String> = states.iter().map(|state| (*state).to_owned()).collect();
        assert_eq!(
            InstanceEvidence::from_states(&states),
            evidence,
            "{states:?}"
        );
    }
}

/// With new v2 drains not admitted, the loop still owns the persisted ones:
/// it drains a draining node to `drained` and cancels an undrained one. With
/// no AWS authority it cannot fence or dispatch, but a termination already
/// recorded by name for the fence still permits cleanup. An unnamed stamp
/// cannot establish termination when the authority answers unknown.
#[tokio::test]
async fn the_loop_owns_persisted_drains_without_terminating() {
    let draining = node(Some("draining"), Some(5));
    let undrained = node(None, Some(5));
    let terminating = node(Some("terminating"), Some(5));
    let observed = |dispatched| V2Node {
        terminated_observed_at: Some(DB_NOW),
        terminated_observed_instance: Some(INSTANCE.to_owned()),
        ..fenced(dispatched)
    };
    let unconfirmed = observed(false);
    let dispatched = observed(true);
    let unnamed = V2Node {
        terminated_observed_at: Some(DB_NOW),
        ..fenced(false)
    };
    let sink = FakeSink {
        nodes: vec![
            draining.clone(),
            undrained.clone(),
            terminating.clone(),
            unconfirmed.clone(),
            dispatched.clone(),
            unnamed,
        ],
        responses: HashMap::from([
            ((draining.id, false), Ok(response(5, &[]))),
            ((undrained.id, true), Ok(cancelled(5))),
        ]),
        ..FakeSink::default()
    };
    let report = run_tick(&sink, &V2Terminator::Refuse).await;
    assert_eq!(report.drained, [draining.id]);
    assert_eq!(report.cancelled, [undrained.id]);
    assert!(report.fenced.is_empty());
    assert!(report.dispatched.is_empty());
    assert_eq!(report.let_go, [unconfirmed.id]);
    assert_eq!(report.deleted, [dispatched.id]);
    let calls = sink.calls();
    assert!(
        calls.contains(&format!("error {} {NOT_AWS_TERMINATOR}", terminating.id)),
        "{calls:?}"
    );
    assert!(
        !calls.iter().any(|call| call.starts_with("fence ")
            || call.starts_with("dispatched ")
            || call.starts_with("observed ")),
        "{calls:?}"
    );
}

/// A draining node that doesn't answer its `DrainNode` call, dead or
/// refusing, has why recorded as its error and stores no report; one that
/// answers stores its report.
#[tokio::test(flavor = "current_thread")]
async fn a_node_that_does_not_answer_records_why() {
    for (case, response, refusal, answers) in [
        ("dead", Err("unreachable".into()), None, false),
        (
            "refusing",
            Ok(response(5, &[])),
            Some(tonic::Status::unavailable("restart in progress")),
            false,
        ),
        ("answering", Ok(response(5, &[])), None, true),
    ] {
        let draining = node(Some("draining"), Some(5));
        let sink = FakeSink {
            nodes: vec![draining.clone()],
            responses: HashMap::from([((draining.id, false), response)]),
            refusal,
            ..FakeSink::default()
        };
        run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(
            called(&sink, "error", &draining),
            !answers,
            "{case}: {:?}",
            sink.calls()
        );
        assert_eq!(
            sink.reports.lock().unwrap().len(),
            usize::from(answers),
            "{case}"
        );
        if case == "refusing" {
            assert!(
                sink.calls()
                    .iter()
                    .any(|call| call.contains("restart in progress")),
                "{:?}",
                sink.calls()
            );
        }
    }
}

/// An `Aborted` drain call, another `DrainNode` call in progress on the
/// node, moves nothing, stores no report and leaves the gauges as they
/// were. With its cordon converged the node keeps the status it was listed
/// with; a cordon that failed in the same tick still shows, whatever the
/// row held: nothing confirmed the node cordoned.
#[tokio::test(flavor = "current_thread")]
async fn an_aborted_drain_call_keeps_the_status_unless_its_cordon_failed() {
    for (case, cordon_error) in [
        (
            "the cordon failed",
            Some(CordonFailure::Other("node unreachable".to_owned())),
        ),
        ("the cordon converged", None),
    ] {
        let fails = cordon_error.is_some();
        // Listed with a status, so a clear is told from a kept one.
        let draining = V2Node {
            last_error: Some("an earlier status".to_owned()),
            ..node(Some("draining"), Some(5))
        };
        let sink = || FakeSink {
            nodes: vec![draining.clone()],
            refusal: Some(tonic::Status::aborted(
                pplx_space_rpc_contracts::drain_node_signals::DRAIN_CALL_IN_PROGRESS_MARKER,
            )),
            cordon_error: cordon_error.clone(),
            ..FakeSink::default()
        };
        let called = [
            format!("cordon {}", draining.id),
            format!("drain_node {} 5 cancel=false", draining.id),
        ];

        let stepped = sink();
        let outcome = step(
            &stepped,
            &FakeAuthority::ok(),
            &draining,
            None,
            &V2LoopState::default(),
        )
        .await;
        assert_eq!(outcome.step, None, "{case}");
        assert_eq!(outcome.gauges, Gauges::Kept, "{case}");
        if fails {
            assert!(
                matches!(&outcome.status, Status::Says(status) if status.contains("node unreachable")),
                "{case}: {outcome:?}"
            );
        } else {
            assert_eq!(outcome.status, Status::Kept, "{case}");
        }
        assert_eq!(stepped.calls(), called, "{case}");

        let ticked = sink();
        let report = run_tick(&ticked, &FakeAuthority::ok()).await;
        assert_eq!(report, V2TickReport::default(), "{case}");
        assert!(ticked.reports.lock().unwrap().is_empty(), "{case}");
        let calls = ticked.calls();
        assert_eq!(calls[..called.len().min(calls.len())], called, "{case}");
        let writes = status_writes(&ticked, &draining);
        if fails {
            assert!(
                matches!(writes.as_slice(), [Some(status)] if status.contains("node unreachable")),
                "{case}: {calls:?}"
            );
        } else {
            assert!(writes.is_empty(), "{case}: {calls:?}");
        }
        assert_eq!(
            calls.len(),
            called.len() + writes.len(),
            "{case}: {calls:?}"
        );
    }
}

/// A cordon that fails keeps its error past the report, which clears the
/// last error; one that succeeds leaves none.
#[tokio::test]
async fn a_failed_cordon_keeps_its_error_until_a_cordon_succeeds() {
    for (case, cordon_error, keeps) in [
        (
            "failed",
            Some(CordonFailure::Other("node unreachable".to_owned())),
            true,
        ),
        ("converged", None, false),
    ] {
        let draining = node(Some("draining"), Some(5));
        let sink = FakeSink {
            nodes: vec![draining.clone()],
            responses: HashMap::from([((draining.id, false), Ok(response(5, &[])))]),
            cordon_error,
            ..FakeSink::default()
        };
        run_tick(&sink, &FakeAuthority::ok()).await;
        let calls = sink.calls();
        let report = calls
            .iter()
            .position(|call| call.starts_with("report"))
            .expect("a report");
        assert_eq!(
            calls[report..].iter().any(|call| call
                == &format!(
                    "error {} cordon convergence failed: node unreachable",
                    draining.id
                )),
            keeps,
            "{case}: {calls:?}"
        );
    }
}

/// A cordon refused because the Node under the drain's node name is another
/// one than the drain's gets no `DrainNode` call: the call would reach
/// another machine. The error names it.
#[tokio::test]
async fn a_cordon_uid_mismatch_skips_the_drain_call() {
    let draining = node(Some("draining"), Some(5));
    let sink = FakeSink {
        nodes: vec![draining.clone()],
        responses: HashMap::from([((draining.id, false), Ok(response(5, &[])))]),
        cordon_error: Some(CordonFailure::UidMismatch(
            "the Kubernetes Node is another one than the drain's".to_owned(),
        )),
        ..FakeSink::default()
    };
    let report = run_tick(&sink, &FakeAuthority::ok()).await;
    assert_eq!(report, V2TickReport::default());
    assert_eq!(
        sink.calls(),
        [
            format!("cordon {}", draining.id),
            format!(
                "error {} cordon convergence failed: the Kubernetes Node is another one than the \
                 drain's; not calling DrainNode",
                draining.id
            ),
        ]
    );
}

/// A terminating node makes one fresh `DrainNode` call, records its report
/// as a draining node's, and fences only on a report with nothing pending
/// or blocked whose every evacuation is recorded. Even with rechecks on,
/// a blocker or failed call returns the node to `drained` with why. Another
/// call in progress, a held fence, or a moved row fences nothing and stays.
#[tokio::test]
async fn a_terminating_node_fences_only_on_a_fresh_empty_report() {
    let refusal = |status: tonic::Status| (Err(String::new()), Some(status));
    for (case, (response, refusal), fence, fences, returned, record) in [
        (
            "empty",
            (Ok(response(5, &["a"])), None),
            None,
            true,
            None,
            None,
        ),
        (
            "held",
            (Ok(response(5, &[])), None),
            Some(Fence::Held("terminate held".to_owned())),
            false,
            None,
            None,
        ),
        (
            "moved",
            (Ok(response(5, &[])), None),
            Some(Fence::Moved),
            false,
            None,
            None,
        ),
        (
            "a producer pending",
            (
                Ok(answer(
                    5,
                    DrainReport {
                        pending: vec![DrainPending {
                            reason: "a snapshot is being published".to_owned(),
                            ..pending("b", DrainWait::Moving)
                        }],
                        ..DrainReport::default()
                    },
                )),
                None,
            ),
            None,
            false,
            Some(
                "terminate refused: the node reports 1 pending, 0 blocked: b: a snapshot is \
                 being published",
            ),
            None,
        ),
        (
            "blocked",
            (
                Ok(answer(
                    5,
                    DrainReport {
                        blocked: vec![blocked("scan failed"), blocked("orphan")],
                        pending: vec![pending("c", DrainWait::External)],
                        ..DrainReport::default()
                    },
                )),
                None,
            ),
            None,
            false,
            Some(
                "terminate refused: the node reports 1 pending, 2 blocked: scan failed; orphan; c",
            ),
            None,
        ),
        (
            "an unreadable seal",
            refusal(tonic::Status::internal("the activation seal can't be read")),
            None,
            false,
            Some("terminate refused: DrainNode failed: "),
            None,
        ),
        (
            "aborted",
            refusal(tonic::Status::aborted("in progress")),
            None,
            false,
            None,
            None,
        ),
        (
            "another generation",
            (Ok(response(6, &[])), None),
            None,
            false,
            Some(
                "terminate refused: the node answered DrainNode under generation 5 sealed \
                 under generation 6",
            ),
            None,
        ),
        (
            "an evacuation not yet recorded",
            (Ok(response(5, &["a"])), None),
            None,
            false,
            Some(
                "terminate refused: the node reports 0 pending, 0 blocked, and 1 evacuated not \
                 yet recorded: a: uploading",
            ),
            Some(EvacuationRecord::NotYet("uploading".into())),
        ),
    ] {
        let terminating = node(Some("terminating"), Some(5));
        let sink = FakeSink {
            nodes: vec![terminating.clone()],
            responses: HashMap::from([((terminating.id, false), response)]),
            refusal,
            fence,
            records: record
                .map(|record| HashMap::from([("a".to_owned(), record)]))
                .unwrap_or_default(),
            ..FakeSink::default()
        };
        let authority = FakeAuthority::ok();
        let report = tick(&sink, &authority, &cleanup_rechecks()).await;
        assert_eq!(report.fenced == [terminating.id], fences, "{case}");
        assert_eq!(
            report.returned == [terminating.id],
            returned.is_some(),
            "{case}"
        );
        let calls = sink.calls();
        // The node may still be sealed: its cordon is converged before the
        // fresh call.
        assert_eq!(
            calls[..2],
            [
                format!("cordon {}", terminating.id),
                format!("drain_node {} 5 cancel=false", terminating.id),
            ],
            "{case}"
        );
        let fenced_call = format!("fence {} 5", terminating.id);
        match returned {
            Some(why) => {
                assert!(
                    calls.iter().any(|call| call
                        .starts_with(&format!("return {} 5 {why}", terminating.id))),
                    "{case}: {calls:?}"
                );
                assert!(!calls.contains(&fenced_call), "{case}: {calls:?}");
            }
            // Another call held the node's slot and changed nothing: the
            // node stays terminating, its status saying so, and the next
            // tick checks again.
            None if case == "aborted" => {
                assert!(!calls.contains(&fenced_call), "{case}: {calls:?}");
                assert!(!called(&sink, "return", &terminating), "{case}: {calls:?}");
                assert!(
                    calls.contains(&format!(
                        "error {} {TERMINATE_WAITS_FOR_A_CALL}",
                        terminating.id
                    )),
                    "{case}: {calls:?}"
                );
            }
            None => {
                assert!(calls.contains(&fenced_call), "{case}: {calls:?}");
                assert!(called(&sink, "report", &terminating), "{case}: {calls:?}");
            }
        }
        assert!(authority.described().is_empty() && authority.terminated().is_empty());
    }
}

fn cleanup_report() -> DrainReport {
    DrainReport {
        pending: vec![
            DrainPending {
                reason_code: DrainPendingReason::LifecycleSettling as i32,
                ..pending("deleting", DrainWait::External)
            },
            DrainPending {
                reason_code: DrainPendingReason::RecheckRequired as i32,
                ..pending("changed", DrainWait::External)
            },
        ],
        ..Default::default()
    }
}

fn cleanup_rechecks() -> V2LoopState {
    let mut env = pplx_space_test_env::TestEnv::default();
    env.set("SPACE_DRAIN_V2_TERMINATE_RECHECK_ENABLED", "true");
    V2LoopState::new(V2LoopConfig::from_environment(&env))
}

fn terminating_during_cleanup() -> FakeSink {
    let mut target = node(Some("terminating"), Some(5));
    target.deadline_at = Some(DB_NOW - 3600);
    FakeSink {
        responses: HashMap::from([((target.id, false), Ok(answer(5, cleanup_report())))]),
        nodes: vec![target],
        ..Default::default()
    }
}

#[tokio::test]
async fn terminate_rechecks_cleanup_before_the_independent_fence() {
    let mut sink = terminating_during_cleanup();
    let id = sink.nodes[0].id;
    let authority = FakeAuthority::ok();
    let state = cleanup_rechecks();
    let first = tick(&sink, &authority, &state).await;
    assert!(
        first.returned.is_empty(),
        "lost terminate: {:?}",
        sink.calls()
    );
    assert!(sink.repaired.lock().unwrap().is_empty());
    assert!(sink.fence_held.lock().unwrap().is_empty());
    assert!(authority.described().is_empty() && authority.terminated().is_empty());
    assert_eq!(sink.stored().pending.len(), 2);
    assert!(called(&sink, "error", &sink.nodes[0]));

    // The local report clears, but the control plane still has a reference.
    sink.nodes[0].db_now += 5;
    sink.nodes[0].report = Some(sink.stored());
    sink.responses.insert((id, false), Ok(response(5, &[])));
    sink.fence = Some(Fence::Held("recovery reference".into()));
    assert_eq!(
        tick(&sink, &authority, &state).await,
        V2TickReport::default()
    );
    assert_eq!(sink.fence_held.lock().unwrap().len(), 1);
    assert!(authority.terminated().is_empty());

    // A reference hold is not a cleanup retry and has its own lifetime.
    sink.nodes[0].db_now += 120;
    sink.nodes[0].report = Some(sink.stored());
    sink.fence = None;
    assert_eq!(tick(&sink, &authority, &state).await.fenced, [id]);
    assert_eq!(sink.requests().len(), 3);
    assert!(authority.terminated().is_empty());
    sink.nodes[0].fence = Some(INSTANCE.to_owned());
    assert_eq!(tick(&sink, &authority, &state).await.dispatched, [id]);
    assert_eq!(authority.terminated(), [(INSTANCE.to_owned(), false)]);
}

#[tokio::test]
async fn a_same_second_retry_gets_its_first_check_after_restart() {
    for previous in [None, Some(1)] {
        let mut sink = terminating_during_cleanup();
        let id = sink.nodes[0].id;
        let authority = FakeAuthority::ok();
        // Rechecks off: refuse, leaving an old peer's unnumbered report
        // or the previous attempt's numbered one.
        sink.nodes[0].terminate_attempt = previous;
        assert_eq!(run_tick(&sink, &authority).await.returned, [id]);
        assert_eq!(sink.stored().reported_at, DB_NOW);
        sink.nodes[0].report = Some(sink.stored());
        sink.nodes[0].terminate_attempt = Some(2);
        sink.nodes[0].db_now += 65;
        sink.responses.insert((id, false), Ok(response(5, &[])));
        let result = tick(&sink, &authority, &cleanup_rechecks()).await;
        assert_eq!(sink.requests().len(), 2, "lost retry: {:?}", sink.calls());
        assert_eq!(result.fenced, [id]);
        assert!(authority.terminated().is_empty());
    }
}

#[tokio::test]
async fn an_old_api_can_preserve_an_expired_cleanup_wait_after_a_failed_call() {
    let mut sink = terminating_during_cleanup();
    let id = sink.nodes[0].id;
    let authority = FakeAuthority::ok();
    let first = tick(&sink, &authority, &cleanup_rechecks()).await;
    assert!(first.returned.is_empty());
    assert_eq!(sink.stored().terminate_attempt, Some(1));
    sink.nodes[0].report = Some(sink.stored());

    // The old controller's call fails: it returns to drained without
    // replacing the numbered report or clearing the acceptance time.
    sink.responses
        .insert((id, false), Err("unavailable".into()));
    assert_eq!(run_tick(&sink, &authority).await.returned, [id]);
    assert_eq!(sink.reports.lock().unwrap().len(), 1);

    // The old API moves the phase back to terminating without writing
    // drain_status. The next listing still has attempt 1 and its clock.
    sink.nodes[0].db_now += 65;
    sink.responses.insert((id, false), Ok(response(5, &[])));
    let inherited = tick(&sink, &authority, &cleanup_rechecks()).await;
    assert_eq!(inherited.returned, [id]);
    assert!(sink.calls().iter().any(|call| call.starts_with(&format!(
        "return {id} 5 terminate refused: recheck window expired"
    ))));
    assert_eq!(sink.requests().len(), 2, "the retry inherited expiry");
    assert!(sink.repaired.lock().unwrap().is_empty());
    assert!(authority.terminated().is_empty());

    // Retrying through an upgraded API starts a distinct attempt.
    sink.nodes[0].terminate_attempt = Some(2);
    sink.nodes[0].terminate_requested_at = Some(sink.nodes[0].db_now);
    let retry = tick(&sink, &authority, &cleanup_rechecks()).await;
    assert_eq!(sink.requests().len(), 3);
    assert_eq!(retry.fenced, [id]);
    assert!(authority.terminated().is_empty());
}

#[tokio::test]
async fn cleanup_pending_in_the_acceptance_second_still_expires() {
    let mut sink = terminating_during_cleanup();
    let id = sink.nodes[0].id;
    let authority = FakeAuthority::ok();
    let first = tick(&sink, &authority, &cleanup_rechecks()).await;
    assert!(first.returned.is_empty());
    sink.nodes[0].report = Some(sink.stored());
    sink.nodes[0].db_now += 65;
    sink.responses.insert((id, false), Ok(response(5, &[])));
    let result = tick(&sink, &authority, &cleanup_rechecks()).await;
    assert_eq!(result.returned, [id]);
    assert_eq!(sink.requests().len(), 1, "no late recheck");
    assert!(authority.terminated().is_empty());
}

#[tokio::test]
async fn cleanup_wait_expires_from_acceptance_even_after_restart() {
    let mut sink = terminating_during_cleanup();
    let id = sink.nodes[0].id;
    let authority = FakeAuthority::ok();
    for elapsed in [5, 59] {
        sink.nodes[0].db_now = DB_NOW + elapsed;
        let result = tick(&sink, &authority, &cleanup_rechecks()).await;
        assert!(result.returned.is_empty());
        sink.nodes[0].report = Some(sink.stored());
    }
    sink.nodes[0].db_now = DB_NOW + 60;
    sink.responses.insert((id, false), Ok(response(5, &[])));
    assert_eq!(
        tick(&sink, &authority, &cleanup_rechecks()).await.returned,
        [id]
    );
    assert_eq!(sink.requests().len(), 2, "no late recheck");
    assert!(sink.calls().iter().any(|call| call.starts_with(&format!(
        "return {id} 5 terminate refused: recheck window expired"
    ))));
    assert!(sink.repaired.lock().unwrap().is_empty());
    assert!(authority.terminated().is_empty());
}

#[tokio::test]
async fn cleanup_does_not_defer_other_refusals() {
    let authority = FakeAuthority::ok();
    let mut unknown = cleanup_report();
    unknown.pending[1].reason_code = 999;
    let mut failed = cleanup_report();
    failed.pending[1].reason_code = DrainPendingReason::CleanupFailed as i32;
    let mut running = cleanup_report();
    running.pending[1].running = true;
    let mut blocked_report = cleanup_report();
    blocked_report.blocked.push(blocked("incomplete inventory"));
    let mut unrecorded = cleanup_report();
    unrecorded.evacuated.push(evacuated("other"));
    let now = Some(DB_NOW);
    for (case, state, stamp, report) in [
        ("disabled", V2LoopState::default(), now, cleanup_report()),
        ("legacy", cleanup_rechecks(), None, cleanup_report()),
        ("unknown", cleanup_rechecks(), now, unknown),
        ("failed", cleanup_rechecks(), now, failed),
        ("running", cleanup_rechecks(), now, running),
        ("blocked", cleanup_rechecks(), now, blocked_report),
        ("unrecorded", cleanup_rechecks(), now, unrecorded),
    ] {
        let mut sink = terminating_during_cleanup();
        let id = sink.nodes[0].id;
        sink.nodes[0].terminate_requested_at = stamp;
        sink.records
            .insert("other".into(), EvacuationRecord::NotYet("unordered".into()));
        sink.responses.insert((id, false), Ok(answer(5, report)));
        assert_eq!(
            tick(&sink, &authority, &state).await.returned,
            [id],
            "{case}"
        );
        assert!(sink.repaired.lock().unwrap().is_empty());
    }
    assert!(authority.terminated().is_empty());
}

#[tokio::test]
async fn a_cleanup_recheck_cannot_outlive_the_terminating_drain() {
    let mut sink = terminating_during_cleanup();
    let id = sink.nodes[0].id;
    let authority = FakeAuthority::ok();
    let state = cleanup_rechecks();
    assert_eq!(
        tick(&sink, &authority, &state).await,
        V2TickReport::default()
    );
    sink.responses.insert((id, false), Ok(response(5, &[])));
    state.shutdown.cancel();
    tick(&sink, &authority, &state).await;
    assert_eq!(sink.requests().len(), 1, "shutdown stops the recheck");
    let state = cleanup_rechecks();
    sink.nodes[0].phase = None;
    sink.responses.insert((id, true), Ok(cancelled(5)));
    assert_eq!(tick(&sink, &authority, &state).await.cancelled, [id]);
    // A clean answer to the old request cannot fence the next generation.
    sink.nodes[0].phase = Some("terminating".into());
    sink.nodes[0].generation = Some(6);
    assert_eq!(tick(&sink, &authority, &state).await.returned, [id]);
    assert!(sink.repaired.lock().unwrap().is_empty());
    assert!(authority.terminated().is_empty());
}

/// A terminating or cancelling node whose Kubernetes Node has another UID
/// than the one registration recorded isn't called: the call would reach
/// another machine. The terminate is refused and the node returned to
/// drained, saying why; the cancel records the error and is retried next
/// tick. Any other cordon failure is recorded and the call goes on.
#[tokio::test]
async fn a_cordon_on_another_machine_stops_the_terminate_and_the_cancel() {
    for (case, phase) in [("terminate", Some("terminating")), ("cancel", None)] {
        let target = node(phase, Some(5));
        let sink = FakeSink {
            nodes: vec![target.clone()],
            cordon_error: Some(CordonFailure::UidMismatch(
                "the Node has uid other".to_owned(),
            )),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        let calls = sink.calls();
        assert!(!called(&sink, "drain_node", &target), "{case}: {calls:?}");
        assert!(
            report.fenced.is_empty() && report.cancelled.is_empty(),
            "{case}"
        );
        if phase.is_some() {
            assert_eq!(report.returned, [target.id], "{case}");
            assert!(
                calls.iter().any(|call| call.starts_with(&format!(
                    "return {} 5 terminate refused: cordon convergence failed: the Node has uid \
                     other; not calling DrainNode",
                    target.id
                ))),
                "{case}: {calls:?}"
            );
        } else {
            assert!(called(&sink, "error", &target), "{case}: {calls:?}");
            assert!(
                !called(&sink, "finish_cancel", &target),
                "{case}: {calls:?}"
            );
        }

        let sink = FakeSink {
            nodes: vec![target.clone()],
            cordon_error: Some(CordonFailure::Other("node unreachable".to_owned())),
            ..FakeSink::default()
        };
        run_tick(&sink, &FakeAuthority::ok()).await;
        assert!(
            called(&sink, "drain_node", &target),
            "{case}: {:?}",
            sink.calls()
        );
    }
}

/// Without `aws`, an unfenced terminating node gets no call or fence:
/// it waits for an operator, and says why.
#[tokio::test]
async fn a_terminating_node_waits_without_a_terminating_authority() {
    let terminating = node(Some("terminating"), Some(5));
    let sink = FakeSink {
        nodes: vec![terminating.clone()],
        ..FakeSink::default()
    };
    let authority = FakeAuthority {
        terminates: false,
        ..FakeAuthority::ok()
    };
    run_tick(&sink, &authority).await;
    assert_eq!(
        sink.calls(),
        [format!(
            "error {} {}",
            terminating.id,
            super::cleanup::NOT_AWS_TERMINATOR
        )]
    );
}

/// The stale-report regression: a node drained with an empty report, whose
/// sandbox-manager restarted unable to read its seal, and on which a
/// snapshot of a suspended sandbox the drain made durable was then taken.
/// `:terminate` moves it to `terminating`, and the terminating tick's fresh
/// call doesn't trust the stored report: the call fails on the unreadable
/// seal, or once the seal reads, reports the snapshot's producer pending.
/// Either way the node returns to `drained` with the error, unfenced.
#[tokio::test]
async fn a_stale_report_never_fences_a_node() {
    let stored = StoredV2Report {
        reported_at: DB_NOW - 60,
        evacuated_grew_at: DB_NOW - 120,
        ..StoredV2Report::default()
    };
    assert!(stored.finished(), "the stored report says nothing is left");
    for (case, response, refusal, why) in [
        (
            "the seal can't be read",
            Err(String::new()),
            Some(tonic::Status::failed_precondition(
                "the node's activation seal couldn't be read at startup",
            )),
            "terminate refused: DrainNode failed: ",
        ),
        (
            "the producer is pending",
            Ok(answer(
                5,
                DrainReport {
                    pending: vec![DrainPending {
                        reason: "a snapshot of the suspended sandbox".to_owned(),
                        ..pending("suspended", DrainWait::External)
                    }],
                    ..DrainReport::default()
                },
            )),
            None,
            "terminate refused: the node reports 1 pending, 0 blocked: suspended: a snapshot \
             of the suspended sandbox",
        ),
    ] {
        let terminating = V2Node {
            report: Some(stored.clone()),
            ..node(Some("terminating"), Some(5))
        };
        let sink = FakeSink {
            nodes: vec![terminating.clone()],
            responses: HashMap::from([((terminating.id, false), response)]),
            refusal,
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(report.returned, [terminating.id], "{case}");
        assert!(report.fenced.is_empty(), "{case}");
        let calls = sink.calls();
        assert!(!called(&sink, "fence", &terminating), "{case}: {calls:?}");
        assert!(
            calls
                .iter()
                .any(|call| call.starts_with(&format!("return {} 5 {why}", terminating.id))),
            "{case}: {calls:?}"
        );
    }
}

/// A fenced node with no dispatch is dispatched only after EC2 lists the
/// fenced instance in a state other than `shutting-down` or `terminated`:
/// by the fenced id, with the node's decrement, recording `dispatched_at`.
/// A `shutting-down`, unlisted or unknown answer dispatches nothing and
/// says why; a `terminated` one lets the node go, since the drain can't
/// claim the termination.
#[tokio::test]
async fn a_fenced_node_is_dispatched_only_after_ec2_answers() {
    use InstanceEvidence::{Listed, NotListed, ShuttingDown, Terminated, Unknown};
    let running = || Listed("running".into());
    let stopped = Listed("stopped".into());
    let timeout = Unknown("timeout".into());
    let none = (None, None);
    let legacy = (Some(DB_NOW), None);
    // The listing hides the time of a stamp about another instance.
    let previous = (None, Some("i-0000000000000d0d0"));
    let name_only = (None, Some(INSTANCE));
    for (case, evidence, (at, named), dispatches, lets_go) in [
        ("running", running(), none, true, false),
        ("unnamed stamp", running(), legacy, true, false),
        ("previous instance", running(), previous, true, false),
        ("no timestamp", running(), name_only, true, false),
        ("stopped", stopped, none, true, false),
        ("not listed", NotListed, none, false, false),
        ("shutting-down", ShuttingDown, none, false, false),
        ("unknown", timeout, none, false, false),
        ("terminated", Terminated, none, false, true),
        ("name legacy stamp", Terminated, legacy, false, true),
    ] {
        let node = V2Node {
            decrement_capacity: true,
            terminated_observed_at: at,
            terminated_observed_instance: named.map(str::to_owned),
            ..fenced(false)
        };
        let sink = FakeSink {
            nodes: vec![node.clone()],
            ..FakeSink::default()
        };
        let authority = FakeAuthority::answering(evidence);
        let report = run_tick(&sink, &authority).await;
        assert_eq!(authority.described(), [INSTANCE], "{case}");
        let expected: &[(String, bool)] = if dispatches {
            &[(INSTANCE.to_owned(), true)]
        } else {
            &[]
        };
        assert_eq!(authority.terminated(), expected, "{case}");
        assert_eq!(report.dispatched == [node.id], dispatches, "{case}");
        assert_eq!(
            sink.calls()
                .contains(&format!("dispatched {} 5 {INSTANCE}", node.id)),
            dispatches,
            "{case}"
        );
        assert_eq!(report.let_go == [node.id], lets_go, "{case}");
        if lets_go {
            assert!(called(&sink, "observed", &node), "{case}");
            assert!(
                sink.calls().contains(&format!(
                    "let_go {} 5 v2 drain let go: fenced instance {INSTANCE} terminated; \
                     dispatch unconfirmed",
                    node.id
                )),
                "{:?}",
                sink.calls()
            );
        }
        assert_eq!(
            sink.calls()
                .iter()
                .any(|call| call.starts_with(&format!("error {}", node.id))
                    && call.ends_with("not dispatching its termination")),
            !dispatches && !lets_go,
            "{case}: {:?}",
            sink.calls()
        );
        assert!(!called(&sink, "delete", &node), "{case}");
    }
}

/// After a lost dispatch acknowledgement, a fresh heartbeat holds the
/// let-go, not the observation. Even after restart, a stale running answer
/// must not send a second termination.
#[tokio::test]
async fn an_undispatched_fenced_let_go_needs_a_stale_heartbeat() {
    let node = V2Node {
        heartbeat_fresh: true,
        decrement_capacity: true,
        ..fenced(false)
    };
    let mut sink = FakeSink {
        nodes: vec![node.clone()],
        ..FakeSink::default()
    };
    let authority = FakeAuthority {
        terminate: Err("timeout; outcome unknown".into()),
        ..FakeAuthority::ok()
    };
    assert!(run_tick(&sink, &authority).await.dispatched.is_empty());
    assert_eq!(authority.terminated(), [(INSTANCE.to_owned(), true)]);
    assert!(!called(&sink, "dispatched", &node));

    let report = run_tick(
        &sink,
        &FakeAuthority::answering(InstanceEvidence::Terminated),
    )
    .await;
    assert!(
        sink.calls()
            .contains(&format!("observed {} 5 {INSTANCE}", node.id))
    );
    assert!(report.let_go.is_empty(), "{:?}", sink.calls());
    assert!(
        sink.calls().iter().any(|call| call
            .ends_with("is terminated, but the node's heartbeat is fresh; not letting it go")),
        "{:?}",
        sink.calls()
    );

    // Re-list the successful observation, still without a dispatch record.
    sink.nodes[0].terminated_observed_at = Some(DB_NOW);
    sink.nodes[0].terminated_observed_instance = Some(INSTANCE.to_owned());
    let stale = FakeAuthority::ok();
    let restarted = run_tick(&sink, &stale).await;
    assert!(stale.terminated().is_empty(), "running / InService resent");
    assert!(stale.lifecycle_asked.lock().unwrap().is_empty());
    assert_eq!(restarted, V2TickReport::default());

    sink.nodes[0].heartbeat_fresh = false;
    for evidence in [
        InstanceEvidence::Listed("running".into()),
        InstanceEvidence::Unknown("timeout".into()),
        InstanceEvidence::NotListed,
        InstanceEvidence::ShuttingDown,
        InstanceEvidence::Terminated,
    ] {
        let authority = FakeAuthority::answering(evidence.clone());
        let report = run_tick(&sink, &authority).await;
        assert_eq!(report.let_go, [node.id], "{evidence}");
        assert!(authority.terminated().is_empty(), "{evidence}");
        assert!(
            authority.lifecycle_asked.lock().unwrap().is_empty(),
            "{evidence}"
        );
    }
    assert!(!called(&sink, "delete", &node));
}

/// A legacy timestamp without an instance still counts for `NotListed`,
/// but that answer cannot turn it into a named observation.
#[tokio::test]
async fn an_unlisted_instance_after_a_recorded_terminated_reads_terminated() {
    let node = V2Node {
        terminated_observed_at: Some(DB_NOW),
        ..fenced(false)
    };
    let sink = FakeSink {
        nodes: vec![node.clone()],
        ..FakeSink::default()
    };
    let authority = FakeAuthority::answering(InstanceEvidence::NotListed);
    let report = run_tick(&sink, &authority).await;
    assert_eq!(report.let_go, [node.id], "{:?}", sink.calls());
    assert!(authority.terminated().is_empty());
    assert!(!called(&sink, "observed", &node), "{:?}", sink.calls());
}

/// Once `dispatched_at` is recorded the loop never dispatches again,
/// whatever EC2 answers; past the bound it says the termination was
/// accepted and the instance still runs. No answer from EC2 is said on
/// every check. Neither names the dispatch's age, so the status changes
/// only with the situation.
#[tokio::test]
async fn a_dispatched_node_is_never_dispatched_again() {
    let bound = V2LoopConfig::default().terminate_bound;
    let past_bound = DB_NOW - i64::try_from(bound.as_secs()).unwrap() - 60;
    let unknown = || InstanceEvidence::Unknown("the EC2 call timed out".to_owned());
    let running = || InstanceEvidence::Listed("running".to_owned());
    for (case, dispatched_at, evidence, says) in [
        ("just dispatched", DB_NOW, running(), None),
        (
            "past the bound",
            past_bound,
            running(),
            Some("EC2 still answers running past the terminate bound"),
        ),
        (
            "just dispatched, no answer",
            DB_NOW,
            unknown(),
            Some("was dispatched; EC2 answers unknown (the EC2 call timed out)"),
        ),
        (
            "past the bound, no answer",
            past_bound,
            unknown(),
            Some("was dispatched; EC2 answers unknown"),
        ),
    ] {
        let node = V2Node {
            dispatched_at: Some(dispatched_at),
            ..fenced(true)
        };
        let sink = FakeSink {
            nodes: vec![node.clone()],
            ..FakeSink::default()
        };
        let authority = FakeAuthority::answering(evidence);
        let report = run_tick(&sink, &authority).await;
        assert!(authority.terminated().is_empty(), "{case}");
        assert!(
            authority.lifecycle_asked.lock().unwrap().is_empty(),
            "{case}"
        );
        assert_eq!(report, V2TickReport::default(), "{case}");
        let errors: Vec<String> = sink
            .calls()
            .into_iter()
            .filter(|call| call.starts_with(&format!("error {}", node.id)))
            .collect();
        match says {
            Some(says) => assert!(
                errors.len() == 1 && errors[0].contains(says),
                "{case}: {errors:?}"
            ),
            None => assert!(errors.is_empty(), "{case}: {errors:?}"),
        }
    }
}

/// A refused dispatch records its error; the backoff keeps the next tick
/// from asking again at once, and a later one asks again. The base is the
/// config's, which its test hook can shrink.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_refused_dispatch_backs_off() {
    let node = fenced(false);
    let sink = FakeSink {
        nodes: vec![node.clone()],
        ..FakeSink::default()
    };
    let authority = FakeAuthority {
        terminate: Err("denied".into()),
        ..FakeAuthority::ok()
    };
    let config = V2LoopConfig {
        dispatch_backoff_base: Duration::from_secs(3),
        ..V2LoopConfig::default()
    };
    let state = V2LoopState::new(config);
    tick(&sink, &authority, &state).await;
    assert!(
        sink.calls()
            .iter()
            .any(|call| call.contains(&format!("terminating fenced instance {INSTANCE} failed"))),
        "{:?}",
        sink.calls()
    );
    tick(&sink, &authority, &state).await;
    assert_eq!(
        authority.terminated().len(),
        1,
        "the backoff holds the retry"
    );
    tokio::time::advance(config.dispatch_backoff_base).await;
    tick(&sink, &authority, &state).await;
    assert_eq!(authority.terminated().len(), 2, "the backoff ran out");
}

/// A fenced node whose dispatch is unconfirmed, whose instance EC2 says is
/// terminated, whose heartbeat is stale and whose Node is gone is let go; a
/// let-go that fails backs off like a refused dispatch: the next tick
/// neither asks EC2 nor tries again at once, and a later one does both.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_failed_let_go_backs_off() {
    let node = fenced(false);
    let sink = FakeSink {
        nodes: vec![node.clone()],
        let_go_error: Some("the row moved".into()),
        ..FakeSink::default()
    };
    let authority = FakeAuthority::answering(InstanceEvidence::Terminated);
    let config = V2LoopConfig {
        dispatch_backoff_base: Duration::from_secs(3),
        ..V2LoopConfig::default()
    };
    let state = V2LoopState::new(config);
    let let_goes = || {
        sink.calls()
            .iter()
            .filter(|call| call.starts_with(&format!("let_go {}", node.id)))
            .count()
    };
    tick(&sink, &authority, &state).await;
    tick(&sink, &authority, &state).await;
    assert_eq!(authority.described().len(), 1, "the backoff holds the ask");
    assert_eq!(let_goes(), 1, "the backoff holds the let-go");
    tokio::time::advance(config.dispatch_backoff_base).await;
    tick(&sink, &authority, &state).await;
    assert_eq!(authority.described().len(), 2, "the backoff ran out");
    assert_eq!(let_goes(), 2, "the backoff ran out");
}

/// A dispatched node whose fenced instance EC2 says is terminated is
/// deleted once a direct GET finds its Node gone. A Node still there waits
/// for it; an instance not yet terminated asks nothing of Kubernetes; a
/// guard that refuses the delete lets the node go; a row a registration
/// took has nothing left to do. The first `terminated` is recorded before
/// anything else; after it, an instance EC2 no longer lists is deleted as a
/// terminated one, and without it an unlisted instance never is, saying
/// why.
#[tokio::test]
async fn a_dispatched_node_is_deleted_once_terminated_with_its_node_gone() {
    struct Case {
        name: &'static str,
        evidence: InstanceEvidence,
        observed: bool,
        named: bool,
        node_present: bool,
        delete: Option<TerminatedDelete>,
        looks_up: bool,
        deletes: Option<bool>,
    }
    let case = |name, evidence| Case {
        name,
        evidence,
        observed: false,
        named: true,
        node_present: false,
        delete: None,
        looks_up: true,
        deletes: Some(true),
    };
    let cases = [
        case("deleted", InstanceEvidence::Terminated),
        Case {
            node_present: true,
            deletes: None,
            ..case("node lingers", InstanceEvidence::Terminated)
        },
        Case {
            looks_up: false,
            deletes: None,
            ..case("still running", InstanceEvidence::Listed("running".into()))
        },
        Case {
            looks_up: false,
            deletes: None,
            ..case("shutting down", InstanceEvidence::ShuttingDown)
        },
        Case {
            delete: Some(TerminatedDelete::LetGo("trace".into())),
            deletes: Some(false),
            ..case("guard refused", InstanceEvidence::Terminated)
        },
        Case {
            delete: Some(TerminatedDelete::Unfenced),
            deletes: Some(false),
            ..case("unfenced", InstanceEvidence::Terminated)
        },
        Case {
            observed: true,
            ..case("terminated again", InstanceEvidence::Terminated)
        },
        Case {
            observed: true,
            ..case(
                "stale running after termination",
                InstanceEvidence::Listed("running".into()),
            )
        },
        Case {
            observed: true,
            ..case(
                "timeout after termination",
                InstanceEvidence::Unknown("timeout".into()),
            )
        },
        Case {
            observed: true,
            ..case(
                "not listed after a recorded terminated",
                InstanceEvidence::NotListed,
            )
        },
        Case {
            observed: true,
            named: false,
            ..case(
                "not listed after an unnamed legacy termination",
                InstanceEvidence::NotListed,
            )
        },
        Case {
            looks_up: false,
            deletes: None,
            ..case(
                "not listed, never seen terminated",
                InstanceEvidence::NotListed,
            )
        },
    ];
    for case in cases {
        let name = case.name;
        let node = V2Node {
            terminated_observed_at: case.observed.then_some(DB_NOW),
            terminated_observed_instance: (case.observed && case.named)
                .then(|| INSTANCE.to_owned()),
            ..fenced(true)
        };
        let k8s_name = node.k8s_node_name.clone().unwrap();
        let sink = FakeSink {
            nodes: vec![node.clone()],
            nodes_present: if case.node_present {
                vec![k8s_name.clone()]
            } else {
                Vec::new()
            },
            delete: case.delete.clone(),
            ..FakeSink::default()
        };
        let authority = FakeAuthority::answering(case.evidence.clone());
        let report = run_tick(&sink, &authority).await;
        let calls = sink.calls();
        assert_eq!(
            calls.contains(&format!("node_exists {k8s_name}")),
            case.looks_up,
            "{name}: {calls:?}"
        );
        assert_eq!(
            called(&sink, "delete", &node),
            case.deletes.is_some(),
            "{name}"
        );
        assert_eq!(
            report.deleted == [node.id],
            case.deletes == Some(true),
            "{name}"
        );
        assert_eq!(
            report.let_go == [node.id],
            matches!(case.delete, Some(TerminatedDelete::LetGo(_))),
            "{name}"
        );
        assert!(authority.terminated().is_empty(), "{name}");
        let records = case.evidence == InstanceEvidence::Terminated && !case.observed;
        let observed = format!("observed {} 5 {INSTANCE}", node.id);
        assert_eq!(
            calls.first() == Some(&observed),
            records,
            "{name}: {calls:?}"
        );
        assert_eq!(calls.contains(&observed), records, "{name}: {calls:?}");
        assert_eq!(
            calls
                .iter()
                .any(|call| call
                    .ends_with("was never seen to list it terminated; not deleting the row")),
            name == "not listed, never seen terminated",
            "{name}: {calls:?}"
        );
    }
}

/// Let-go comes first, in every unfenced v2 state: with the node's
/// heartbeat stale, EC2's `terminated` for the recorded instance lets it go
/// with a trace naming it, recorded first (`terminated_observed_at`), and
/// the node is called for nothing; so does an unlisted instance once the
/// drain recorded it `terminated`. An unlisted one never seen `terminated`
/// isn't death, and with any other answer the state's own step runs; what
/// EC2 said is the node's status when that step has nothing else to report.
/// A fresh heartbeat asks EC2 nothing.
#[tokio::test]
async fn every_unfenced_v2_state_lets_go_once_ec2_says_terminated() {
    type Build = fn() -> V2Node;
    let states: [(&str, Build); 4] = [
        ("terminating", || node(Some("terminating"), Some(5))),
        ("drained", || node(Some("drained"), Some(5))),
        ("draining", || node(Some("draining"), Some(5))),
        ("cancel pending", || node(None, Some(5))),
    ];
    for (state, build) in states {
        for (answer, evidence, observed, lets_go) in [
            (
                "terminated",
                Some(InstanceEvidence::Terminated),
                false,
                true,
            ),
            (
                "terminated, recorded",
                Some(InstanceEvidence::Terminated),
                true,
                true,
            ),
            (
                "not listed, recorded terminated",
                Some(InstanceEvidence::NotListed),
                true,
                true,
            ),
            (
                "shutting-down",
                Some(InstanceEvidence::ShuttingDown),
                false,
                false,
            ),
            (
                "stopped",
                Some(InstanceEvidence::Listed("stopped".into())),
                false,
                false,
            ),
            (
                "not listed",
                Some(InstanceEvidence::NotListed),
                false,
                false,
            ),
            (
                "unknown",
                Some(InstanceEvidence::Unknown("timeout".into())),
                false,
                false,
            ),
            ("fresh heartbeat", None, false, false),
        ] {
            let case = format!("{state} {answer}");
            let node = V2Node {
                heartbeat_fresh: evidence.is_none(),
                terminated_observed_at: observed.then_some(DB_NOW - 60),
                ..build()
            };
            let sink = FakeSink {
                nodes: vec![node.clone()],
                fence: Some(Fence::Moved),
                ..FakeSink::default()
            };
            let authority = FakeAuthority::answering(
                evidence
                    .clone()
                    .unwrap_or(InstanceEvidence::Listed("running".into())),
            );
            let report = run_tick(&sink, &authority).await;
            assert_eq!(report.let_go == [node.id], lets_go, "{case}");
            let trace = format!(
                "let_go {} 5 v2 drain let go: instance {INSTANCE} terminated outside the drain",
                node.id
            );
            let records = evidence == Some(InstanceEvidence::Terminated) && !observed;
            if lets_go {
                let mut expected = Vec::new();
                if records {
                    expected.push(format!("observed {} 5 {INSTANCE}", node.id));
                }
                expected.push(trace);
                assert_eq!(sink.calls(), expected, "{case}");
            } else {
                assert!(!sink.calls().contains(&trace), "{case}");
            }
            assert_eq!(
                authority.described().is_empty(),
                evidence.is_none(),
                "{case}"
            );
            assert_eq!(
                sink.calls().iter().any(|call| call.contains("EC2 answers")),
                // The drained step alone has nothing else to report here:
                // the others' calls are unscripted, and the terminate
                // returns the node with its own reason.
                evidence.is_some() && !lets_go && state == "drained",
                "{case}: {:?}",
                sink.calls()
            );
            assert!(authority.terminated().is_empty(), "{case}");
        }
    }
}

/// The machines a let-go test's Node can stand for: gone, or live on the
/// recorded instance, on another one, or naming none, with whether each
/// lets the node go and the reason a wait records.
const MACHINES: [(&str, Option<Option<&str>>, bool, &str); 4] = [
    ("node gone", None, true, ""),
    ("matching providerID", Some(Some(INSTANCE)), true, ""),
    (
        "stale instance id, live node",
        Some(Some("i-0000000000000d0d0")),
        false,
        "is live on instance i-0000000000000d0d0",
    ),
    (
        "no providerID, live node",
        Some(None),
        false,
        "is live and names no EC2 instance",
    ),
];

/// `sink` with `node`'s Kubernetes Node standing for `machine`.
fn with_machine(sink: FakeSink, node: &V2Node, machine: Option<Option<&str>>) -> FakeSink {
    let name = node.k8s_node_name.clone().unwrap();
    FakeSink {
        nodes_present: machine.map(|_| vec![name.clone()]).unwrap_or_default(),
        provider_instances: machine
            .flatten()
            .map(|instance| HashMap::from([(name, instance.to_owned())]))
            .unwrap_or_default(),
        ..sink
    }
}

/// An unfenced node is let go on EC2's `terminated` for its recorded
/// instance only when that is the machine it registered: its Kubernetes
/// Node is gone, or the Node's `providerID` names the recorded instance. A
/// live Node on another instance (the recorded one is stale) or naming none
/// is not let go: the drain waits and says why.
#[tokio::test]
async fn an_unfenced_let_go_needs_the_registered_machine() {
    for (case, machine, lets_go, reason) in MACHINES {
        let node = V2Node {
            heartbeat_fresh: false,
            ..node(Some("draining"), Some(5))
        };
        let sink = with_machine(
            FakeSink {
                nodes: vec![node.clone()],
                ..FakeSink::default()
            },
            &node,
            machine,
        );
        let authority = FakeAuthority::answering(InstanceEvidence::Terminated);
        let report = run_tick(&sink, &authority).await;
        assert_eq!(
            report.let_go == [node.id],
            lets_go,
            "{case}: {:?}",
            sink.calls()
        );
        assert_eq!(called(&sink, "let_go", &node), lets_go, "{case}");
        if !lets_go {
            assert!(
                sink.calls()
                    .iter()
                    .any(|call| call.starts_with(&format!("error {}", node.id))
                        && call.contains(reason)
                        && call.ends_with("not letting it go")),
                "{case}: {:?}",
                sink.calls()
            );
        }
        assert!(authority.terminated().is_empty(), "{case}");
    }
}

/// A fenced node whose termination the drain never confirmed is let go on
/// the fenced instance's `terminated` only when that is the machine it
/// registered, as an unfenced one is; otherwise it waits and says why, and
/// dispatches nothing.
#[tokio::test]
async fn an_undispatched_fenced_let_go_needs_the_registered_machine() {
    for (case, machine, lets_go, reason) in MACHINES {
        let node = fenced(false);
        let sink = with_machine(
            FakeSink {
                nodes: vec![node.clone()],
                ..FakeSink::default()
            },
            &node,
            machine,
        );
        let authority = FakeAuthority::answering(InstanceEvidence::Terminated);
        let report = run_tick(&sink, &authority).await;
        assert_eq!(
            report.let_go == [node.id],
            lets_go,
            "{case}: {:?}",
            sink.calls()
        );
        if !lets_go {
            assert!(
                sink.calls()
                    .iter()
                    .any(|call| call.starts_with(&format!("error {}", node.id))
                        && call.contains(reason)
                        && call.ends_with("not letting it go")),
                "{case}: {:?}",
                sink.calls()
            );
        }
        assert!(authority.terminated().is_empty(), "{case}");
        assert!(!called(&sink, "delete", &node), "{case}");
    }
}

/// A dispatched fenced node's row is deleted, or the node let go by the
/// delete's guard, only once its Kubernetes Node is gone: a live Node holds
/// it whatever its `providerID` names, the recorded instance or another.
#[tokio::test]
async fn a_dispatched_delete_waits_for_any_live_node() {
    for (case, machine, _, _) in MACHINES {
        let node = V2Node {
            terminated_observed_at: Some(DB_NOW),
            ..fenced(true)
        };
        let sink = with_machine(
            FakeSink {
                nodes: vec![node.clone()],
                ..FakeSink::default()
            },
            &node,
            machine,
        );
        let authority = FakeAuthority::answering(InstanceEvidence::Terminated);
        run_tick(&sink, &authority).await;
        assert_eq!(
            called(&sink, "delete", &node),
            machine.is_none(),
            "{case}: {:?}",
            sink.calls()
        );
        assert!(!called(&sink, "let_go", &node), "{case}");
    }
}

/// The stored report carries what the loop could not record yet, each
/// evacuation with its artifact's kind, each pending entry as the node
/// reported it, its wait and whether it was running, and the two stamps.
#[test]
fn the_stored_report_names_the_evacuations_not_yet_recorded() {
    let report = DrainReport {
        evacuated: vec![evacuated("a"), evacuated("b")],
        pending: vec![DrainPending {
            since: Some(prost_types::Timestamp {
                seconds: 990,
                nanos: 0,
            }),
            reason: "uploading".to_owned(),
            ..pending("c", DrainWait::Moving)
        }],
        blocked: vec![blocked("scan failed")],
    };
    let stored = stored_report(
        &report,
        &Recording {
            records: vec![
                ("a".into(), EvacuationRecord::Recorded),
                ("b".into(), EvacuationRecord::NotYet("uploading".into())),
            ],
            since: BTreeMap::from([("b".into(), 1_000)]),
            now: 1_060,
        },
        1_000,
        Some(990),
        None,
    );
    assert_eq!(
        serde_json::to_value(&stored).unwrap(),
        serde_json::json!({
            "reported_at": 1_060,
            "evacuated_grew_at": 1_000,
            "evacuate_asked_at": 990,
            "evacuated": [
                {"sandbox_id": "a", "artifact_kind": "full", "artifact_id": "artifact"},
                {"sandbox_id": "b", "artifact_kind": "full", "artifact_id": "artifact"},
            ],
            "pending": [
                {"sandbox_id": "c", "wait": "moving", "running": false, "reason": "uploading", "since": 990, "pool_member": false},
            ],
            "blocked": [{"reason": "scan failed"}],
            "unrecorded": [{"sandbox_id": "b", "reason": "uploading", "since": 1_000}],
        })
    );
    assert_eq!(
        stored.evacuated[0].artifact_kind,
        StoredV2ArtifactKind::Full
    );
    assert_eq!(stored.pending[0].wait, StoredV2Wait::Moving);
}

/// Each drain call holds until the deadline and evacuates from it on, as
/// the listing read it by the database clock; a cancel names only the
/// generation.
#[tokio::test]
async fn a_drain_call_evacuates_from_the_deadline() {
    for evacuate in [false, true] {
        let draining = V2Node {
            evacuate,
            ..node(Some("draining"), Some(5))
        };
        let sink = FakeSink {
            nodes: vec![draining.clone()],
            responses: HashMap::from([((draining.id, false), Ok(response(5, &[])))]),
            ..FakeSink::default()
        };
        run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(sink.requests(), [drain_request(5, evacuate)], "{evacuate}");
        assert_eq!(
            drain_request(5, evacuate).op,
            Some(drain_node_request::Op::Drain(drain_node_request::Drain {
                evacuate
            }))
        );
    }
    assert_eq!(
        cancel_request(5),
        DrainNodeRequest {
            generation: 5,
            op: Some(drain_node_request::Op::Cancel(
                drain_node_request::Cancel {}
            )),
        }
    );
}

/// A drain call's answer is the drain's only as a drain report under the
/// drain's generation. Under another generation, as a cancel's result, or
/// with no result, the loop records nothing from it, names it in the last
/// error, and doesn't advance.
#[tokio::test(flavor = "current_thread")]
async fn an_answer_not_under_the_drains_generation_records_nothing() {
    for (case, response, named) in [
        (
            "an earlier generation",
            response(4, &["a"]),
            "sealed under generation 4",
        ),
        (
            "a later generation",
            response(6, &["a"]),
            "sealed under generation 6",
        ),
        ("a cancel's result", cancelled(5), "with a cancel's result"),
        (
            "no result",
            DrainNodeResponse {
                generation: 5,
                result: None,
            },
            "with no result",
        ),
    ] {
        let draining = node(Some("draining"), Some(5));
        let sink = FakeSink {
            nodes: vec![draining.clone()],
            responses: HashMap::from([((draining.id, false), Ok(response))]),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert!(report.drained.is_empty(), "{case}");
        let calls = sink.calls();
        assert!(
            !calls.iter().any(|call| call.starts_with("record")
                || call.starts_with("report")
                || call.starts_with("advance")),
            "{case}: {calls:?}"
        );
        assert!(
            calls.iter().any(|call| call.starts_with(&format!(
                "error {} the node answered DrainNode under generation 5 {named}; it records \
                 nothing from the answer",
                draining.id
            ))),
            "{case}: {calls:?}"
        );
    }
}

/// A cancel pending (a v2 row with no phase) sends `Cancel` under its
/// generation, and only a cancel's answer finishes it: the cordon's lift,
/// then the clear of the columns once the lift succeeded, only while the
/// row is still this generation's cancel. A drain-shaped answer, a call
/// that fails, and an `Aborted` one are unanswered: the error is recorded,
/// and the next tick asks again; so is a finish that
/// fails. A finish that finds the row moved on clears nothing. Each tick
/// converges the cordon first, since the node may still be sealed.
#[tokio::test(flavor = "current_thread")]
async fn a_cancel_pending_finishes_only_on_a_cancels_answer() {
    for (case, response, refusal, finish, order, clears) in [
        (
            "cancelled",
            Ok(cancelled(5)),
            None,
            None,
            &["cordon", "drain_node 5 cancel=true", "finish_cancel 5"][..],
            true,
        ),
        (
            "a drain's answer",
            Ok(response(5, &[])),
            None,
            None,
            &["cordon", "drain_node 5 cancel=true", "error"][..],
            false,
        ),
        (
            "aborted",
            Err(String::new()),
            Some(tonic::Status::aborted("in progress")),
            None,
            &["cordon", "drain_node 5 cancel=true", "error"][..],
            false,
        ),
        (
            "unreachable",
            Err("unreachable".into()),
            None,
            None,
            &["cordon", "drain_node 5 cancel=true", "error"][..],
            false,
        ),
        (
            "the uncordon fails",
            Ok(cancelled(5)),
            None,
            Some(Err("node unreachable".to_owned())),
            &[
                "cordon",
                "drain_node 5 cancel=true",
                "finish_cancel 5",
                "error",
            ][..],
            false,
        ),
        (
            "re-drained since the listing",
            Ok(cancelled(5)),
            None,
            Some(Ok(false)),
            &["cordon", "drain_node 5 cancel=true", "finish_cancel 5"][..],
            false,
        ),
    ] {
        let undrained = node(None, Some(5));
        let sink = FakeSink {
            nodes: vec![undrained.clone()],
            responses: HashMap::from([((undrained.id, true), response)]),
            refusal,
            finish_cancel: finish,
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(report.cancelled == [undrained.id], clears, "{case}");
        let id = undrained.id.to_string();
        let calls: Vec<String> = sink
            .calls()
            .into_iter()
            .filter(|call| call.contains(&id))
            .map(|call| {
                let call = call.replacen(&format!(" {id}"), "", 1);
                if call.starts_with("error") {
                    "error".to_owned()
                } else {
                    call
                }
            })
            .collect();
        assert_eq!(calls, order, "{case}");
    }
}

/// The pending entries a report lists running go to the drain's observed
/// set with the report, and the evacuations recorded to `evacuated_total`;
/// nothing else does.
#[tokio::test]
async fn a_report_adds_its_running_and_recorded_sandboxes() {
    let draining = node(Some("draining"), Some(5));
    let sink = FakeSink {
        nodes: vec![draining.clone()],
        responses: HashMap::from([(
            (draining.id, false),
            Ok(answer(
                5,
                DrainReport {
                    evacuated: vec![evacuated("suspended"), evacuated("late")],
                    pending: vec![
                        pending("held", DrainWait::Hold),
                        pending("paused", DrainWait::Moving),
                        DrainPending {
                            running: true,
                            ..pending("suspending", DrainWait::Moving)
                        },
                    ],
                    ..DrainReport::default()
                },
            )),
        )]),
        records: HashMap::from([(
            "late".to_owned(),
            EvacuationRecord::NotYet("not projected yet".into()),
        )]),
        ..FakeSink::default()
    };
    run_tick(&sink, &FakeAuthority::ok()).await;
    assert_eq!(
        sink.added(),
        [(
            vec!["held".to_owned(), "suspending".to_owned()],
            vec!["suspended".to_owned()]
        )]
    );
}

/// A running warm-pool member is no user's sandbox: of a report with a
/// running pool member and a running user sandbox, only the user sandbox
/// joins the observed set. The stored report keeps the member flagged.
#[tokio::test]
async fn a_running_pool_member_is_not_observed() {
    let draining = node(Some("draining"), Some(5));
    let sink = FakeSink {
        nodes: vec![draining.clone()],
        responses: HashMap::from([(
            (draining.id, false),
            Ok(answer(
                5,
                DrainReport {
                    pending: vec![
                        DrainPending {
                            pool_member: true,
                            ..pending("member", DrainWait::Hold)
                        },
                        pending("user", DrainWait::Hold),
                    ],
                    ..DrainReport::default()
                },
            )),
        )]),
        ..FakeSink::default()
    };
    run_tick(&sink, &FakeAuthority::ok()).await;
    assert_eq!(sink.added(), [(vec!["user".to_owned()], Vec::new())]);
    let stored = sink.stored();
    assert!(stored.pending[0].pool_member && !stored.pending[1].pool_member);
}

/// A tick counts the sandboxes its drains have seen running that are still
/// suspended past the config's bound once, with that bound.
#[tokio::test(flavor = "current_thread")]
async fn a_tick_counts_still_suspended_rows_once_with_its_bound() {
    let counted = node(Some("drained"), Some(5));
    let none = node(Some("terminating"), Some(6));
    let sink = FakeSink {
        nodes: vec![counted.clone(), none.clone()],
        responses: HashMap::from([((none.id, false), Ok(response(6, &[])))]),
        fence: Some(Fence::Moved),
        still_suspended: HashMap::from([(counted.id, 3)]),
        ..FakeSink::default()
    };
    let config = V2LoopConfig {
        still_suspended_after: Duration::from_secs(42),
        ..V2LoopConfig::default()
    };
    tick(&sink, &FakeAuthority::ok(), &V2LoopState::new(config)).await;
    assert_eq!(*sink.counted.lock().unwrap(), [42]);
}

/// A tick that lists no v2 node, every tick with drain v2 off, counts
/// nothing and calls nothing: its list is the only statement it runs.
#[tokio::test]
async fn a_tick_with_no_v2_node_counts_nothing() {
    let sink = FakeSink::default();
    let report = run_tick(&sink, &FakeAuthority::ok()).await;
    assert_eq!(report, V2TickReport::default());
    assert!(sink.counted.lock().unwrap().is_empty());
    assert!(sink.calls().is_empty(), "{:?}", sink.calls());
}

/// The gauges count each row once: a row the node reports twice pending is
/// one pending row, a held row with another artifact's upload started for it
/// is pending, and an
/// unrecorded evacuation is pending. `blocked` counts the node-wide
/// problems.
#[test]
fn a_row_is_counted_once_however_many_entries_name_it() {
    let report = DrainReport {
        evacuated: vec![evacuated("late")],
        pending: vec![
            pending("twice", DrainWait::External),
            pending("twice", DrainWait::Moving),
            pending("disk", DrainWait::Moving),
            pending("held", DrainWait::Hold),
            pending("busy", DrainWait::Hold),
            pending("busy", DrainWait::Moving),
        ],
        blocked: vec![
            blocked("orphan inventory scan failed"),
            blocked("untracked runtime process 42"),
        ],
    };
    let recording = Recording {
        records: vec![(
            "late".into(),
            EvacuationRecord::NotYet("not projected yet".into()),
        )],
        since: BTreeMap::from([("late".into(), 0)]),
        now: 60,
    };
    assert_eq!(
        outstanding_rows(&report, &recording),
        OutstandingRows {
            blocked: 2,
            pending: 4,
            held: 1,
        }
    );
}

const MINUTE: i64 = 60;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

/// A drain is stalled once it evacuates, its report isn't finished, and the
/// set its node reports evacuated hasn't grown for the bound since the
/// later of its last growth and the first evacuating tick whose report the
/// loop stored. A drain that holds never is. A report without the stamp,
/// stored while the drain held or by a controller from before the stamp,
/// starts the clock at the first evacuating tick, so a hold shortened into
/// the past doesn't stall at once.
#[test]
fn a_drain_stalls_only_once_evacuating_with_nothing_evacuated_for_the_bound() {
    let bound = V2LoopConfig::default().stall_bound;
    // (case, evacuates, the stored report's grew-at and asked-at stamps or
    // none stored, the deadline, finished, stalls)
    for (case, evacuate, stored, deadline, finished, stalls) in [
        (
            "holding, a day since it grew",
            false,
            Some((DB_NOW - DAY, None)),
            DB_NOW + 1,
            false,
            false,
        ),
        (
            "asked 14 minutes ago",
            true,
            Some((DB_NOW - DAY, Some(DB_NOW - 14 * MINUTE))),
            DB_NOW - DAY,
            false,
            false,
        ),
        (
            "asked 15 minutes ago",
            true,
            Some((DB_NOW - DAY, Some(DB_NOW - 15 * MINUTE))),
            DB_NOW - DAY,
            false,
            true,
        ),
        (
            "grew 14 minutes ago, asked an hour ago",
            true,
            Some((DB_NOW - 14 * MINUTE, Some(DB_NOW - HOUR))),
            DB_NOW - DAY,
            false,
            false,
        ),
        (
            "grew 15 minutes ago, asked an hour ago",
            true,
            Some((DB_NOW - 15 * MINUTE, Some(DB_NOW - HOUR))),
            DB_NOW - DAY,
            false,
            true,
        ),
        (
            "finished, asked an hour ago",
            true,
            Some((DB_NOW - DAY, Some(DB_NOW - HOUR))),
            DB_NOW - DAY,
            true,
            false,
        ),
        (
            "a hold shortened a day into the past, first evacuating tick",
            true,
            Some((DB_NOW - DAY, None)),
            DB_NOW - DAY,
            false,
            false,
        ),
        (
            "no report stored yet, deadline a day ago",
            true,
            None,
            DB_NOW - DAY,
            false,
            false,
        ),
        (
            "a report without the stamp, an hour past the deadline",
            true,
            Some((DB_NOW - DAY, None)),
            DB_NOW - HOUR,
            false,
            false,
        ),
    ] {
        let node = V2Node {
            evacuate,
            deadline_at: Some(deadline),
            report: stored.map(|(evacuated_grew_at, evacuate_asked_at)| StoredV2Report {
                reported_at: DB_NOW - DAY,
                evacuated_grew_at,
                evacuate_asked_at,
                ..StoredV2Report::default()
            }),
            ..node(Some("draining"), Some(5))
        };
        // Nothing new evacuated.
        let grew_at = evacuated_grew_at(&node, &DrainReport::default());
        let stall = stalled(finished, node.evacuate, grew_at, DB_NOW, bound, 2, 1);
        assert_eq!(stall.is_some(), stalls, "{case}");
        if let Some(stall) = stall {
            assert!(
                stall.starts_with("the drain is stalled: no sandbox evacuated for over 15 minutes"),
                "{case}: {stall}"
            );
            assert!(stall.contains("(2 pending, 1 blocked)"), "{case}: {stall}");
        }
    }
    // A shorter bound, as the test hook sets it, stalls sooner.
    let stall = stalled(
        false,
        true,
        DB_NOW - 30,
        DB_NOW,
        Duration::from_secs(30),
        0,
        1,
    );
    assert!(
        stall.is_some_and(|stall| stall.contains("for over 30 seconds")),
        "a 30 s bound"
    );
}

/// The stall clock a report stores, which is what the next tick, by a
/// controller that restarted in between, reads back: a drain past its
/// deadline whose node reports no new evacuation stalls 15 minutes after
/// the first tick that asked it to evacuate under another controller, and
/// stays stalled; a report naming a new evacuation clears it and starts the
/// clock again. A hold before the deadline is never stalled, and a hold
/// shortened into the past starts the clock at its first evacuating tick.
/// The stall is in `drain_last_error`; the stored stamp plus the bound is
/// when it began.
#[tokio::test(flavor = "current_thread")]
async fn the_stall_clock_survives_a_controller_restart() {
    let deadline = DB_NOW + HOUR;
    let draining = V2Node {
        deadline_at: Some(deadline),
        evacuate: false,
        ..node(Some("draining"), Some(5))
    };
    let held = |evacuated_ids: &[&str]| {
        Ok(answer(
            5,
            DrainReport {
                evacuated: evacuated_ids.iter().map(|id| evacuated(id)).collect(),
                pending: vec![pending("running", DrainWait::Hold)],
                ..DrainReport::default()
            },
        ))
    };
    let first = FakeSink {
        nodes: vec![draining.clone()],
        responses: HashMap::from([((draining.id, false), held(&["a"]))]),
        ..FakeSink::default()
    };
    run_tick(&first, &FakeAuthority::ok()).await;
    let mut stored = first.stored();
    assert_eq!(stored.evacuated_grew_at, DB_NOW);

    assert_eq!(stored.evacuate_asked_at, None, "holding");
    // The first tick that asks the node to evacuate.
    let asked = deadline + MINUTE;
    for (case, at, evacuated_ids, grew_at, stalls) in [
        (
            "holding until just before the deadline",
            deadline - 1,
            &["a"][..],
            DB_NOW,
            false,
        ),
        ("the first evacuating tick", asked, &["a"][..], asked, false),
        (
            "14 minutes after it",
            asked + 14 * MINUTE,
            &["a"][..],
            asked,
            false,
        ),
        (
            "15 minutes after it",
            asked + 15 * MINUTE,
            &["a"][..],
            asked,
            true,
        ),
        (
            "still nothing new, later",
            deadline + HOUR,
            &["a"][..],
            asked,
            true,
        ),
        (
            "a new evacuation",
            deadline + 2 * HOUR,
            &["a", "b"][..],
            deadline + 2 * HOUR,
            false,
        ),
        (
            "one fewer reported is no growth",
            deadline + 2 * HOUR + 15 * MINUTE,
            &["b"][..],
            deadline + 2 * HOUR,
            true,
        ),
    ] {
        // Another controller, with nothing but the stored report.
        let relisted = V2Node {
            db_now: at,
            evacuate: at >= deadline,
            report: Some(stored.clone()),
            ..draining.clone()
        };
        let next = FakeSink {
            nodes: vec![relisted.clone()],
            responses: HashMap::from([((relisted.id, false), held(evacuated_ids))]),
            ..FakeSink::default()
        };
        run_tick(&next, &FakeAuthority::ok()).await;
        stored = next.stored();
        assert_eq!(stored.evacuated_grew_at, grew_at, "{case}");
        if at >= deadline {
            assert_eq!(stored.evacuate_asked_at, Some(asked), "{case}");
        }
        assert_eq!(
            next.calls().iter().any(
                |call| call.starts_with(&format!("error {} the drain is stalled", relisted.id))
            ),
            stalls,
            "{case}: {:?}",
            next.calls()
        );
    }
}

/// Each bound has its test hook, read in whole seconds through
/// `pplx_space_test_hooks::test_hook`; an unset, zero or unreadable hook
/// keeps the default, and the dispatch base never exceeds its cap.
#[test]
fn the_loop_config_reads_its_test_hooks() {
    let config = |vars: &[(&str, &str)]| {
        let mut env = pplx_space_test_env::TestEnv::default();
        for (name, value) in vars {
            env.set(name, value);
        }
        V2LoopConfig::from_environment(&env)
    };
    assert_eq!(config(&[]), V2LoopConfig::default());
    assert_eq!(
        V2LoopConfig::default(),
        V2LoopConfig {
            stall_bound: Duration::from_secs(900),
            still_suspended_after: Duration::from_secs(900),
            terminate_bound: Duration::from_secs(900),
            terminate_recheck: false,
            dispatch_backoff_base: Duration::from_secs(10),
        }
    );
    assert_eq!(
        config(&[
            (STALL_BOUND_TEST_ENV, "30"),
            (STILL_SUSPENDED_AFTER_TEST_ENV, "40"),
            (TERMINATE_BOUND_TEST_ENV, "50"),
            (DISPATCH_BACKOFF_BASE_TEST_ENV, "2"),
        ]),
        V2LoopConfig {
            stall_bound: Duration::from_secs(30),
            still_suspended_after: Duration::from_secs(40),
            terminate_bound: Duration::from_secs(50),
            terminate_recheck: false,
            dispatch_backoff_base: Duration::from_secs(2),
        }
    );
    assert_eq!(
        config(&[
            (STALL_BOUND_TEST_ENV, "0"),
            (TERMINATE_BOUND_TEST_ENV, "soon")
        ]),
        V2LoopConfig::default()
    );
    assert_eq!(
        config(&[(DISPATCH_BACKOFF_BASE_TEST_ENV, "600")]).dispatch_backoff_base,
        DISPATCH_BACKOFF_CAP
    );
}

/// A registration that replaces a node's machine after the tick listed it,
/// before its step, leaves the step with nothing to act on: in every phase
/// that cordons or calls the node, nothing is cordoned, no `DrainNode` call
/// or lift is made, no error is recorded and no terminate is refused. The
/// next listing decides.
#[tokio::test]
async fn a_registration_replaced_after_the_listing_gets_no_effect() {
    for (case, phase) in [
        ("draining", Some("draining")),
        ("drained", Some("drained")),
        ("terminating", Some("terminating")),
        ("cancel", None),
    ] {
        // An earlier status, which a tick that acted on nothing keeps.
        let target = V2Node {
            last_error: Some("an earlier status".to_owned()),
            ..node(phase, Some(5))
        };
        let sink = FakeSink {
            nodes: vec![target.clone()],
            responses: HashMap::from([
                ((target.id, false), Ok(response(5, &[]))),
                ((target.id, true), Ok(cancelled(5))),
            ]),
            replaced_after_listing: Some("uid-replacement".to_owned()),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(report, V2TickReport::default(), "{case}");
        assert!(sink.requests().is_empty(), "{case}");
        let calls = sink.calls();
        for effect in [
            "cordon",
            "drain_node",
            "finish_cancel",
            "error",
            "clear",
            "return",
            "fence",
        ] {
            assert!(
                !called(&sink, effect, &target),
                "{case}: {effect}: {calls:?}"
            );
        }
    }
}

/// A registration that keeps the drain (the same instance, say) but lands
/// between a node's cordon and the call after it leaves the step with
/// nothing more to act on: the cordon went through, and no `DrainNode` call
/// is made, no lift, report or error recorded, and no terminate refused or
/// fenced. The next listing decides.
#[tokio::test]
async fn a_registration_replaced_after_the_cordon_gets_no_further_effect() {
    for (case, phase) in [
        ("draining", Some("draining")),
        ("terminating", Some("terminating")),
        ("cancel", None),
    ] {
        // An earlier status, which a tick that acted on nothing keeps.
        let target = V2Node {
            last_error: Some("an earlier status".to_owned()),
            ..node(phase, Some(5))
        };
        let sink = FakeSink {
            nodes: vec![target.clone()],
            responses: HashMap::from([
                ((target.id, false), Ok(response(5, &[]))),
                ((target.id, true), Ok(cancelled(5))),
            ]),
            replaced_after_cordon: Some("uid-replacement".to_owned()),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(report, V2TickReport::default(), "{case}");
        assert!(sink.requests().is_empty(), "{case}");
        let calls = sink.calls();
        assert!(called(&sink, "cordon", &target), "{case}: {calls:?}");
        for effect in [
            "drain_node",
            "finish_cancel",
            "error",
            "clear",
            "report",
            "return",
            "fence",
        ] {
            assert!(
                !called(&sink, effect, &target),
                "{case}: {effect}: {calls:?}"
            );
        }
    }
}

/// A tick asks EC2 once, about every instance it asks about, however many
/// nodes ask: each stale unfenced node and each fenced one. Each node reads
/// the answer for its own instance: one EC2 doesn't list doesn't hide
/// another's `terminated`.
#[tokio::test]
async fn a_tick_asks_ec2_once_for_every_node() {
    const TERMINATED: &str = "i-000000000000a0a0a";
    const UNKNOWN: &str = "i-000000000000b0b0b";
    let stale = |instance: &str| V2Node {
        instance_id: Some(instance.to_owned()),
        heartbeat_fresh: false,
        ..node(Some("drained"), Some(5))
    };
    let terminated = stale(TERMINATED);
    let unknown = stale(UNKNOWN);
    let running = stale(INSTANCE);
    let fenced = V2Node {
        fence: Some("i-000000000000c0c0c".to_owned()),
        ..fenced(true)
    };
    let sink = FakeSink {
        nodes: vec![
            terminated.clone(),
            unknown.clone(),
            running.clone(),
            fenced.clone(),
        ],
        ..FakeSink::default()
    };
    let authority = FakeAuthority {
        answers: HashMap::from([
            (TERMINATED.to_owned(), InstanceEvidence::Terminated),
            (UNKNOWN.to_owned(), InstanceEvidence::NotListed),
        ]),
        ..FakeAuthority::ok()
    };
    let report = run_tick(&sink, &authority).await;
    assert_eq!(*authority.describe_calls.lock().unwrap(), 1);
    let mut described = authority.described();
    described.sort();
    assert_eq!(
        described,
        [
            INSTANCE,
            "i-000000000000a0a0a",
            "i-000000000000b0b0b",
            "i-000000000000c0c0c",
        ]
    );
    assert_eq!(report.let_go, [terminated.id]);
    for kept in [&unknown, &running] {
        assert!(!called(&sink, "let_go", kept), "{:?}", sink.calls());
    }
}

/// A tick's EC2 lookup asks in batches of at most 200 instances, and each
/// batch stands alone. The first answers one instance `terminated` and
/// lists none of the others; the second fails; the third takes longer than
/// the lookup's bound; the fourth is never asked. The first batch's
/// instances keep their answers, and each other batch's instances read
/// unknown: the second's with the error it failed with.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_failed_ec2_batch_takes_only_its_own_instances_unknown() {
    let ids: Vec<String> = (0..700).map(|n| format!("i-{n:017x}")).collect();
    let asked: Vec<&str> = ids.iter().map(String::as_str).collect();
    let sent = Mutex::new(Vec::new());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let answers = evidence_by_batch(&asked, deadline, |request: Vec<String>| {
        sent.lock().unwrap().push(request.len());
        let call = sent.lock().unwrap().len();
        let first = request[0].clone();
        async move {
            match call {
                1 => Ok(vec![pplx_space_aws_client::ec2::Instance {
                    instance_id: first,
                    state: "terminated".to_owned(),
                }]),
                2 => Err("throttled".to_owned()),
                _ => {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok(Vec::new())
                }
            }
        }
    })
    .await;
    assert_eq!(
        *sent.lock().unwrap(),
        [200, 200, 200],
        "the fourth isn't asked"
    );
    assert_eq!(answers.len(), 700);
    assert_eq!(answers[&ids[0]], InstanceEvidence::Terminated);
    assert_eq!(answers[&ids[199]], InstanceEvidence::NotListed);
    for id in &ids[200..400] {
        assert_eq!(
            answers[id],
            InstanceEvidence::Unknown("throttled".to_owned()),
            "{id}"
        );
    }
    for id in &ids[400..700] {
        assert!(
            matches!(answers[id], InstanceEvidence::Unknown(_)),
            "{id}: {:?}",
            answers[id]
        );
    }
}

/// EC2's answer for each instance one call asked about, from what it listed:
/// an instance it doesn't list is not listed, beside the others' answers,
/// and one listed twice may still run.
#[test]
fn one_ec2_answer_reads_per_instance() {
    let listed = |instance_id: &str, state: &str| pplx_space_aws_client::ec2::Instance {
        instance_id: instance_id.to_owned(),
        state: state.to_owned(),
    };
    let answers = evidence_by_id(
        &["i-a", "i-b", "i-c", "i-d"],
        vec![
            listed("i-b", "terminated"),
            listed("i-c", "running"),
            listed("i-c", "running"),
            listed("i-d", "shutting-down"),
            listed("i-z", "terminated"),
        ],
    );
    assert_eq!(
        answers,
        HashMap::from([
            ("i-a".to_owned(), InstanceEvidence::NotListed),
            ("i-b".to_owned(), InstanceEvidence::Terminated),
            (
                "i-c".to_owned(),
                InstanceEvidence::Listed("listed 2 times".to_owned())
            ),
            ("i-d".to_owned(), InstanceEvidence::ShuttingDown),
        ])
    );
}

/// A fenced node's next check waits out the backoff from when its step
/// finished waiting on its calls, not from when the step started: a Node
/// lookup, or an Auto Scaling call, that takes longer than the backoff
/// doesn't let the next tick ask again at once.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_backoff_counts_from_after_the_calls_it_waited_on() {
    let config = V2LoopConfig {
        dispatch_backoff_base: Duration::from_secs(3),
        ..V2LoopConfig::default()
    };

    let undispatched = fenced(false);
    let sink = FakeSink {
        nodes: vec![undispatched],
        ..FakeSink::default()
    };
    let authority = FakeAuthority {
        terminate_takes: Some(Duration::from_secs(10)),
        ..FakeAuthority::answering(InstanceEvidence::Listed("running".to_owned()))
    };
    let state = V2LoopState::new(config);
    tick(&sink, &authority, &state).await;
    assert_eq!(
        authority.terminated().len(),
        1,
        "the termination is dispatched"
    );
    tick(&sink, &authority, &state).await;
    assert_eq!(
        authority.described().len(),
        1,
        "the backoff holds the ask after the Auto Scaling call"
    );
    tokio::time::advance(config.dispatch_backoff_base).await;
    tick(&sink, &authority, &state).await;
    assert_eq!(authority.described().len(), 2, "the backoff ran out");

    let node = fenced(true);
    let sink = FakeSink {
        nodes: vec![node.clone()],
        nodes_present: vec![node.k8s_node_name.clone().expect("a name")],
        node_lookup_takes: Some(Duration::from_secs(10)),
        ..FakeSink::default()
    };
    let authority = FakeAuthority::answering(InstanceEvidence::Terminated);
    let state = V2LoopState::new(config);
    tick(&sink, &authority, &state).await;
    tick(&sink, &authority, &state).await;
    assert_eq!(authority.described().len(), 1, "the backoff holds the ask");
    tokio::time::advance(config.dispatch_backoff_base).await;
    tick(&sink, &authority, &state).await;
    assert_eq!(authority.described().len(), 2, "the backoff ran out");
}

/// The status writes of `node` this tick, in order: `Some(text)` for a
/// status, `None` for a clear.
fn status_writes(sink: &FakeSink, node: &V2Node) -> Vec<Option<String>> {
    sink.calls()
        .iter()
        .filter_map(|call| {
            if let Some(text) = call.strip_prefix(&format!("error {} ", node.id)) {
                Some(Some(text.to_owned()))
            } else {
                call.starts_with(&format!("clear {} ", node.id))
                    .then_some(None)
            }
        })
        .collect()
}

/// The tick writes a node's status at most once, from its outcome: nothing
/// when it reads what the row holds already, once when it changes (the
/// stall wins over a cordon error, with no clear between them), a clear
/// when the tick has nothing to report, and nothing over a status a guarded
/// transition wrote with its move this tick.
#[tokio::test]
async fn a_tick_writes_a_nodes_status_once_and_only_when_it_changes() {
    const UNANSWERED: &str = "DrainNode failed: unscripted";
    let stalled_report = || {
        Ok(answer(
            5,
            DrainReport {
                pending: vec![pending("c", DrainWait::Moving)],
                ..DrainReport::default()
            },
        ))
    };
    let stale_report = |since: i64| StoredV2Report {
        reported_at: since,
        evacuated_grew_at: since,
        evacuate_asked_at: Some(since),
        ..StoredV2Report::default()
    };
    // (case, node, the answer to its drain call, its cordon's failure, the
    // writes expected)
    type Case = (
        &'static str,
        V2Node,
        Option<Result<DrainNodeResponse, String>>,
        Option<CordonFailure>,
        Vec<Option<String>>,
    );
    let cases: Vec<Case> = vec![
        (
            "unchanged",
            V2Node {
                last_error: Some(UNANSWERED.to_owned()),
                ..node(Some("draining"), Some(5))
            },
            None,
            None,
            vec![],
        ),
        (
            "changed",
            V2Node {
                last_error: Some("an older status".to_owned()),
                ..node(Some("draining"), Some(5))
            },
            None,
            None,
            vec![Some(UNANSWERED.to_owned())],
        ),
        (
            "stalled, with a cordon error",
            V2Node {
                report: Some(stale_report(DB_NOW - HOUR)),
                ..node(Some("draining"), Some(5))
            },
            Some(stalled_report()),
            Some(CordonFailure::Other("the API server timed out".to_owned())),
            vec![Some(
                "the drain is stalled: no sandbox evacuated for over 15 minutes since the \
                 drain began evacuating or last evacuated one (1 pending, 0 blocked)"
                    .to_owned(),
            )],
        ),
        (
            "nothing to report",
            V2Node {
                last_error: Some(UNANSWERED.to_owned()),
                ..node(Some("draining"), Some(5))
            },
            Some(Ok(response(5, &[]))),
            None,
            vec![None],
        ),
        (
            "a terminate's refusal, written with its move",
            V2Node {
                last_error: Some("an older status".to_owned()),
                ..node(Some("terminating"), Some(5))
            },
            Some(stalled_report()),
            None,
            vec![],
        ),
    ];
    for (case, target, answer, cordon_error, writes) in cases {
        let sink = FakeSink {
            nodes: vec![target.clone()],
            responses: answer
                .map(|answer| HashMap::from([((target.id, false), answer)]))
                .unwrap_or_default(),
            cordon_error,
            ..FakeSink::default()
        };
        run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(
            status_writes(&sink, &target),
            writes,
            "{case}: {:?}",
            sink.calls()
        );
    }
}

/// A drained node shows a failed cordon, and the next tick whose cordon
/// converges clears it. Why a terminate returned it to drained stays: a
/// tick whose cordon fails doesn't replace it, and the next good tick keeps
/// it.
#[tokio::test]
async fn a_drained_nodes_error_clears_once_its_tick_succeeds() {
    const FAILED: &str = "cordon convergence failed: timeout";
    let failed_cordon = || Some(CordonFailure::Other("timeout".to_owned()));
    let drained = node(Some("drained"), Some(5));
    let failing = FakeSink {
        nodes: vec![drained.clone()],
        cordon_error: failed_cordon(),
        ..FakeSink::default()
    };
    run_tick(&failing, &FakeAuthority::ok()).await;
    assert_eq!(status_writes(&failing, &drained), [Some(FAILED.to_owned())]);

    let showing = V2Node {
        last_error: Some(FAILED.to_owned()),
        ..drained.clone()
    };
    let succeeding = FakeSink {
        nodes: vec![showing.clone()],
        ..FakeSink::default()
    };
    run_tick(&succeeding, &FakeAuthority::ok()).await;
    assert_eq!(status_writes(&succeeding, &showing), [None]);

    let returned = V2Node {
        last_error: Some(NO_INSTANCE_TO_TERMINATE.to_owned()),
        ..drained
    };
    let refused_and_failing = FakeSink {
        nodes: vec![returned.clone()],
        cordon_error: failed_cordon(),
        ..FakeSink::default()
    };
    run_tick(&refused_and_failing, &FakeAuthority::ok()).await;
    assert!(
        status_writes(&refused_and_failing, &returned).is_empty(),
        "{:?}",
        refused_and_failing.calls()
    );
    let keeping = FakeSink {
        nodes: vec![returned.clone()],
        ..FakeSink::default()
    };
    run_tick(&keeping, &FakeAuthority::ok()).await;
    assert!(
        status_writes(&keeping, &returned).is_empty(),
        "{:?}",
        keeping.calls()
    );
}

/// A terminating node that records no instance to terminate is decided by
/// its terminate transaction, not by the listing: with a finished fresh
/// report, the transaction finds no instance and returns the node to
/// drained with that reason, once; the next tick finds it drained, keeps
/// the reason and doesn't return it again. A node whose instance a
/// registration of the same machine recorded after the listing isn't
/// returned: its call's re-read finds it moved on, nothing is written, and
/// the next tick lists it with its instance.
#[tokio::test]
async fn a_terminate_with_no_instance_returns_to_drained_once() {
    let terminating = V2Node {
        instance_id: None,
        ..node(Some("terminating"), Some(5))
    };
    let sink = FakeSink {
        nodes: vec![terminating.clone()],
        responses: HashMap::from([((terminating.id, false), Ok(response(5, &[])))]),
        fence: Some(Fence::NoInstance),
        ..FakeSink::default()
    };
    let report = run_tick(&sink, &FakeAuthority::ok()).await;
    assert_eq!(report.returned, [terminating.id]);
    let calls = sink.calls();
    let position = |prefix: &str| {
        calls
            .iter()
            .position(|call| call.starts_with(&format!("{prefix} {}", terminating.id)))
    };
    let (Some(call_at), Some(fence_at), Some(return_at)) = (
        position("drain_node"),
        position("fence"),
        position("return"),
    ) else {
        panic!("a call, the terminate transaction and the return: {calls:?}");
    };
    assert!(call_at < fence_at && fence_at < return_at, "{calls:?}");
    assert!(
        calls.contains(&format!(
            "return {} 5 {NO_INSTANCE_TO_TERMINATE}",
            terminating.id
        )),
        "{calls:?}"
    );

    let returned = V2Node {
        phase: Some("drained".to_owned()),
        last_error: Some(NO_INSTANCE_TO_TERMINATE.to_owned()),
        ..terminating.clone()
    };
    let next = FakeSink {
        nodes: vec![returned.clone()],
        ..FakeSink::default()
    };
    let report = run_tick(&next, &FakeAuthority::ok()).await;
    assert_eq!(report, V2TickReport::default());
    assert!(!called(&next, "return", &returned), "{:?}", next.calls());
    assert!(
        status_writes(&next, &returned).is_empty(),
        "{:?}",
        next.calls()
    );

    let filled = FakeSink {
        nodes: vec![terminating.clone()],
        responses: HashMap::from([((terminating.id, false), Ok(response(5, &[])))]),
        fence: Some(Fence::NoInstance),
        instance_registered_after_listing: Some(INSTANCE.to_owned()),
        ..FakeSink::default()
    };
    let report = run_tick(&filled, &FakeAuthority::ok()).await;
    assert_eq!(report, V2TickReport::default());
    for effect in ["drain_node", "fence", "return", "error", "clear"] {
        assert!(
            !called(&filled, effect, &terminating),
            "{effect}: {:?}",
            filled.calls()
        );
    }
}

/// What a terminate that a fresh report refuses publishes depends on what
/// the return to `drained` did, and the terminating path never publishes a
/// stall. Returned, the node publishes the rows a draining tick publishes
/// for that report, with the stall off, though the draining path reads the
/// same report stalled; a return whose write failed publishes the same,
/// its status saying the write failed. A return the guard refused acted on
/// nothing and changes no gauge. A fresh call the node
/// doesn't answer counts as unanswered on the draining path and changes no
/// gauge on the terminating one: nothing calls a drained node.
#[tokio::test]
async fn a_refused_terminate_publishes_what_its_return_did() {
    /// What the terminating path publishes, given the draining path's
    /// report gauges for the same answer.
    #[derive(Clone, Copy, Debug)]
    enum Expect {
        Unstalled,
        Kept,
    }
    let report = || {
        Ok(answer(
            5,
            DrainReport {
                evacuated: vec![evacuated("a")],
                pending: vec![
                    pending("b", DrainWait::Hold),
                    pending("c", DrainWait::Moving),
                ],
                blocked: vec![blocked("scan failed")],
            },
        ))
    };
    for (case, answer, returned, expect) in [
        (
            "returned",
            Some(report()),
            Ok(true),
            Some(Expect::Unstalled),
        ),
        (
            "the return's write failed",
            Some(report()),
            Err("statement timeout".to_owned()),
            Some(Expect::Unstalled),
        ),
        (
            "the return's guard missed",
            Some(report()),
            Ok(false),
            Some(Expect::Kept),
        ),
        ("no answer", None, Ok(true), None),
    ] {
        let mut gauges = Vec::new();
        for phase in ["draining", "terminating"] {
            // The node reported `a` evacuated an hour ago and nothing since,
            // so the draining path reads the report stalled.
            let target = V2Node {
                report: Some(StoredV2Report {
                    evacuated_grew_at: DB_NOW - HOUR,
                    evacuate_asked_at: Some(DB_NOW - HOUR),
                    evacuated: vec![StoredV2Evacuated {
                        sandbox_id: "a".to_owned(),
                        artifact_kind: StoredV2ArtifactKind::Full,
                        artifact_id: "artifact".to_owned(),
                    }],
                    ..StoredV2Report::default()
                }),
                deadline_at: Some(DB_NOW - HOUR),
                ..node(Some(phase), Some(5))
            };
            let sink = FakeSink {
                nodes: vec![target.clone()],
                responses: answer
                    .clone()
                    .map(|answer| HashMap::from([((target.id, false), answer)]))
                    .unwrap_or_default(),
                records: HashMap::from([(
                    "a".to_owned(),
                    EvacuationRecord::NotYet("uploading".into()),
                )]),
                return_drained: Some(returned.clone()),
                ..FakeSink::default()
            };
            let outcome = step(
                &sink,
                &FakeAuthority::ok(),
                &target,
                None,
                &V2LoopState::default(),
            )
            .await;
            gauges.push(outcome.gauges);
        }
        let (draining, terminating) = (gauges[0], gauges[1]);
        let Some(expect) = expect else {
            assert_eq!(draining, Gauges::Unanswered, "{case}");
            assert_eq!(terminating, Gauges::Kept, "{case}");
            continue;
        };
        let Gauges::Report {
            rows,
            stalled: true,
        } = draining
        else {
            panic!("{case}: the draining path reads the report stalled: {draining:?}");
        };
        let expected = match expect {
            Expect::Unstalled => Gauges::Report {
                rows,
                stalled: false,
            },
            Expect::Kept => Gauges::Kept,
        };
        assert_eq!(terminating, expected, "{case}");
    }
}

/// What a terminate whose fresh report is finished publishes depends on
/// what its terminate transaction did. A fence, a held fence, a node that
/// records no instance and is returned to drained, or whose return's write
/// failed, and a transaction that failed publish the report's gauges, with
/// nothing stalled; a row that moved on since the listing, and a return its
/// guard refused, acted on nothing and change no gauge.
#[tokio::test]
async fn a_finished_terminate_publishes_what_its_transaction_did() {
    for (case, fence, fence_error, returned, publishes) in [
        ("fenced", None, None, Ok(true), true),
        (
            "held",
            Some(Fence::Held("terminate held".to_owned())),
            None,
            Ok(true),
            true,
        ),
        ("moved", Some(Fence::Moved), None, Ok(true), false),
        (
            "no instance, returned",
            Some(Fence::NoInstance),
            None,
            Ok(true),
            true,
        ),
        (
            "no instance, the return's write failed",
            Some(Fence::NoInstance),
            None,
            Err("statement timeout".to_owned()),
            true,
        ),
        (
            "no instance, the return's guard missed",
            Some(Fence::NoInstance),
            None,
            Ok(false),
            false,
        ),
        (
            "the transaction failed",
            None,
            Some("lock timeout".to_owned()),
            Ok(true),
            true,
        ),
    ] {
        let target = node(Some("terminating"), Some(5));
        let sink = FakeSink {
            nodes: vec![target.clone()],
            responses: HashMap::from([((target.id, false), Ok(response(5, &[])))]),
            fence,
            fence_error,
            return_drained: Some(returned),
            ..FakeSink::default()
        };
        let outcome = step(
            &sink,
            &FakeAuthority::ok(),
            &target,
            None,
            &V2LoopState::default(),
        )
        .await;
        if publishes {
            assert!(
                matches!(outcome.gauges, Gauges::Report { stalled: false, .. }),
                "{case}: {:?}",
                outcome.gauges
            );
        } else {
            assert_eq!(outcome.gauges, Gauges::Kept, "{case}");
        }
    }
}

/// A terminating node whose fresh call finds another call in progress on
/// the node stays terminating and fences nothing, across ticks; its status
/// says so, written once.
#[tokio::test]
async fn an_aborted_terminate_call_keeps_the_node_terminating() {
    let terminating = node(Some("terminating"), Some(5));
    for last_error in [None, Some(TERMINATE_WAITS_FOR_A_CALL.to_owned())] {
        let listed = V2Node {
            last_error: last_error.clone(),
            ..terminating.clone()
        };
        let sink = FakeSink {
            nodes: vec![listed.clone()],
            refusal: Some(tonic::Status::aborted("in progress")),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert_eq!(report, V2TickReport::default(), "{last_error:?}");
        for moved in ["fence", "return"] {
            assert!(
                !called(&sink, moved, &listed),
                "{moved}: {:?}",
                sink.calls()
            );
        }
        let expected = if last_error.is_some() {
            vec![]
        } else {
            vec![Some(TERMINATE_WAITS_FOR_A_CALL.to_owned())]
        };
        assert_eq!(status_writes(&sink, &listed), expected, "{last_error:?}");
    }
}

/// A tick that starts once shutdown is requested does nothing: EC2 isn't
/// asked about a node whose heartbeat is stale, and no node is cordoned or
/// called.
#[tokio::test]
async fn a_tick_after_shutdown_takes_no_node() {
    let target = V2Node {
        heartbeat_fresh: false,
        ..node(Some("draining"), Some(5))
    };
    let sink = FakeSink {
        nodes: vec![target.clone()],
        responses: HashMap::from([((target.id, false), Ok(response(5, &[])))]),
        ..FakeSink::default()
    };
    let authority = FakeAuthority::ok();
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let state = V2LoopState::with_shutdown(V2LoopConfig::default(), shutdown);
    let report = tick(&sink, &authority, &state).await;
    assert_eq!(report, V2TickReport::default());
    assert!(
        authority.described().is_empty(),
        "{:?}",
        authority.described()
    );
    assert!(sink.calls().is_empty(), "{:?}", sink.calls());
    assert!(sink.requests().is_empty());
}

/// Once shutdown is requested, a tick over more nodes than it calls at once
/// takes no new node, and the calls already in flight finish: each of those
/// nodes' reports is stored, and each, its report finished, moves to
/// `drained`. No repair batch runs: a drain alone releases no pin.
#[tokio::test(flavor = "current_thread")]
async fn a_tick_takes_no_new_node_after_shutdown() {
    let nodes: Vec<V2Node> = (0..NODE_CONCURRENCY + 4)
        .map(|_| node(Some("draining"), Some(5)))
        .collect();
    let (arrived, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
    let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let sink = FakeSink {
        responses: nodes
            .iter()
            .map(|node| ((node.id, false), Ok(response(5, &[]))))
            .collect(),
        nodes,
        call_gate: Some((arrived, std::sync::Arc::clone(&permits))),
        ..FakeSink::default()
    };
    let shutdown = CancellationToken::new();
    let state = V2LoopState::with_shutdown(V2LoopConfig::default(), shutdown.clone());
    let authority = FakeAuthority::ok();
    let (report, arrived) = tokio::join!(tick(&sink, &authority, &state), async {
        let mut arrived = 0;
        // Bounded, so a tick that admits fewer calls fails with how many
        // arrived rather than waiting forever.
        let _ = tokio::time::timeout(Duration::from_secs(10), async {
            while arrived < NODE_CONCURRENCY {
                arrivals.recv().await.expect("a call");
                arrived += 1;
            }
        })
        .await;
        shutdown.cancel();
        permits.add_permits(sink.nodes.len());
        arrived
    });
    assert_eq!(
        arrived, NODE_CONCURRENCY,
        "only {arrived} calls arrived before shutdown"
    );
    assert_eq!(sink.requests().len(), NODE_CONCURRENCY);
    assert_eq!(sink.reports.lock().unwrap().len(), NODE_CONCURRENCY);
    assert!(sink.repaired.lock().unwrap().is_empty());
    assert_eq!(report.drained.len(), NODE_CONCURRENCY, "{report:?}");
}

/// A hold shortened into the past doesn't stall the drain on the next tick:
/// the stall clock starts at the first tick that asks the node to
/// evacuate, and the drain stalls once the bound has passed since it with
/// nothing evacuated.
#[tokio::test]
async fn a_hold_shortened_into_the_past_stalls_only_after_the_bound() {
    let bound = V2LoopConfig::default().stall_bound;
    let bound_secs = i64::try_from(bound.as_secs()).unwrap();
    let held = || {
        Ok(answer(
            5,
            DrainReport {
                pending: vec![pending("c", DrainWait::Moving)],
                ..DrainReport::default()
            },
        ))
    };
    // Its last report was stored while it held, a day after it started;
    // the hold is then shortened to end at the drain's start.
    let mut stored = StoredV2Report {
        reported_at: DB_NOW - 60,
        evacuated_grew_at: DB_NOW - DAY,
        evacuate_asked_at: None,
        ..StoredV2Report::default()
    };
    for (case, at, stalls) in [
        ("the first evacuating tick", DB_NOW, false),
        ("just short of the bound", DB_NOW + bound_secs - 1, false),
        ("the bound past it", DB_NOW + bound_secs, true),
    ] {
        let target = V2Node {
            deadline_at: Some(DB_NOW - DAY),
            evacuate: true,
            db_now: at,
            report: Some(stored.clone()),
            ..node(Some("draining"), Some(5))
        };
        let sink = FakeSink {
            nodes: vec![target.clone()],
            responses: HashMap::from([((target.id, false), held())]),
            ..FakeSink::default()
        };
        run_tick(&sink, &FakeAuthority::ok()).await;
        stored = sink.stored();
        assert_eq!(stored.evacuate_asked_at, Some(DB_NOW), "{case}");
        assert_eq!(
            status_writes(&sink, &target)
                .iter()
                .flatten()
                .any(|status| status.starts_with("the drain is stalled")),
            stalls,
            "{case}: {:?}",
            sink.calls()
        );
    }
}

#[tokio::test]
async fn an_unknown_terminate_outcome_is_not_resent_after_restart() {
    let node = V2Node {
        decrement_capacity: true,
        ..fenced(false)
    };
    let sink = FakeSink {
        nodes: vec![node.clone()],
        ..FakeSink::default()
    };
    let mut authority = FakeAuthority {
        terminate: Err("synthetic timeout; outcome unknown".into()),
        ..FakeAuthority::ok()
    };
    let first = run_tick(&sink, &authority).await;
    assert!(first.dispatched.is_empty());
    assert!(
        !sink
            .calls()
            .iter()
            .any(|call| call.starts_with("dispatched "))
    );
    assert!(
        sink.calls()
            .iter()
            .any(|call| call.contains("synthetic timeout; outcome unknown"))
    );
    assert_eq!(authority.terminated(), vec![(INSTANCE.to_owned(), true)]);

    authority.lifecycle = Ok(Some("Terminating:Wait".into()));
    // run_tick creates a fresh V2LoopState; only persisted state survives restart.
    let second = run_tick(&sink, &authority).await;
    assert_eq!(authority.terminated(), vec![(INSTANCE.to_owned(), true)]);
    assert_eq!(second.dispatched, vec![node.id]);
    assert_eq!(
        sink.calls()
            .iter()
            .filter(|call| **call == format!("dispatched {} 5 {INSTANCE}", node.id))
            .count(),
        1
    );
    assert_eq!(
        *authority.lifecycle_asked.lock().unwrap(),
        vec![INSTANCE, INSTANCE]
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn auto_scaling_lifecycle_gates_dispatch() {
    for (lifecycle, sends, records, loses_cas, decrement_capacity) in [
        (Ok(Some("InService")), true, true, false, false),
        (Ok(Some("Standby")), true, true, false, false),
        (Ok(Some("Terminating")), false, true, false, false),
        (Ok(Some("Terminating:Wait")), false, true, false, false),
        // No earlier send by this drain: the requested decrement is not sent.
        (Ok(Some("Terminating:Wait")), false, true, false, true),
        (Ok(Some("Terminating:Wait")), false, false, true, false),
        (Ok(Some("Terminating:Proceed")), false, true, false, false),
        (Ok(Some("Terminated")), false, true, false, false),
        (Ok(Some("Pending")), false, false, false, false),
        (Ok(Some("FutureState")), false, false, false, false),
        (Ok(None), false, false, false, false),
        (Err("lookup failed"), false, false, false, false),
    ] {
        let node = V2Node {
            decrement_capacity,
            ..fenced(false)
        };
        let sink = FakeSink {
            nodes: vec![node.clone()],
            record_dispatch: loses_cas.then_some(Ok(false)),
            ..FakeSink::default()
        };
        let authority = FakeAuthority {
            lifecycle: lifecycle
                .map(|state| state.map(LifecycleState::from))
                .map_err(str::to_owned),
            ..FakeAuthority::ok()
        };
        let state = V2LoopState::default();
        let report = tick(&sink, &authority, &state).await;
        assert_eq!(
            authority.terminated().len(),
            usize::from(sends),
            "{lifecycle:?}"
        );
        assert_eq!(report.dispatched == [node.id], records, "{lifecycle:?}");
        if loses_cas {
            assert!(
                sink.calls()
                    .iter()
                    .any(|call| *call == format!("dispatched {} 5 {INSTANCE}", node.id))
            );
        } else if !records {
            assert!(
                status_writes(&sink, &node)
                    .iter()
                    .flatten()
                    .any(|status| status.contains("Auto Scaling")),
                "{:?}",
                sink.calls()
            );
            tick(&sink, &authority, &state).await;
            assert_eq!(
                authority.lifecycle_asked.lock().unwrap().len(),
                1,
                "failed evidence backs off"
            );
        }
    }
}

/// While a wake wouldn't restore a finished sandbox's reported artifact, or
/// a newer capture, from the catalog, the stored report names the sandbox and why, with the
/// artifact, on every tick, keeping since when, and every `:terminate`
/// refusal names them too: draining, then terminating twice. The refusal
/// names at most its first few. A failed recording leaves every entry
/// unrecorded, with why, rather than recorded.
#[tokio::test]
async fn an_unrestorable_artifact_is_named_across_ticks_and_terminates() {
    use pplx_space_node_registration_store::drain_v2::StoredV2Unrecorded;
    const WHY: &str = "a wake wouldn't restore the reported artifact \
                       00000000-0000-7000-8000-00000000a001, or a newer capture, from the catalog";
    let since = DB_NOW - 3_600;
    let earlier = StoredV2Report {
        reported_at: since,
        evacuated_grew_at: since,
        unrecorded: vec![StoredV2Unrecorded {
            sandbox_id: "sb-one".to_owned(),
            reason: WHY.to_owned(),
            since,
        }],
        ..StoredV2Report::default()
    };
    let not_yet = |ids: &[&str]| {
        ids.iter()
            .map(|id| ((*id).to_owned(), EvacuationRecord::NotYet(WHY.to_owned())))
            .collect::<HashMap<_, _>>()
    };
    for phase in ["draining", "terminating", "terminating"] {
        let target = V2Node {
            report: Some(earlier.clone()),
            ..node(Some(phase), Some(5))
        };
        let ids = ["sb-one", "sb-two", "sb-three", "sb-four"];
        let sink = FakeSink {
            nodes: vec![target.clone()],
            responses: HashMap::from([((target.id, false), Ok(response(5, &ids)))]),
            records: not_yet(&ids),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert!(
            report.drained.is_empty() && report.fenced.is_empty(),
            "{phase}"
        );
        let stored = sink.stored();
        assert_eq!(stored.unrecorded.len(), ids.len(), "{phase}");
        assert_eq!(
            stored.unrecorded[0],
            StoredV2Unrecorded {
                sandbox_id: "sb-one".to_owned(),
                reason: WHY.to_owned(),
                since,
            },
            "{phase}"
        );
        assert!(
            stored.unrecorded[1..]
                .iter()
                .all(|entry| entry.since == DB_NOW),
            "{phase}"
        );
        if phase == "terminating" {
            let refused = format!(
                "return {} 5 terminate refused: the node reports 0 pending, 0 blocked, and 4 \
                 evacuated not yet recorded: sb-one: {WHY}; sb-two: {WHY}; sb-three: {WHY}",
                target.id
            );
            assert!(sink.calls().contains(&refused), "{:?}", sink.calls());
        }
    }

    let target = node(Some("draining"), Some(5));
    let sink = FakeSink {
        nodes: vec![target.clone()],
        responses: HashMap::from([((target.id, false), Ok(response(5, &["sb-one", "sb-two"])))]),
        record_error: Some("connection reset".to_owned()),
        ..FakeSink::default()
    };
    run_tick(&sink, &FakeAuthority::ok()).await;
    let reasons: Vec<String> = sink
        .stored()
        .unrecorded
        .into_iter()
        .map(|entry| format!("{}: {}", entry.sandbox_id, entry.reason))
        .collect();
    assert_eq!(
        reasons,
        [
            "sb-one: recording failed: connection reset",
            "sb-two: recording failed: connection reset"
        ]
    );
}

fn repair_batch(released: usize, last: Option<SandboxId>, end: bool) -> Result<PinRepair, String> {
    Ok(PinRepair::Batch(RepairBatch {
        released: (0..released).map(|_| SandboxId::new()).collect(),
        held: Vec::new(),
        last,
        end,
    }))
}

/// A draining node whose report is finished moves to `drained` on that tick
/// with no repair batch: a drain alone releases no pin and retires no
/// execution. Its status is clear, with no progress line.
#[tokio::test]
async fn a_draining_node_moves_to_drained_without_a_repair() {
    let draining = node(Some("draining"), Some(5));
    let sink = FakeSink {
        nodes: vec![draining.clone()],
        responses: HashMap::from([((draining.id, false), Ok(response(5, &[])))]),
        ..FakeSink::default()
    };
    let report = run_tick(&sink, &FakeAuthority::ok()).await;
    assert_eq!(report.drained, [draining.id]);
    assert!(called(&sink, "advance", &draining));
    assert!(sink.repaired.lock().unwrap().is_empty());
    assert!(
        !sink.calls().iter().any(|call| call.contains("pin repair")),
        "{:?}",
        sink.calls()
    );
}

/// A terminating node's clean report runs its pin repair before the fence:
/// each batch resumes after the last candidate of the one before, bound to
/// the report the tick stored, and the node fences only once the pass
/// reached the last row. A batch whose lock wait was cut off keeps the node
/// `terminating` with a progress line, not a hold, and the next tick resumes
/// the pass where it stopped, on its own fresh report.
#[tokio::test]
async fn a_terminating_node_paces_its_repair_and_fences_after_the_last_row() {
    let terminating = node(Some("terminating"), Some(5));
    let (first, second) = (SandboxId::new(), SandboxId::new());
    let sink = FakeSink {
        nodes: vec![terminating.clone()],
        responses: HashMap::from([((terminating.id, false), Ok(response(5, &[])))]),
        repairs: Mutex::new(
            [
                repair_batch(3, Some(first), false),
                Ok(PinRepair::Contended),
                repair_batch(2, Some(second), false),
                repair_batch(0, None, true),
            ]
            .into(),
        ),
        ..FakeSink::default()
    };
    let state = V2LoopState::default();
    let report = tick(&sink, &FakeAuthority::ok(), &state).await;
    assert!(report.fenced.is_empty(), "{report:?}");
    assert!(!called(&sink, "fence", &terminating));
    let progress = repair::repair_progress(true);
    assert!(
        sink.calls()
            .contains(&format!("error {} {progress}", terminating.id)),
        "{:?}",
        sink.calls()
    );
    let reported_at = sink.stored().reported_at;
    assert_eq!(
        *sink.repaired.lock().unwrap(),
        [
            (terminating.id, 5, reported_at, Work::Target(None)),
            (terminating.id, 5, reported_at, Work::Target(Some(first))),
        ]
    );

    let report = tick(&sink, &FakeAuthority::ok(), &state).await;
    assert_eq!(report.fenced, [terminating.id]);
    let repaired = sink.repaired.lock().unwrap().clone();
    assert_eq!(
        repaired[2..],
        [
            (terminating.id, 5, reported_at, Work::Target(Some(first))),
            (terminating.id, 5, reported_at, Work::Target(Some(second))),
            (terminating.id, 5, reported_at, Work::Active(None)),
        ]
    );
}

/// A report that isn't clean runs no repair, in either phase: a draining
/// node never runs one, and a terminating one only on a fresh report with
/// nothing pending, blocked or unrecorded; that one returns to `drained`.
#[tokio::test]
async fn a_report_that_is_not_clean_runs_no_repair() {
    for phase in ["draining", "terminating"] {
        let target = node(Some(phase), Some(5));
        let sink = FakeSink {
            nodes: vec![target.clone()],
            responses: HashMap::from([(
                (target.id, false),
                Ok(answer(
                    5,
                    DrainReport {
                        pending: vec![pending("a", DrainWait::Moving)],
                        ..DrainReport::default()
                    },
                )),
            )]),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        assert!(sink.repaired.lock().unwrap().is_empty(), "{phase}");
        if phase == "terminating" {
            assert_eq!(report.returned, [target.id], "{phase}");
        }
    }
}

/// A terminating node repairs its pins on its fresh clean report before the
/// fence, whichever controller advanced it there (none repairs while the
/// node drains), and hands the fence the rows the pass held, to
/// name if the fence is held. A pass the row moved under fences nothing. A
/// node an older controller already fenced is past the repair: its tick
/// asks EC2 and runs no batch.
#[tokio::test]
async fn a_terminating_node_repairs_before_its_fence_and_never_after() {
    let held = SandboxId::new();
    for case in ["held then fenced", "moved", "failed", "already fenced"] {
        let target = if case == "already fenced" {
            fenced(false)
        } else {
            node(Some("terminating"), Some(5))
        };
        let repairs: std::collections::VecDeque<_> = match case {
            "held then fenced" => [Ok(PinRepair::Batch(RepairBatch {
                released: vec![SandboxId::new()],
                held: vec![(held, "no copy".to_owned())],
                last: None,
                end: true,
            }))]
            .into(),
            "moved" => [Ok(PinRepair::Moved)].into(),
            "failed" => [Err("synthetic".to_owned())].into(),
            _ => std::collections::VecDeque::new(),
        };
        let sink = FakeSink {
            nodes: vec![target.clone()],
            responses: HashMap::from([((target.id, false), Ok(response(5, &[])))]),
            repairs: Mutex::new(repairs),
            ..FakeSink::default()
        };
        let report = run_tick(&sink, &FakeAuthority::ok()).await;
        let repaired = sink.repaired.lock().unwrap().len();
        match case {
            "held then fenced" => {
                // The target phase's batch, then the active-only phase's.
                assert_eq!(repaired, 2, "{case}");
                assert_eq!(report.fenced, [target.id], "{case}");
                assert_eq!(
                    *sink.fence_held.lock().unwrap(),
                    [vec![(held, "no copy".to_owned())]],
                    "{case}"
                );
            }
            "moved" => {
                assert_eq!(repaired, 1, "{case}");
                assert!(!called(&sink, "fence", &target), "{case}");
                assert!(report.returned.is_empty(), "{case}");
            }
            "failed" => {
                assert!(!called(&sink, "fence", &target), "{case}");
                assert!(report.returned.is_empty(), "{case}: stays terminating");
                assert!(
                    sink.calls().iter().any(|call| call.contains(
                        "pin repair before the fence failed: synthetic; the next tick retries"
                    )),
                    "{case}: {:?}",
                    sink.calls()
                );
            }
            _ => {
                assert_eq!(repaired, 0, "{case}");
                assert!(!called(&sink, "fence", &target), "{case}");
                assert!(sink.requests().is_empty(), "{case}: no DrainNode call");
            }
        }
    }
}

/// A pass belongs to its node's generation: a new drain of the node starts
/// its pass again from the first row, not where the old generation's
/// stopped.
#[tokio::test]
async fn a_new_generation_starts_its_pass_from_the_first_row() {
    let mut terminating = node(Some("terminating"), Some(5));
    let stopped_at = SandboxId::new();
    let sink = FakeSink {
        nodes: vec![terminating.clone()],
        responses: HashMap::from([((terminating.id, false), Ok(response(5, &[])))]),
        repairs: Mutex::new(
            [
                repair_batch(1, Some(stopped_at), false),
                Ok(PinRepair::Contended),
            ]
            .into(),
        ),
        ..FakeSink::default()
    };
    let state = V2LoopState::default();
    tick(&sink, &FakeAuthority::ok(), &state).await;
    terminating.generation = Some(6);
    let sink = FakeSink {
        nodes: vec![terminating.clone()],
        responses: HashMap::from([((terminating.id, false), Ok(response(6, &[])))]),
        ..FakeSink::default()
    };
    tick(&sink, &FakeAuthority::ok(), &state).await;
    assert_eq!(sink.repaired.lock().unwrap()[0].3, Work::Target(None));
}

/// After the target keyset's last batch, the pass walks the active-only
/// rows a batch at a time, each resuming after the last candidate of the
/// one before. One whose lock wait was cut off changes nothing about the
/// pass: the step stops, and the next one asks for the same batch again,
/// from the same cursor. The pass ends on the active phase's short batch.
#[tokio::test]
async fn a_cut_off_active_batch_resumes_from_the_same_cursor() {
    let terminating = node(Some("terminating"), Some(5));
    let first = SandboxId::new();
    let sink = FakeSink {
        nodes: vec![terminating.clone()],
        responses: HashMap::from([((terminating.id, false), Ok(response(5, &[])))]),
        repairs: Mutex::new(
            [
                repair_batch(0, None, true),
                repair_batch(1, Some(first), false),
                Ok(PinRepair::Contended),
            ]
            .into(),
        ),
        ..FakeSink::default()
    };
    let state = V2LoopState::default();
    let report = tick(&sink, &FakeAuthority::ok(), &state).await;
    assert!(report.fenced.is_empty(), "{report:?}");
    let report = tick(&sink, &FakeAuthority::ok(), &state).await;
    assert_eq!(report.fenced, [terminating.id]);
    let asked: Vec<Work> = sink
        .repaired
        .lock()
        .unwrap()
        .iter()
        .map(|(_, _, _, work)| work.clone())
        .collect();
    assert_eq!(
        asked,
        [
            Work::Target(None),
            Work::Active(None),
            Work::Active(Some(first)),
            Work::Active(Some(first)),
        ]
    );
}

/// A terminating node whose fence the reference check holds (a row that
/// came to name the node behind the pass's cursor, or one the pass held)
/// starts its pass again from the first row on the next tick, both phases,
/// so the row is proven again before the next fence.
#[tokio::test]
async fn a_held_fence_restarts_the_pass_from_the_first_row() {
    let terminating = node(Some("terminating"), Some(5));
    let sink = FakeSink {
        nodes: vec![terminating.clone()],
        responses: HashMap::from([((terminating.id, false), Ok(response(5, &[])))]),
        fence: Some(Fence::Held(
            "terminate held: references: synthetic".to_owned(),
        )),
        ..FakeSink::default()
    };
    let state = V2LoopState::default();
    for _ in 0..2 {
        let report = tick(&sink, &FakeAuthority::ok(), &state).await;
        assert!(report.fenced.is_empty(), "{report:?}");
    }
    let asked: Vec<Work> = sink
        .repaired
        .lock()
        .unwrap()
        .iter()
        .map(|(_, _, _, work)| work.clone())
        .collect();
    assert_eq!(
        asked,
        [
            Work::Target(None),
            Work::Active(None),
            Work::Target(None),
            Work::Active(None),
        ]
    );
    assert_eq!(sink.fence_held.lock().unwrap().len(), 2);
}

/// A step that starts after shutdown began runs no batch, and leaves its
/// pass where it was.
#[tokio::test]
async fn a_step_after_shutdown_runs_no_batch() {
    let terminating = node(Some("terminating"), Some(5));
    let sink = FakeSink::default();
    let repairs = repair::PinRepairs::default();
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let repaired = repair::repair_pins(
        &sink,
        &terminating,
        5,
        &StoredV2Report::default(),
        &repairs,
        &shutdown,
    )
    .await;
    assert_eq!(repaired, repair::Repaired::Paused { contended: false });
    assert!(sink.repaired.lock().unwrap().is_empty());
}

/// A terminating node whose step starts once shutdown began, its fresh report
/// finished and clean, runs no repair batch and isn't fenced, though the sink
/// has a last batch ready: the step hands its own shutdown to the pass, which
/// pauses before its first batch, and the node stays `terminating`, its
/// status the repair's progress line.
#[tokio::test]
async fn a_terminating_step_after_shutdown_runs_no_batch_and_no_fence() {
    let terminating = node(Some("terminating"), Some(5));
    let sink = FakeSink {
        nodes: vec![terminating.clone()],
        responses: HashMap::from([((terminating.id, false), Ok(response(5, &[])))]),
        repairs: Mutex::new([repair_batch(0, None, true), repair_batch(0, None, true)].into()),
        ..FakeSink::default()
    };
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let state = V2LoopState::with_shutdown(V2LoopConfig::default(), shutdown);
    let outcome = step(&sink, &FakeAuthority::ok(), &terminating, None, &state).await;
    assert!(sink.repaired.lock().unwrap().is_empty());
    assert!(!called(&sink, "fence", &terminating), "{:?}", sink.calls());
    assert_eq!(outcome.status, Status::Says(repair::repair_progress(false)));
}
