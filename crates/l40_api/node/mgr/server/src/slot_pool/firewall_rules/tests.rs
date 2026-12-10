//! The coordinator against a fake nft that keeps one owned table per pinned
//! namespace, so the real renderer, outcome classification and checker run
//! without privilege. Slots pin distinct `/proc/self/ns` objects through
//! symlinks. `linux` repeats one case against nftables.

use std::collections::HashMap;
use std::os::unix::process::ExitStatusExt as _;
use std::process::{ExitStatus, Output};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pplx_space_firewall_rules_protocol::decode_revision;
use pplx_space_node_mgr_store::{Connection, slots};
use pplx_space_sqlite::SqliteU64;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::firewall::assignment::IncomingAssignment;
use crate::slot_pool::{NetworkPoolConfig, now_secs};

pub(crate) mod linux;

pub(crate) const NODE: NodeId = NodeId::from_uuid(Uuid::from_u128(1));
/// Far beyond any wait a passing run makes, so it never trips on a slow runner.
pub(crate) const BOUND: Duration = Duration::from_secs(10);

/// Fails the test instead of letting a wait that should end hang it.
pub(crate) async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(BOUND, future)
        .await
        .expect("waited past the bound")
}

/// Generation `generation` drops TCP to the port of that number.
pub(crate) fn document(generation: u64) -> String {
    let rule = json!({"id": "port", "all_of": [{
        "left": {"payload": {"protocol": "tcp", "field": "dport"}}, "op": "==", "right": generation,
    }]});
    json!({"schema_version": 1, "rules": [rule]}).to_string()
}

/// A store with the `accepted` generation, if any.
pub(crate) fn store(accepted: Option<u64>) -> (TempDir, Arc<FirewallAssignments>) {
    let dir = tempfile::tempdir().unwrap();
    let store = FirewallAssignments::open(&dir.path().join("assignment.json")).unwrap();
    if let Some(generation) = accepted {
        accept(&store, generation);
    }
    (dir, Arc::new(store))
}

pub(crate) fn accept(store: &FirewallAssignments, generation: u64) {
    let document = document(generation);
    let incoming = IncomingAssignment {
        node_id: NODE,
        generation,
        revision_id: Uuid::from_u128(generation.into()),
        document: &document,
    };
    store.accept(NODE, incoming).unwrap();
}

/// The owned table the fake holds once `generation` is installed.
pub(crate) fn installed(generation: u64) -> Vec<Value> {
    let revision = decode_revision(&document(generation)).unwrap();
    render(&revision)
        .commands()
        .iter()
        .map(|command| command["add"].clone())
        .collect()
}

/// A pool whose reset wakeups are countable.
pub(crate) fn pool(slots: u32) -> (Arc<NetworkPool>, mpsc::Receiver<()>) {
    let mut pool = NetworkPool::open_in_memory_for_test(NetworkPoolConfig::new(slots));
    let (sender, wakeups) = mpsc::channel(8);
    Arc::get_mut(&mut pool).unwrap().job_tx = sender;
    (pool, wakeups)
}

/// Takes slot `slot_id` to `state` at `generation` through the writes
/// node-manager makes: a healthy ephemeral lease held by `sandbox-{slot_id}`
/// when leased (any lease the slot holds is released and reset first), that
/// lease released when dirty, a healthy ready pooled slot
/// when ready (created, or torn down and created again after a lease), and,
/// when missing, a missing slot that still records `sandbox-{slot_id}`,
/// which no writer leaves. Panics on any other state, and on a slot held in
/// a state it cannot unwind.
pub(crate) fn set_slot(pool: &NetworkPool, slot_id: u32, state: SlotState, generation: i64) {
    let generation = u64::try_from(generation).unwrap();
    drive_slot(&pool.db.lock().unwrap(), slot_id, state, generation);
}

fn drive_slot(conn: &Connection, slot_id: u32, state: SlotState, generation: u64) {
    let sandbox_id = format!("sandbox-{slot_id}");
    let now = now_secs();
    let row = slots::slot_by_id(conn, slot_id).unwrap().unwrap();
    let at = |target: SlotState, owned: bool| {
        row.state == target
            && row.generation == generation
            && row.sandbox_id.is_some() == owned
            && (!owned || row.sandbox_id.as_deref() == Some(sandbox_id.as_str()))
    };
    let wrote = |what: &str, rows: usize| {
        if rows != 1 {
            panic!("{what} matched {rows} rows");
        }
    };
    match state {
        SlotState::Leased => {
            if at(SlotState::Leased, true) {
                return;
            }
            // A lease needs an idle slot: an earlier lease is released and
            // its slot reset first.
            let idle = row.sandbox_id.is_none()
                && (row.state == SlotState::Missing
                    || (row.state == SlotState::Ready && row.health == SlotHealth::Healthy));
            if !idle {
                unwind_lease(conn, &row, now);
            }
            let idle = slots::slot_by_id(conn, slot_id).unwrap().unwrap();
            let claim = slots::EphemeralClaim {
                slot_id,
                read_generation: idle.generation,
                read_state: idle.state.as_str(),
                generation,
                sandbox_id: &sandbox_id,
                sandbox_uid: crate::net::sandbox_uid_for_slot(slot_id),
                pod_netns_path: idle.pod_netns_path.as_deref(),
                memory_reservation_mib: 8320,
                now,
            };
            wrote(
                "claim_ephemeral_lease",
                slots::claim_ephemeral_lease(conn, &claim).unwrap(),
            );
            wrote(
                "mark_ephemeral_leased",
                slots::mark_ephemeral_leased(conn, slot_id, generation, &sandbox_id, now).unwrap(),
            );
        }
        SlotState::Dirty => {
            if at(SlotState::Dirty, true) {
                return;
            }
            drive_slot(conn, slot_id, SlotState::Leased, generation);
            wrote(
                "release_lease",
                slots::release_lease(conn, slot_id, generation, &sandbox_id, now).unwrap(),
            );
        }
        SlotState::Ready => {
            if at(SlotState::Ready, false) && row.health == SlotHealth::Healthy {
                return;
            }
            if at(SlotState::Missing, false) {
                wrote(
                    "claim_missing_for_create",
                    slots::worker::claim_missing_for_create(
                        conn,
                        slot_id,
                        generation,
                        row.health.as_str(),
                        now,
                    )
                    .unwrap(),
                );
                wrote(
                    "mark_created_ready",
                    slots::worker::mark_created_ready(conn, slot_id, generation, None, now)
                        .unwrap(),
                );
                return;
            }
            drive_slot(conn, slot_id, SlotState::Dirty, generation);
            wrote(
                "begin_reset",
                slots::reset::begin_reset(conn, slot_id, generation, now).unwrap(),
            );
            // The reset tears the ephemeral lease down to a missing slot,
            // which is then created again.
            wrote(
                "finish_ephemeral_reset",
                slots::reset::finish_ephemeral_reset(conn, slot_id, generation, now).unwrap(),
            );
            drive_slot(conn, slot_id, SlotState::Ready, generation);
        }
        // A missing slot that still records `sandbox-{slot_id}`, which no
        // writer leaves; the census expectations are written against it.
        SlotState::Missing => wrote(
            "missing slot update",
            conn.raw()
                .execute(
                    "UPDATE network_slots SET state = 'missing', generation = ?1,
                     health = 'healthy', sandbox_id = 'sandbox-' || ?2
                     WHERE slot_id = ?2",
                    rusqlite::params![SqliteU64(generation), slot_id],
                )
                .unwrap(),
        ),
        other => panic!("set_slot cannot reach {other:?}"),
    }
}

/// Releases the lease `row` holds, whichever sandbox holds it, and resets
/// its slot as the reset worker does: a pooled lease's slot is scrubbed back
/// to ready, an ephemeral one's torn down to missing. Panics on a slot that
/// is neither leased nor dirty with a lease.
fn unwind_lease(conn: &Connection, row: &slots::SlotRow, now: u64) {
    let wrote = |what: &str, rows: usize| {
        if rows != 1 {
            panic!("{what} matched {rows} rows");
        }
    };
    let (slot_id, generation) = (row.slot_id, row.generation);
    let holder = match (&row.sandbox_id, row.state) {
        (Some(holder), SlotState::Leased | SlotState::Dirty) => holder,
        _ => panic!("slot {slot_id} is neither idle nor leased or dirty: {row:?}"),
    };
    if row.state == SlotState::Leased {
        wrote(
            "release_lease",
            slots::release_lease(conn, slot_id, generation, holder, now).unwrap(),
        );
    }
    wrote(
        "begin_reset",
        slots::reset::begin_reset(conn, slot_id, generation, now).unwrap(),
    );
    let reset = match row.lease_kind {
        slots::LeaseKind::Pooled => {
            slots::reset::finish_pooled_reset(conn, slot_id, generation, None, now)
        }
        slots::LeaseKind::Ephemeral => {
            slots::reset::finish_ephemeral_reset(conn, slot_id, generation, now)
        }
    };
    wrote("finish reset", reset.unwrap());
}

/// Holds the pool's store lock until the returned sender sends or drops.
pub(crate) fn hold_store(pool: &Arc<NetworkPool>) -> std::sync::mpsc::Sender<()> {
    let (pool, (held, holding)) = (pool.clone(), std::sync::mpsc::channel());
    let (release, released) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        let _db = pool.db.lock().unwrap();
        let _ = held.send(());
        let _ = released.recv_timeout(BOUND);
    });
    holding.recv_timeout(BOUND).unwrap();
    release
}

/// Takes `pool`'s host networking as built, so its slot work needs no root.
fn host_networking_built(pool: &NetworkPool) {
    let built = &pool.test_host_networking_built;
    built.store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Fills the lowest missing slot as the fill worker does, with its host
/// networking taken as built; its ID.
pub(crate) async fn create(pool: &Arc<NetworkPool>) -> u32 {
    let (slot_id, created) = fill(pool, false).await;
    assert!(created);
    slot_id
}

/// Fills the lowest missing slot, or with `repair` the lowest degraded one,
/// as [`create`] does; its ID and whether the fill succeeded.
pub(crate) async fn fill(pool: &Arc<NetworkPool>, repair: bool) -> (u32, bool) {
    host_networking_built(pool);
    let (slot_id, generation) =
        super::super::worker::claim_missing_for_create(pool, repair).unwrap();
    // Refuses host teardown and in-place reset should that bypass ever fail.
    let (teardown, _) = super::super::reset::refusing_teardown!();
    let (reset_in_place, _) = super::super::reset::refusing_reset!();
    let created = super::super::worker::create_slot_with(
        pool.clone(),
        slot_id,
        generation,
        repair,
        teardown,
        reset_in_place,
    );
    (slot_id, bounded(created).await)
}

/// Resets a released slot as the reset worker does, with its host networking
/// taken as built.
pub(crate) async fn reset(pool: &Arc<NetworkPool>, slot_id: u32) {
    host_networking_built(pool);
    // Refuses host teardown, in-place reset and retained-cache cleanup should
    // that bypass ever fail.
    let (teardown, _) = super::super::reset::refusing_teardown!();
    let (reset_in_place, _) = super::super::reset::refusing_reset!();
    let (cleanup, _) = super::super::reset::refusing_cleanup!();
    bounded(super::super::reset::reset_slot_with_in_place(
        pool.clone(),
        slot_id,
        teardown,
        reset_in_place,
        cleanup,
    ))
    .await;
}

/// Revalidates each ready slot that isn't healthy, as the fill worker's
/// adoption does after a restart, with host networking taken as built;
/// whether any needs another pass.
pub(crate) async fn adopt(pool: &Arc<NetworkPool>) -> bool {
    host_networking_built(pool);
    let adopted = super::super::worker::adopt_ready_slots(pool.clone());
    bounded(adopted).await.unwrap()
}

/// The slots startup recovery would revalidate now.
pub(crate) fn recoverable(pool: &NetworkPool) -> Vec<SlotRecord> {
    let conn = pool.db.lock().unwrap();
    super::super::db::query_startup_recoverable_idle_records(&conn, &pool.config()).unwrap()
}

/// Revalidates `records`, read earlier, as startup recovery does, with host
/// networking taken as built; whether any needs another try.
pub(crate) async fn revalidate(pool: &Arc<NetworkPool>, records: Vec<SlotRecord>) -> bool {
    host_networking_built(pool);
    let domain = super::super::ValidationRetryDomain::StartupIdle;
    let job = super::super::worker::validate_and_apply_recoverable_idle_records(
        pool.clone(),
        pool.config(),
        records,
        domain,
    );
    bounded(job).await.unwrap()
}

/// Leaves missing slot `slot_id` degraded, as a failed create does.
pub(crate) fn degraded(pool: &NetworkPool, slot_id: u32) {
    let conn = pool.db.lock().unwrap();
    let (now, row) = (
        now_secs(),
        slots::slot_by_id(&conn, slot_id).unwrap().unwrap(),
    );
    let (generation, health) = (row.generation, row.health.as_str());
    let claimed = slots::worker::claim_missing_for_create(&conn, slot_id, generation, health, now);
    assert_eq!(claimed.unwrap(), 1);
    let failed = slots::worker::degrade_failed_create(&conn, slot_id, generation, "test", now);
    assert_eq!(failed.unwrap(), 1);
}

/// Leaves whether firewall sync is on undecided, as before startup decides.
pub(crate) fn undecided(pool: &NetworkPool) {
    pool.firewall_sync_decided.send_replace(false);
}

/// Whether some slot work waits for that decision.
pub(crate) fn awaiting_decision(pool: &NetworkPool) -> bool {
    pool.firewall_sync_decided.receiver_count() > 0
}

/// Leaves every ready slot unvalidated, as a restart does.
pub(crate) fn restarted(pool: &NetworkPool) {
    slots::mark_ready_slots_unvalidated(&pool.db.lock().unwrap(), now_secs()).unwrap();
}

/// Holds the slot as other work would, until dropped.
pub(crate) fn busy(pool: &Arc<NetworkPool>, slot_id: u32) -> impl Send {
    SlotGuard::try_acquire(pool, slot_id).unwrap()
}

/// Poisons the pool's store lock, so every read of it fails.
pub(crate) fn poison(pool: &Arc<NetworkPool>) {
    let pool = pool.clone();
    std::thread::spawn(move || {
        let _db = pool.db.lock().unwrap();
        panic!("injected pool store poison");
    })
    .join()
    .unwrap_err();
}

pub(crate) fn heal(pool: &NetworkPool) {
    pool.db.clear_poison();
}

/// How the fake nft departs from a healthy one.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Fault {
    /// Commits, then reports failure, as nft can after an ACK overflow.
    Rejects,
    /// Commits, then times out.
    TimesOut,
    /// Reports success without committing.
    Drops,
    /// Commits, then fails every listing.
    Unlistable,
    /// Refuses without committing, as nft does a ruleset the kernel rejects.
    Refuses,
    /// Panics before running, as a bug in the install job would.
    Panics,
}

/// No slot names this namespace kind.
const SCRATCH: &str = "/proc/self/ns/user";
/// What nft says when it refuses a submission.
pub(crate) const REFUSAL: &str = "Error: Could not process rule: Operation not supported";
/// What nft says when a create finds the table there.
const EXISTS: &str = "Error: Could not process rule: File exists";

/// The nft commands the fake answers, as [`FakeHost::commands`] records them.
const SUBMIT: &str = "-j -f -";
const LIST_TABLE: &str = "-j list table ip space_firewall_rules";
const LIST_TABLES: &str = "-j list tables ip";

pub(crate) type Hook = Mutex<Option<Box<dyn FnOnce() + Send>>>;

pub(crate) fn hook(slot: &Hook, hook: impl FnOnce() + Send + 'static) {
    *slot.lock().unwrap() = Some(Box::new(hook));
}

fn fire(slot: &Hook) {
    let hook = slot.lock().unwrap().take();
    if let Some(hook) = hook {
        hook();
    }
}

pub(crate) struct FakeHost {
    links: TempDir,
    pub(crate) fault: Mutex<Option<Fault>>,
    /// The fault in the scratch namespace, in place of `fault`.
    pub(crate) scratch_fault: Mutex<Option<Fault>>,
    /// Each table a trial submitted, kept apart from the slots' records.
    trials: Mutex<Vec<Vec<Value>>>,
    /// Fired once, after the next trial's install.
    pub(crate) tried: Hook,
    pub(crate) tables: Mutex<HashMap<NamespaceIdentity, Vec<Value>>>,
    /// Each install's namespace and the table it submitted.
    installs: Mutex<Vec<(NamespaceIdentity, Vec<Value>)>>,
    /// Each nft run's namespace and arguments.
    calls: Mutex<Vec<(NamespaceIdentity, String)>>,
    /// Fails the next namespace open.
    pub(crate) unpinnable: AtomicBool,
    /// Fired once, after the next lookup.
    pub(crate) looked_up: Hook,
    /// Fired once, after the next install commits.
    pub(crate) installed: Hook,
    /// Fired once, after an observation's last read.
    pub(crate) observed: Hook,
    /// Fired once, after an apply releases its slot.
    pub(crate) applied: Hook,
    /// Fired once, after the next listing in any namespace.
    pub(crate) listed: Hook,
}

impl FakeHost {
    pub(crate) fn new(fault: Option<Fault>) -> Arc<Self> {
        Arc::new(Self {
            links: tempfile::tempdir().unwrap(),
            fault: Mutex::new(fault),
            scratch_fault: Mutex::default(),
            trials: Mutex::default(),
            tried: Mutex::default(),
            tables: Mutex::default(),
            installs: Mutex::default(),
            calls: Mutex::default(),
            unpinnable: AtomicBool::default(),
            looked_up: Mutex::default(),
            installed: Mutex::default(),
            observed: Mutex::default(),
            applied: Mutex::default(),
            listed: Mutex::default(),
        })
    }

    pub(crate) fn link(&self, slot_id: u32) -> PathBuf {
        self.links.path().join(format!("slot-{slot_id}"))
    }

    /// Points the slot's namespace entry at one of this process's namespaces.
    pub(crate) fn name(&self, slot_id: u32, kind: &str) -> NamespaceIdentity {
        let link = self.link(slot_id);
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(format!("/proc/self/ns/{kind}"), &link).unwrap();
        identity(std::fs::metadata(&link)).unwrap()
    }

    pub(crate) fn installs(&self) -> Vec<NamespaceIdentity> {
        let installs = self.installs.lock().unwrap();
        installs.iter().map(|(namespace, _)| *namespace).collect()
    }

    pub(crate) fn submissions(&self) -> Vec<(NamespaceIdentity, Vec<Value>)> {
        self.installs.lock().unwrap().clone()
    }

    pub(crate) fn calls(&self) -> Vec<NamespaceIdentity> {
        let calls = self.calls.lock().unwrap();
        calls.iter().map(|(namespace, _)| *namespace).collect()
    }

    pub(crate) fn commands(&self) -> Vec<String> {
        let calls = self.calls.lock().unwrap();
        calls.iter().map(|(_, command)| command.clone()).collect()
    }

    /// The namespace every trial runs in, which no slot names.
    fn scratch() -> NamespaceIdentity {
        identity(std::fs::metadata(SCRATCH)).unwrap()
    }

    pub(crate) fn trials(&self) -> Vec<Vec<Value>> {
        self.trials.lock().unwrap().clone()
    }

    /// nft's reply, or None once it timed out.
    pub(crate) fn reply(&self, netns: &File, args: &[&str], stdin: &[u8]) -> Option<Output> {
        let namespace = identity(netns.metadata()).unwrap();
        let scratch = namespace == Self::scratch();
        let fault = match scratch {
            true => *self.scratch_fault.lock().unwrap(),
            false => *self.fault.lock().unwrap(),
        };
        let command = args.join(" ");
        assert_ne!(fault, Some(Fault::Panics), "injected nft panic");
        if !scratch {
            let mut calls = self.calls.lock().unwrap();
            calls.push((namespace, command.clone()));
        }
        if command == SUBMIT {
            let (create, table) = added(stdin);
            match scratch {
                true => self.trials.lock().unwrap().push(table.clone()),
                false => self
                    .installs
                    .lock()
                    .unwrap()
                    .push((namespace, table.clone())),
            }
            // As the kernel does, refuses the whole create over a table.
            let exists = create && self.tables.lock().unwrap().contains_key(&namespace);
            if !exists && !matches!(fault, Some(Fault::Drops | Fault::Refuses)) {
                self.tables.lock().unwrap().insert(namespace, table);
            }
            fire(if scratch {
                &self.tried
            } else {
                &self.installed
            });
            return match fault {
                _ if exists => Some(Output {
                    stderr: EXISTS.into(),
                    ..output(1, Vec::new())
                }),
                Some(Fault::Rejects) => Some(output(1, Vec::new())),
                Some(Fault::Refuses) => Some(Output {
                    stderr: REFUSAL.into(),
                    ..output(1, Vec::new())
                }),
                Some(Fault::TimesOut) => None,
                _ => Some(output(0, Vec::new())),
            };
        }
        if fault == Some(Fault::Unlistable) {
            return Some(output(1, Vec::new()));
        }
        let table = self.tables.lock().unwrap().get(&namespace).cloned();
        let objects = match (command.as_str(), table) {
            (LIST_TABLES, table) => Some(table.into_iter().flatten().take(1).collect()),
            (LIST_TABLE, Some(table)) => Some(table),
            // As nft does, fails to list an absent table.
            (LIST_TABLE, None) => None,
            (other, _) => panic!("unexpected nft {other:?}"),
        };
        let reply = objects.map_or_else(
            || output(1, Vec::new()),
            |objects| {
                let metainfo = json!({"metainfo": {"json_schema_version": 1}});
                let objects: Vec<_> = std::iter::once(metainfo).chain(objects).collect();
                let listing = json!({"nftables": objects}).to_string();
                output(0, listing.into_bytes())
            },
        );
        fire(&self.listed);
        Some(reply)
    }
}

/// nft as `host` fakes it, timing out where the fake does.
pub(crate) fn fake_nft(host: &Arc<FakeHost>) -> Arc<Nft<'static>> {
    let fake = host.clone();
    Arc::new(move |netns: &File, args: &[&str], stdin: &[u8], _| {
        fake.reply(netns, args, stdin)
            .ok_or_else(|| io::ErrorKind::TimedOut.into())
    })
}

/// Whether a submitted batch is a create, and what it adds after the create,
/// or after the add and delete that make a replacement valid.
fn added(batch: &[u8]) -> (bool, Vec<Value>) {
    let batch: Value = serde_json::from_slice(batch).unwrap();
    let commands = batch["nftables"].as_array().unwrap();
    let create = commands[0].get("create").is_some();
    let construction = commands[if create { 1 } else { 2 }..].iter();
    let added = construction.map(|command| command["add"].clone()).collect();
    (create, added)
}

fn output(code: i32, stdout: Vec<u8>) -> Output {
    Output {
        status: ExitStatus::from_raw(code << 8),
        stdout,
        stderr: Vec::new(),
    }
}

impl SlotHost for FakeHost {
    fn namespace_path(&self, slot: &SlotInfo) -> PathBuf {
        if self.unpinnable.swap(false, Ordering::SeqCst) {
            return self.links.path().join("absent");
        }
        self.link(slot.slot)
    }

    fn looked_up(&self) {
        fire(&self.looked_up);
    }

    fn observed(&self) {
        fire(&self.observed);
    }

    fn applied(&self) {
        fire(&self.applied);
    }

    /// Fresh each time, as a new namespace is.
    fn scratch_namespace(&self) -> io::Result<File> {
        let mut tables = self
            .tables
            .lock()
            .map_err(|_| io::Error::other("poisoned"))?;
        tables.remove(&Self::scratch());
        File::open(SCRATCH)
    }
}

async fn apply(
    pool: &Arc<NetworkPool>,
    store: &Arc<FirewallAssignments>,
    host: &Arc<FakeHost>,
    generation: u64,
    slot_id: u32,
) -> SlotFirewallReport {
    apply_expecting(pool, store, host, generation, slot_id, None).await
}

async fn apply_expecting(
    pool: &Arc<NetworkPool>,
    store: &Arc<FirewallAssignments>,
    host: &Arc<FakeHost>,
    generation: u64,
    slot_id: u32,
    expected: Option<SlotTarget>,
) -> SlotFirewallReport {
    let request = SlotFirewallRequest {
        node_id: NODE,
        generation,
        slot_id,
        expected,
        skip_matching: false,
    };
    bounded(pool.apply_firewall_rules_with(store, request, host.clone(), fake_nft(host)))
        .await
        .unwrap()
}

fn attempted(report: SlotFirewallReport) -> SlotFirewallAttempt {
    match report {
        SlotFirewallReport::Attempted(attempt) => *attempt,
        SlotFirewallReport::NotRun(not_run) => panic!("not run: {not_run}"),
    }
}

// Catches an unavailable store, another node, or a newer generation run.
#[test]
fn only_the_requested_accepted_assignment_is_runnable() {
    let accepted = Arc::new(DesiredAssignment {
        node_id: NODE,
        generation: 12,
        revision_id: Uuid::from_u128(12),
        revision: decode_revision(&document(12)).unwrap(),
    });
    let run = |node, generation| runnable(Ok(Some(accepted.clone())), node, generation);
    assert!(matches!(
        runnable(Err(Unavailable), NODE, 12),
        Err(NotRunnable::Unavailable(_))
    ));
    assert!(matches!(
        run(NodeId::from_uuid(Uuid::from_u128(2)), 12),
        Err(NotRunnable::WrongNode { accepted }) if accepted == NODE
    ));
    assert!(matches!(
        run(NODE, 13),
        Err(NotRunnable::NotCurrent { accepted: 12 })
    ));
}

// Catches any slot eligible but healthy Ready without an ID or Leased with one
// at any health.
#[test]
fn only_healthy_ready_or_leased_slots_are_eligible() {
    use SlotHealth::*;
    use SlotState::*;
    let mut passed = Vec::new();
    for state in [
        Missing,
        Creating,
        Ready,
        Leasing,
        Leased,
        Dirty,
        Resetting,
        Quarantined,
        Destroying,
    ] {
        for health in [Unknown, Healthy, Degraded, Invalid] {
            for sandbox in ["", "sandbox"] {
                if eligible(state, health, sandbox) {
                    passed.push((state, health, sandbox));
                }
            }
        }
    }
    let expected = [
        (Ready, Healthy, ""),
        (Leased, Unknown, "sandbox"),
        (Leased, Healthy, "sandbox"),
        (Leased, Degraded, "sandbox"),
        (Leased, Invalid, "sandbox"),
    ];
    assert_eq!(passed, expected);
}

// Catches nft run, ownership skipped or kept, the assignment read early or
// after the target checks, or work started during shutdown.
#[tokio::test]
async fn refusals_never_run_nft() {
    let (pool, _jobs) = pool(1);
    let (_dir, store) = store(None);
    let host = FakeHost::new(None);
    let net = host.name(0, "net");
    set_slot(&pool, 0, SlotState::Leased, 1);
    let refused = async |slot_id, expected| match apply_expecting(
        &pool, &store, &host, 12, slot_id, expected,
    )
    .await
    {
        SlotFirewallReport::NotRun(not_run) => not_run,
        SlotFirewallReport::Attempted(attempt) => panic!("attempted: {attempt:?}"),
    };

    let guard = SlotGuard::try_acquire(&pool, 0).unwrap();
    assert!(matches!(refused(0, None).await, NotRun::Busy));
    drop(guard);
    assert!(matches!(
        refused(0, None).await,
        NotRun::Assignment(NotRunnable::NoAssignment)
    ));

    accept(&store, 12);
    assert!(matches!(refused(1, None).await, NotRun::NoSlot));
    set_slot(&pool, 0, SlotState::Dirty, 1);
    assert!(matches!(
        refused(0, None).await,
        NotRun::Ineligible {
            state: SlotState::Dirty,
            ..
        }
    ));
    set_slot(&pool, 0, SlotState::Leased, 1);
    // Only the generation moves, as when the slot is reset and leased again.
    let later = pool.clone();
    hook(&host.looked_up, move || {
        set_slot(&later, 0, SlotState::Leased, 2);
    });
    assert!(matches!(refused(0, None).await, NotRun::Changed));
    // Not the occupant an earlier attempt reached, as after a replacement
    // between attempts.
    let current = SlotTarget {
        slot_generation: 2,
        sandbox_id: Some("sandbox-0".into()),
        namespace: Some(host.name(0, "uts")),
    };
    // Superseded work reads not current, even for a target that changed since.
    let replaced = SlotTarget {
        slot_generation: 1,
        ..current.clone()
    };
    assert!(matches!(
        apply_expecting(&pool, &store, &host, 11, 0, Some(replaced)).await,
        SlotFirewallReport::NotRun(NotRun::Assignment(NotRunnable::NotCurrent { accepted: 12 }))
    ));
    for expected in [
        SlotTarget {
            slot_generation: 1,
            ..current.clone()
        },
        SlotTarget {
            sandbox_id: Some("sandbox-1".into()),
            ..current.clone()
        },
        SlotTarget {
            namespace: Some(net),
            ..current
        },
    ] {
        assert!(matches!(refused(0, Some(expected)).await, NotRun::Changed));
    }

    std::fs::remove_file(host.link(0)).unwrap();
    assert!(matches!(
        refused(0, None).await,
        NotRun::Namespace(error) if error.kind() == io::ErrorKind::NotFound
    ));
    std::fs::write(host.link(0), b"").unwrap();
    assert!(matches!(refused(0, None).await, NotRun::Namespace(_)));
    pool.shutdown_token.cancel();
    assert!(matches!(refused(0, None).await, NotRun::ShuttingDown));
    assert!(
        SlotGuard::try_acquire(&pool, 0).is_some(),
        "a refusal kept the slot"
    );
    assert_eq!(host.calls(), []);
}

// Catches a skipped readback, a retry, verification from nft's exit, or a
// present table listed more than once.
#[tokio::test]
async fn submit_outcome_and_readback_are_reported_separately() {
    let (listed, fell_back) = (
        &[SUBMIT, LIST_TABLE][..],
        &[SUBMIT, LIST_TABLE, LIST_TABLES][..],
    );
    for (fault, submitted, readback, commands) in [
        (Fault::Rejects, "rejected", "match", listed),
        (Fault::TimesOut, "unknown", "match", listed),
        (Fault::Drops, "committed", "mismatch", fell_back),
        (Fault::Unlistable, "committed", "inconclusive", fell_back),
    ] {
        let (pool, _jobs) = pool(1);
        let (_dir, store) = store(Some(12));
        let host = FakeHost::new(Some(fault));
        host.name(0, "net");
        set_slot(&pool, 0, SlotState::Leased, 1);
        let attempt = attempted(apply(&pool, &store, &host, 12, 0).await);
        let observed = (
            match attempt.submitted.as_ref().unwrap() {
                InstallOutcome::Committed => "committed",
                InstallOutcome::Rejected { .. } => "rejected",
                InstallOutcome::Unknown { .. } => "unknown",
            },
            match attempt.readback {
                Verification::Match => "match",
                Verification::Mismatch(_) => "mismatch",
                Verification::Inconclusive(_) => "inconclusive",
            },
        );
        assert_eq!(observed, (submitted, readback), "{fault:?}");
        assert_eq!(attempt.verified(), readback == "match", "{fault:?}");
        assert_eq!(host.installs().len(), 1, "{fault:?}: submitted once");
        assert_eq!(host.commands(), commands, "{fault:?}");
    }
}

// Catches a create taken as installed or as a replace when a table appears
// after the read that found none: the kernel refuses it whole, and the
// readback, not the submission, decides.
#[tokio::test]
async fn a_table_made_after_an_absent_read_refuses_the_create() {
    let (pool, _jobs) = pool(1);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    let namespace = host.name(0, "net");
    set_slot(&pool, 0, SlotState::Leased, 1);
    // The read lists the table, then the tables; the outside write follows.
    let racing = host.clone();
    hook(&host.listed, move || {
        let writer = racing.clone();
        hook(&racing.listed, move || {
            writer
                .tables
                .lock()
                .unwrap()
                .insert(namespace, installed(11));
        });
    });
    let request = SlotFirewallRequest {
        node_id: NODE,
        generation: 12,
        slot_id: 0,
        expected: None,
        skip_matching: true,
    };
    let report = pool.apply_firewall_rules_with(&store, request, host.clone(), fake_nft(&host));
    let attempt = attempted(bounded(report).await.unwrap());
    assert!(
        matches!(&attempt.readback, Verification::Mismatch(_)),
        "{:?}",
        attempt.readback
    );
    assert_eq!(attempt.refused().as_deref(), Some(EXISTS));
    assert_eq!(host.tables.lock().unwrap()[&namespace], installed(11));
    assert_eq!(
        host.commands(),
        [LIST_TABLE, LIST_TABLES, SUBMIT, LIST_TABLE]
    );
}

// Catches a failed install left unremembered, a timed-out, killed or stale one
// among them; one remembered though its readback matched or nft reported
// success; or an error kept past its bound or cut inside a character.
#[test]
fn only_a_failed_install_left_unmatched_is_refused() {
    let long = format!("nos{}", "\u{20ac}".repeat(50));
    let cut = format!("nos{}", "\u{20ac}".repeat(41));
    let rejected = || {
        Some(InstallOutcome::Rejected {
            stderr: long.clone(),
        })
    };
    let timed_out = || {
        Some(InstallOutcome::Unknown {
            error: io::ErrorKind::TimedOut.into(),
        })
    };
    let mismatch = || Verification::Mismatch(String::new());
    let inconclusive = || Verification::Inconclusive(String::new());
    let (current, stale) = (|| Ok(()), || Err(Stale::Slot));
    for (submitted, readback, current, refused) in [
        (rejected(), mismatch(), current(), Some(cut.clone())),
        (rejected(), inconclusive(), stale(), Some(cut)),
        (
            timed_out(),
            mismatch(),
            current(),
            Some("timed out".to_owned()),
        ),
        (rejected(), Verification::Match, current(), None),
        (timed_out(), Verification::Match, current(), None),
        (Some(InstallOutcome::Committed), mismatch(), current(), None),
    ] {
        let attempt = SlotFirewallAttempt {
            sequence: 0,
            node_id: NODE,
            assignment_generation: 12,
            revision_id: Uuid::from_u128(12),
            slot_id: 0,
            slot_generation: 1,
            sandbox_id: None,
            namespace: NamespaceIdentity {
                device: 1,
                inode: 1,
            },
            submitted,
            readback,
            current,
        };
        assert_eq!(attempt.refused(), refused, "{attempt:?}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Drift {
    AssignmentAdvanced,
    SlotReset,
    NamespaceReplaced,
    NamespaceRemoved,
}

// Catches a result current, relabelled or redirected after a change during nft.
#[tokio::test]
async fn changes_while_nft_runs_are_never_reported_current() {
    for drift in [
        Drift::AssignmentAdvanced,
        Drift::SlotReset,
        Drift::NamespaceReplaced,
        Drift::NamespaceRemoved,
    ] {
        let (pool, _jobs) = pool(1);
        let (_dir, store) = store(Some(12));
        let host = FakeHost::new(None);
        let pinned = host.name(0, "net");
        set_slot(&pool, 0, SlotState::Leased, 1);
        let (later, slots, fake) = (store.clone(), pool.clone(), host.clone());
        hook(&host.installed, move || match drift {
            Drift::AssignmentAdvanced => accept(&later, 13),
            Drift::SlotReset => set_slot(&slots, 0, SlotState::Dirty, 1),
            Drift::NamespaceReplaced => {
                fake.name(0, "ipc");
            }
            Drift::NamespaceRemoved => std::fs::remove_file(fake.link(0)).unwrap(),
        });
        let attempt = attempted(apply(&pool, &store, &host, 12, 0).await);

        assert_eq!(attempt.readback, Verification::Match, "{drift:?}");
        assert!(!attempt.verified(), "{drift:?}");
        let ipc = identity(std::fs::metadata("/proc/self/ns/ipc")).unwrap();
        let stale = attempt.current.as_ref().unwrap_err();
        let expected = match drift {
            Drift::AssignmentAdvanced => matches!(
                stale,
                Stale::Assignment(NotRunnable::NotCurrent { accepted: 13 })
            ),
            Drift::SlotReset => matches!(stale, Stale::Slot),
            Drift::NamespaceReplaced => matches!(stale, Stale::Namespace(Ok(now)) if *now == ipc),
            Drift::NamespaceRemoved => matches!(
                stale,
                Stale::Namespace(Err(error)) if error.kind() == io::ErrorKind::NotFound
            ),
        };
        assert!(expected, "{drift:?}: {stale:?}");
        assert_eq!(
            (attempt.assignment_generation, attempt.namespace),
            (12, pinned),
            "{drift:?}: labelled with what was attempted"
        );
        assert!(
            host.calls().iter().all(|called| *called == pinned),
            "{drift:?}: work followed the entry"
        );
    }
}

// Catches an older generation installed after a newer one was accepted.
#[tokio::test]
async fn an_older_invocation_never_reinstalls_over_a_newer_one() {
    let (pool, _jobs) = pool(1);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    let namespace = host.name(0, "net");
    set_slot(&pool, 0, SlotState::Leased, 1);
    let later = store.clone();
    hook(&host.looked_up, move || accept(&later, 13));
    assert!(matches!(
        apply(&pool, &store, &host, 12, 0).await,
        SlotFirewallReport::NotRun(NotRun::Assignment(NotRunnable::NotCurrent { accepted: 13 }))
    ));
    assert_eq!(host.calls(), []);

    let attempt = attempted(apply(&pool, &store, &host, 13, 0).await);
    assert!(attempt.verified(), "{attempt:?}");
    let assignment = (
        attempt.node_id,
        attempt.assignment_generation,
        attempt.revision_id,
    );
    assert_eq!(assignment, (NODE, 13, Uuid::from_u128(13)));
    let slot = (
        attempt.slot_id,
        attempt.slot_generation,
        attempt.sandbox_id.as_deref(),
    );
    assert_eq!(slot, (0, 1, Some("sandbox-0")));
    assert_eq!(attempt.namespace, namespace);
}

// Catches ownership tied to the caller, kept, blocking other slots, or nudging reset.
#[tokio::test]
async fn a_dropped_caller_keeps_the_slot_while_nft_runs() {
    let (pool, mut jobs) = pool(2);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    host.name(0, "net");
    let other = host.name(1, "uts");
    set_slot(&pool, 0, SlotState::Leased, 1);
    set_slot(&pool, 1, SlotState::Ready, 1);
    let (enter, entered) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    hook(&host.installed, move || {
        let _ = enter.send(());
        // Also ends once a failed test drops `release`.
        let _ = released.recv_timeout(BOUND);
    });
    let caller = tokio::spawn({
        let (pool, store, host) = (pool.clone(), store.clone(), host.clone());
        async move { apply(&pool, &store, &host, 12, 0).await }
    });
    bounded(entered).await.unwrap();
    caller.abort();
    assert!(bounded(caller).await.unwrap_err().is_cancelled());

    assert!(SlotGuard::try_acquire(&pool, 0).is_none(), "released early");
    let progressed = attempted(apply(&pool, &store, &host, 12, 1).await);
    assert!(progressed.verified());
    assert_eq!((progressed.namespace, progressed.sandbox_id), (other, None));

    release.send(()).unwrap();
    pool.task_tracker.close();
    bounded(pool.task_tracker.wait()).await;
    assert!(jobs.try_recv().is_err(), "a neutral release nudged reset");
    assert!(SlotGuard::try_acquire(&pool, 0).is_some(), "never released");
}
