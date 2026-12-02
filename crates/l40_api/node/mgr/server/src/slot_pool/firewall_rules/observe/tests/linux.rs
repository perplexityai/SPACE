//! Observation against nftables in disposable network namespaces, and the
//! process census against guests in a disposable cgroup tree below the test's
//! own cgroup. Needs root, iproute2, nftables and a writable cgroup v2
//! hierarchy; listed in the nextest privileged group.

use std::sync::Mutex;

use super::*;
use crate::firewall::rules::install::{InstallOutcome, install_with};
use crate::firewall::rules::render;
use crate::netns_tests::{TestNamespace, contained};
use crate::slot_pool::firewall_rules::tests::BOUND;
use crate::slot_pool::firewall_rules::tests::linux::{Redirected, owned_table};
use guest::Guest;

mod guest;

// Catches a verdict that disagrees with what nft lists in a real sandbox
// namespace, or an observation that repairs the drift it reads.
#[test]
fn reads_real_tables_and_leaves_drift_alone() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let [matching, drifted] = [(); 2].map(|()| TestNamespace::create());
    let (pool, _jobs) = pool(2);
    let (_dir, store) = store(Some(12));
    for slot_id in [0, 1] {
        set_slot(&pool, slot_id, SlotState::Leased, 1);
    }
    let revision = store.current().unwrap().unwrap().revision.clone();
    let budget = crate::host_command::PROBE_BUDGET;
    for namespace in [&matching, &drifted] {
        let netns = File::open(format!("/run/netns/{}", namespace.name())).unwrap();
        let outcome = contained(|| install_with(&render(&revision), &netns, &nft));
        assert!(matches!(outcome, InstallOutcome::Committed), "{outcome:?}");
    }
    let netns = File::open(format!("/run/netns/{}", drifted.name())).unwrap();
    let flush = ["flush", "chain", "ip", "space_firewall_rules", "guest_drop"];
    let flushed = contained(|| nft(&netns, &flush, b"", budget)).unwrap();
    assert!(flushed.status.success(), "{flushed:?}");
    let names = [&matching, &drifted].map(|namespace| namespace.name().to_string());
    let host = Arc::new(Redirected(names.into()));
    // A blocking thread the runtime starts inherits this contained namespace.
    let observed = contained(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(pool.observe_firewall_rules_with(
                &store,
                (NODE, 12),
                host,
                Arc::new(nft),
                |_, _| false,
                SWEEP_BUDGET,
            ))
            .unwrap()
    });
    let outcomes: Vec<_> = observed.slots.iter().map(|slot| slot.outcome).collect();
    let mismatch = SlotOutcome::Failed(Failure::RulesMismatch);
    assert_eq!(outcomes, [SlotOutcome::Verified, mismatch]);
    // The table and chain, without the flushed rule.
    assert_eq!(owned_table(&drifted), installed(12)[..2]);
}

/// A cgroup v2 subtree at the root of a disposable private cgroup namespace.
/// Dropped after its guests, it kills any left.
struct TestTree(PathBuf);

impl TestTree {
    fn create() -> Self {
        // Opt-in is deliberate: never discover a host cgroup and mutate it.
        assert_eq!(
            std::env::var("SPACE_TEST_EXECUTION_PRIVATE_CGROUP_NS").as_deref(),
            Ok("1"),
            "set SPACE_TEST_EXECUTION_PRIVATE_CGROUP_NS=1 in a disposable private cgroup namespace",
        );
        assert_eq!(
            std::fs::read_to_string("/proc/self/cgroup").unwrap(),
            "0::/\n",
            "run in a private cgroup v2 namespace",
        );
        let name = format!("space-test-{}", Uuid::now_v7().simple());
        let path = Path::new("/sys/fs/cgroup").join(name);
        // Exclusive creation, so cleanup can only touch this fixture.
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn cgroup(&self, name: &str) -> PathBuf {
        let path = self.0.join(name);
        if !path.exists() {
            std::fs::create_dir(&path).unwrap();
        }
        path
    }
}

impl Drop for TestTree {
    fn drop(&mut self) {
        let mut children: Vec<_> = std::fs::read_dir(&self.0)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .map(|entry| entry.path())
            .collect();
        children.push(self.0.clone());
        for cgroup in &children {
            let _ = std::fs::write(cgroup.join("cgroup.kill"), "1");
        }
        for cgroup in &children {
            let deadline = Instant::now() + BOUND;
            while std::fs::remove_dir(cgroup).is_err_and(|error| {
                error.kind() != io::ErrorKind::NotFound && Instant::now() < deadline
            }) {
                std::thread::sleep(Duration::from_millis(10));
            }
            if cgroup.exists() {
                eprintln!("failed to remove test cgroup {}", cgroup.display());
            }
        }
    }
}

type TreeHook = Mutex<Option<(PathBuf, Box<dyn FnOnce() + Send>)>>;

/// Runs `hook`'s action once, when the scan reaches its cgroup.
fn fire_at(hook: &TreeHook, cgroup: &Path) {
    let mut slot = hook.lock().unwrap();
    if slot.as_ref().is_some_and(|(at, _)| at == cgroup)
        && let Some((_, action)) = slot.take()
    {
        drop(slot);
        action();
    }
}

/// Real slot namespaces in `/run/netns`, no namespace directory, and the
/// test's cgroup tree.
struct Tree {
    names: Vec<String>,
    root: PathBuf,
    listed: TreeHook,
    pinned: TreeHook,
}

impl SlotHost for Tree {
    fn namespace_path(&self, slot: &SlotInfo) -> PathBuf {
        format!("/run/netns/{}", self.names[slot.slot as usize]).into()
    }

    fn process_tree(&self) -> Option<&Path> {
        Some(&self.root)
    }

    fn tree_listed(&self, cgroup: &Path) {
        fire_at(&self.listed, cgroup);
    }

    fn tree_pinned(&self, cgroup: &Path) {
        fire_at(&self.pinned, cgroup);
    }
}

/// Slots 0 and 1 leased to `sandbox-0` and `sandbox-1`, slot 2 a ready pool
/// slot, each in its own namespace with generation 12 installed; next to
/// them a stray namespace no slot or process uses, standing in for a lost
/// one, and a CNI-named one a pod process outside the tree uses.
struct Node {
    pool: Arc<NetworkPool>,
    _jobs: tokio::sync::mpsc::Receiver<()>,
    _dir: tempfile::TempDir,
    store: Arc<FirewallAssignments>,
    slots: Vec<TestNamespace>,
    stray: TestNamespace,
    cni: TestNamespace,
}

/// Indices of the namespaces a guest may enter.
const SLOT_0: u8 = 0;
const SLOT_1: u8 = 1;
const SLOT_2: u8 = 2;
const STRAY: u8 = 3;
const CNI: u8 = 4;

impl Node {
    fn new() -> Self {
        let (pool, jobs) = pool(3);
        let (dir, store) = store(Some(12));
        for (slot_id, state) in [
            (0, SlotState::Leased),
            (1, SlotState::Leased),
            (2, SlotState::Ready),
        ] {
            set_slot(&pool, slot_id, state, 1);
        }
        let revision = store.current().unwrap().unwrap().revision.clone();
        let slots: Vec<_> = (0..3).map(|_| TestNamespace::create()).collect();
        for namespace in &slots {
            let netns = File::open(format!("/run/netns/{}", namespace.name())).unwrap();
            let outcome = contained(|| install_with(&render(&revision), &netns, &nft));
            assert!(matches!(outcome, InstallOutcome::Committed), "{outcome:?}");
        }
        Self {
            pool,
            _jobs: jobs,
            _dir: dir,
            store,
            slots,
            stray: TestNamespace::create(),
            cni: TestNamespace::create(),
        }
    }

    fn namespaces(&self) -> Vec<File> {
        let all = self.slots.iter().chain([&self.stray, &self.cni]);
        all.map(|namespace| File::open(format!("/run/netns/{}", namespace.name())).unwrap())
            .collect()
    }

    fn guest(&self) -> Guest {
        let namespaces = self.namespaces();
        Guest::spawn(&namespaces.iter().collect::<Vec<_>>())
    }

    fn host(&self, tree: &TestTree) -> Arc<Tree> {
        Arc::new(Tree {
            names: self
                .slots
                .iter()
                .map(|slot| slot.name().to_string())
                .collect(),
            root: tree.0.clone(),
            listed: Mutex::default(),
            pinned: Mutex::default(),
        })
    }

    fn census(&self, host: Arc<Tree>, budget: Duration) -> FirewallObservation {
        contained(|| {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(self.pool.observe_firewall_rules_with(
                    &self.store,
                    (NODE, 12),
                    host,
                    Arc::new(nft),
                    |_, _| false,
                    budget,
                ))
                .unwrap()
        })
    }
}

/// A launched sandbox: its VM attached to a tap in its slot's namespace, and
/// a sidecar in that namespace with no tap.
fn launch(node: &Node, tree: &TestTree, slot: u8) -> [Guest; 2] {
    let [vm, sidecar] = [(); 2].map(|()| node.guest());
    vm.join(&tree.cgroup(&format!("sandbox-{slot}")));
    vm.enter(slot);
    vm.attach(0);
    sidecar.enter(slot);
    sidecar.join(&tree.cgroup(&format!("sbx-sandbox-{slot}")));
    [vm, sidecar]
}

fn extras(guests: &[&Guest]) -> Vec<CensusGap> {
    let mut entries: Vec<_> = guests
        .iter()
        .map(|guest| (guest.pid(), guest.entry()))
        .collect();
    entries.sort();
    entries
        .into_iter()
        .map(|(_, entry)| CensusGap::Extra { entry })
        .collect()
}

// Catches a census that misses a lost VM, a tap or a thread outside its slot,
// a member of another sandbox or of none, two taps in one namespace, a guest
// in a pool slot, or a tap it can't follow, or one that counts an idle stray
// namespace, a CNI namespace's process outside the tree, a sidecar, a thread
// with its own descriptors but no tap, or stops reading back every slot.
#[test]
fn the_tree_census_accounts_for_every_process_and_tap() {
    if !pplx_space_test_env::root_or_skip("create network namespaces, nftables tables and cgroups")
    {
        return;
    }
    let tree = TestTree::create();
    let node = Node::new();
    let running = [launch(&node, &tree, SLOT_0), launch(&node, &tree, SLOT_1)];
    let pod = node.guest();
    pod.enter(CNI);
    pod.attach(0);
    let verified = [SlotOutcome::Verified; 3];

    #[derive(Clone, Copy)]
    enum Expect {
        /// Each added guest is an extra.
        Extras,
        Unreadable,
        Complete,
    }
    use Expect::{Complete, Extras, Unreadable};
    type Setup = fn(&Node, &TestTree) -> Vec<Guest>;
    let lost_vm: Setup = |node, tree| {
        let vm = node.guest();
        vm.join(&tree.cgroup("sandbox-9"));
        vm.enter(STRAY);
        vm.attach(0);
        vec![vm]
    };
    let tap_elsewhere: Setup = |node, tree| {
        let vm = node.guest();
        vm.join(&tree.cgroup("sandbox-0"));
        vm.enter(STRAY);
        vm.attach(1);
        vm.enter(SLOT_0);
        vec![vm]
    };
    let thread_elsewhere: Setup = |node, tree| {
        let helper = node.guest();
        helper.enter(SLOT_1);
        helper.join(&tree.cgroup("sbx-sandbox-1"));
        helper.thread_in(STRAY);
        vec![helper]
    };
    let other_sandbox: Setup = |node, tree| {
        let sidecar = node.guest();
        sidecar.enter(SLOT_0);
        sidecar.join(&tree.cgroup("sbx-sandbox-1"));
        vec![sidecar]
    };
    let no_sandbox: Setup = |node, tree| {
        let helper = node.guest();
        helper.enter(SLOT_0);
        helper.join(&tree.0);
        vec![helper]
    };
    let pool_slot: Setup = |node, tree| {
        let vm = node.guest();
        vm.join(&tree.cgroup("sandbox-2"));
        vm.enter(SLOT_2);
        vm.attach(0);
        vec![vm]
    };
    let unnamed_in_pool_slot: Setup = |node, tree| {
        let sidecar = node.guest();
        sidecar.enter(SLOT_2);
        sidecar.join(&tree.cgroup("sbx-"));
        vec![sidecar]
    };
    let private_table: Setup = |node, tree| {
        let helper = node.guest();
        helper.enter(SLOT_1);
        helper.join(&tree.cgroup("sbx-sandbox-1"));
        helper.private_thread();
        vec![helper]
    };
    let private_table_with_tap: Setup = |node, tree| {
        let vm = node.guest();
        vm.join(&tree.cgroup("sandbox-1"));
        vm.enter(SLOT_1);
        vm.attach(1);
        vm.private_thread();
        vec![vm]
    };
    let vhost_net: Setup = |node, tree| {
        let vm = node.guest();
        vm.join(&tree.cgroup("sandbox-1"));
        vm.enter(SLOT_1);
        vm.open_vhost_net();
        vec![vm]
    };
    let idle: Setup = |_, _| Vec::new();

    assert!(
        Path::new("/dev/vhost-net").exists(),
        "a case holds /dev/vhost-net"
    );
    let census = node.census(node.host(&tree), SWEEP_BUDGET);
    let outcomes: Vec<_> = census.slots.iter().map(|slot| slot.outcome).collect();
    assert_eq!(
        (census.census.gaps, outcomes),
        (Vec::new(), verified.to_vec())
    );

    for (case, setup, expect) in [
        ("lost vm", lost_vm, Extras),
        ("tap in a stray namespace", tap_elsewhere, Extras),
        ("thread in a stray namespace", thread_elsewhere, Extras),
        ("another sandbox's namespace", other_sandbox, Extras),
        ("no sandbox's cgroup", no_sandbox, Extras),
        ("a pool slot's namespace", pool_slot, Extras),
        (
            "an empty sandbox name in a pool slot",
            unnamed_in_pool_slot,
            Extras,
        ),
        ("a thread's own descriptor table", private_table, Complete),
        (
            "a tap in a thread's own table",
            private_table_with_tap,
            Unreadable,
        ),
        ("a vhost-net descriptor", vhost_net, Unreadable),
        ("an idle stray namespace", idle, Complete),
    ] {
        let guests = setup(&node, &tree);
        let expected = match expect {
            Extras => extras(&guests.iter().collect::<Vec<_>>()),
            Unreadable => vec![CensusGap::ListingFailed],
            Complete => Vec::new(),
        };
        let census = node.census(node.host(&tree), SWEEP_BUDGET);
        let outcomes: Vec<_> = census.slots.iter().map(|slot| slot.outcome).collect();
        assert_eq!(
            (census.census.gaps, outcomes),
            (expected, verified.to_vec()),
            "{case}"
        );
    }

    // A second guest attached in slot 0's namespace: both are gaps.
    let second = node.guest();
    second.join(&tree.cgroup("sandbox-0"));
    second.enter(SLOT_0);
    second.attach(1);
    let census = node.census(node.host(&tree), SWEEP_BUDGET);
    assert_eq!(census.census.gaps, extras(&[&running[0][0], &second]));
}

// Catches a census that can't read a VM that has run its vCPU, whose kernel
// worker threads (such as KVM's huge-page recovery) join its thread group
// with no descriptor table, and so never completes on a node.
#[test]
fn a_running_vms_kernel_workers_leave_the_census_complete() {
    if !pplx_space_test_env::root_or_skip("create network namespaces, nftables tables and cgroups")
    {
        return;
    }
    assert!(Path::new("/dev/kvm").exists(), "this test runs a KVM vCPU");
    let tree = TestTree::create();
    let node = Node::new();
    let [vm, _sidecar] = launch(&node, &tree, SLOT_0);
    vm.run_vcpu();
    // From Linux 6.13, and its backports, the worker is a thread of the VMM;
    // before, a kernel thread moved into the VMM's cgroup.
    let tasks = std::fs::read_dir(format!("/proc/{}/task", vm.pid())).unwrap();
    let procs = std::fs::read_to_string(tree.0.join("sandbox-0/cgroup.procs")).unwrap();
    assert!(
        tasks.count() > 1 || procs.lines().count() > 1,
        "running the vCPU started no worker"
    );
    let census = node.census(node.host(&tree), SWEEP_BUDGET);
    assert_eq!(census.census.gaps, []);
}

// Catches a census that judges a pinned process that exited before it was
// read, or a process that reused a listed PID outside the tree, as a member.
#[test]
fn processes_that_exit_or_reuse_a_pid_mid_scan_are_judged_as_themselves() {
    if !pplx_space_test_env::root_or_skip("create network namespaces, nftables tables and cgroups")
    {
        return;
    }
    let tree = TestTree::create();
    let node = Node::new();
    let lost = node.guest();
    let cgroup = tree.cgroup("sandbox-9");
    lost.join(&cgroup);
    lost.enter(STRAY);
    lost.attach(0);
    let host = node.host(&tree);
    let lost = Mutex::new(Some(lost));
    let lost = Arc::new(lost);
    let exits = lost.clone();
    *host.pinned.lock().unwrap() =
        Some((cgroup, Box::new(move || drop(exits.lock().unwrap().take()))));
    let census = node.census(host, SWEEP_BUDGET);
    assert!(
        lost.lock().unwrap().is_none(),
        "the lost guest outlived its hook"
    );
    assert_eq!(census.census.gaps, []);

    // A sidecar in its slot exits once listed, and a process outside the tree
    // in a stray namespace takes its PID before it is pinned.
    let sidecar = node.guest();
    let cgroup = tree.cgroup("sbx-sandbox-0");
    sidecar.enter(SLOT_0);
    sidecar.join(&cgroup);
    let host = node.host(&tree);
    let reused = Arc::new(Mutex::new(None));
    let (namespaces, taker) = (node.namespaces(), reused.clone());
    *host.listed.lock().unwrap() = Some((
        cgroup,
        Box::new(move || {
            let pid = sidecar.pid();
            drop(sidecar);
            let guest = reuse(pid, &namespaces.iter().collect::<Vec<_>>());
            guest.enter(STRAY);
            guest.attach(0);
            *taker.lock().unwrap() = Some(guest);
        }),
    ));
    let census = node.census(host, SWEEP_BUDGET);
    assert!(
        reused.lock().unwrap().is_some(),
        "no process reused the PID"
    );
    assert_eq!(census.census.gaps, []);
}

/// A guest that takes `pid`, just freed.
fn reuse(pid: u32, namespaces: &[&File]) -> Guest {
    let guest = Guest::spawn_as(namespaces, pid);
    assert_eq!(guest.pid(), pid);
    guest
}

// Catches a launch order in which a guest holds an attached tap the census
// can't see, or a census that misses a launcher in the tree outside its slot.
// The jailer enters the namespace and then the tree, as the sidecar launcher
// does; the contained launcher the other way round. Each VMM attaches last.
#[test]
fn no_launch_order_hides_an_attached_tap() {
    if !pplx_space_test_env::root_or_skip("create network namespaces, nftables tables and cgroups")
    {
        return;
    }
    let tree = TestTree::create();
    let node = Node::new();
    let cgroup = tree.cgroup("sandbox-0");
    enum Step {
        Enter,
        Join,
        Attach,
    }
    for (order, steps) in [
        ("jailer", [Step::Enter, Step::Join, Step::Attach]),
        ("contained", [Step::Join, Step::Enter, Step::Attach]),
    ] {
        let guest = node.guest();
        let mut seen = Vec::new();
        for step in steps {
            match step {
                Step::Enter => guest.enter(SLOT_0),
                Step::Join => guest.join(&cgroup),
                Step::Attach => guest.attach(0),
            }
            seen.push(node.census(node.host(&tree), SWEEP_BUDGET).census.gaps);
        }
        let launcher_outside_its_slot = match order {
            "jailer" => Vec::new(),
            _ => extras(&[&guest]),
        };
        assert_eq!(
            seen,
            [launcher_outside_its_slot, Vec::new(), Vec::new()],
            "{order}"
        );
        // Released and reset while its VM still runs.
        set_slot(&node.pool, 0, SlotState::Ready, 2);
        let census = node.census(node.host(&tree), SWEEP_BUDGET);
        assert_eq!(census.census.gaps, extras(&[&guest]), "{order}");
        set_slot(&node.pool, 0, SlotState::Leased, 3);
    }
}

// Catches a census that reads complete with no cgroup v2 tree, an unreadable
// one, or members left unexamined at the deadline.
#[test]
fn an_unowned_or_unreadable_tree_or_the_deadline_leaves_the_census_incomplete() {
    if !pplx_space_test_env::root_or_skip("create network namespaces, nftables tables and cgroups")
    {
        return;
    }
    let tree = TestTree::create();
    let node = Node::new();
    let _running = launch(&node, &tree, SLOT_0);
    let not_cgroup = tempfile::tempdir().unwrap();
    let at = |root: PathBuf| {
        let host = node.host(&tree);
        Arc::new(Tree {
            names: host.names.clone(),
            root,
            listed: Mutex::default(),
            pinned: Mutex::default(),
        })
    };
    for (root, gap) in [
        (not_cgroup.path().to_path_buf(), CensusGap::Unowned),
        (tree.0.join("absent"), CensusGap::Unowned),
        (tree.0.join("cgroup.procs"), CensusGap::ListingFailed),
    ] {
        let census = node.census(at(root.clone()), SWEEP_BUDGET);
        assert_eq!(census.census.gaps, [gap], "{}", root.display());
    }
    let census = node.census(node.host(&tree), Duration::ZERO);
    let mut gaps: Vec<_> = [0, 1, 2]
        .map(|slot_id| CensusGap::Unread { slot_id })
        .into();
    gaps.push(CensusGap::Truncated { omitted: 2 });
    assert_eq!(census.census.gaps, gaps);
}
