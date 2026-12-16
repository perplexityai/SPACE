use super::*;
use pplx_space_cgroup_v2::memory::CgroupMemoryLimit;
use pplx_space_node_runtime_core::cgroup::DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB;
use std::os::unix::fs::MetadataExt;

#[test]
fn samples_only_populated_cgroups_and_never_substitutes_zero_for_unreadable_memory() {
    let dir = tempfile::tempdir().expect("temporary cgroup");
    let root = dir.path();
    let write = |name: &str, value: &str| {
        std::fs::write(root.join(name), value).expect("write cgroup file");
    };
    assert_eq!(read_sample(root), None);

    write("cgroup.events", "populated 1\nfrozen 1\n");
    write("memory.current", "987654321\n");
    write("memory.stat", "anon_thp 1024\nfile 5678\nanon 123456789\n");
    let two_gib_limit = (2048 + DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB) * 1024 * 1024;
    for (limit, bucket) in [
        (two_gib_limit, CgroupLimitBucket::UpTo2Gib),
        (two_gib_limit + 1, CgroupLimitBucket::UpTo4Gib),
    ] {
        write("memory.max", &format!("{limit}\n"));
        let sample = read_sample(root).expect("populated cgroup is sampled");
        assert_eq!(sample.usage.current_bytes, 987654321);
        assert_eq!(sample.usage.anon_bytes, Some(123456789));
        assert_eq!(
            CgroupLimitBucket::from_memory_max(sample.usage.limit),
            bucket
        );
    }

    write("memory.stat", "anon_thp 1024\nfile 5678\n");
    write("memory.max", "max\n");
    let sample = read_sample(root).expect("current is available");
    assert_eq!(sample.usage.anon_bytes, None);
    assert_eq!(sample.usage.limit, CgroupMemoryLimit::Unlimited);

    std::fs::remove_file(root.join("memory.max")).expect("remove the limit fixture");
    let sample = read_sample(root).expect("missing limit does not hide available usage");
    assert_eq!(sample.usage.limit, CgroupMemoryLimit::Unknown);

    write("memory.current", "invalid\n");
    assert_eq!(read_sample(root), None);
    write("memory.current", "987654321\n");
    write("cgroup.events", "populated 0\nfrozen 0\n");
    assert_eq!(read_sample(root), None);
}

fn write_counters(root: &Path, refaults: u64, local_max: u64) {
    let write = |name: &str, value: &str| {
        std::fs::write(root.join(name), value).expect("write cgroup file");
    };
    write("cgroup.events", "populated 1\n");
    write("memory.current", "4096\n");
    write("memory.max", "max\n");
    write(
        "memory.stat",
        &format!("anon 1\nworkingset_refault_file {refaults}\npgmajfault 8\n"),
    );
    write(
        "memory.events.local",
        &format!("low 0\nhigh 0\nmax {local_max}\noom 0\n"),
    );
    write(
        "io.stat",
        "259:0 rbytes=8192 wbytes=0\n7:1 rbytes=4096 wbytes=0\n",
    );
}

fn identity(path: &Path) -> (u64, u64) {
    let metadata = std::fs::metadata(path).unwrap();
    (metadata.dev(), metadata.ino())
}

#[test]
fn samples_reclaim_counters_with_the_cgroup_identity() {
    let dir = tempfile::tempdir().expect("temporary cgroup");
    let root = dir.path();
    write_counters(root, 70, 5);
    let counters = read_sample(root).expect("populated cgroup").counters;
    assert_eq!(counters.identity, identity(root));
    assert_eq!(counters.refault_file, Some(70));
    assert_eq!(counters.local_max_events, Some(5));
    assert_eq!(
        counters.io.as_ref().map(|io| io.growth_from_zero().read),
        Some(12288)
    );

    // An io.stat whose device lines carry no rbytes leaves read bytes
    // unknown; one with no device lines read nothing.
    let read_bytes = |content: &str, previous: Option<&str>| {
        let with_io = |content: &str| VmCounters {
            io: Some(CgroupIoBytes::parse(content)),
            ..counters.clone()
        };
        match previous {
            None => with_io(content).growth_from_zero(counters.sampled_at),
            Some(previous) => with_io(content).growth_since(&with_io(previous)),
        }
        .io_read_bytes
    };
    assert_eq!(read_bytes("259:0 wbytes=10\n", None), None);
    assert_eq!(read_bytes("259:0 rbytes=bad\n", None), None);
    assert_eq!(read_bytes("", None), Some(0));
    assert_eq!(
        read_bytes("259:0 wbytes=10\n", Some("259:0 rbytes=5\n")),
        None
    );
    assert_eq!(
        read_bytes("259:0 rbytes=9\n", Some("259:0 wbytes=1\n")),
        None
    );
    assert_eq!(
        read_bytes("259:0 rbytes=9\n", Some("259:0 rbytes=5\n")),
        Some(4)
    );

    // Without the io controller or local events the counters are unknown.
    std::fs::remove_file(root.join("io.stat")).unwrap();
    std::fs::remove_file(root.join("memory.events.local")).unwrap();
    let counters = read_sample(root).expect("populated cgroup").counters;
    assert_eq!(counters.io, None);
    assert_eq!(counters.local_max_events, None);
}

#[test]
fn counters_and_identity_come_from_the_opened_cgroup() {
    let dir = tempfile::tempdir().expect("temporary parent");
    let path = dir.path().join("vm");
    std::fs::create_dir(&path).unwrap();
    write_counters(&path, 70, 5);
    let opened = File::open(&path).unwrap();
    let old = identity(&path);

    // The cgroup is replaced at the same path between the open and the read.
    let moved = dir.path().join("removed");
    std::fs::rename(&path, &moved).unwrap();
    std::fs::create_dir(&path).unwrap();
    write_counters(&path, 3, 1);

    let counters = read_sample_from(&opened).expect("opened cgroup").counters;
    assert_eq!(
        (
            counters.identity,
            counters.refault_file,
            counters.local_max_events
        ),
        (old, Some(70), Some(5))
    );
    let counters = read_sample(&path).expect("new cgroup").counters;
    assert_ne!(counters.identity, old);
    assert_eq!(counters.refault_file, Some(3));

    // Once the opened cgroup is gone, nothing is read through it.
    std::fs::remove_dir_all(&moved).unwrap();
    assert_eq!(read_sample_from(&opened), None);
}

fn sandbox(byte: u8) -> SandboxId {
    let mut bytes = [0; 16];
    bytes[15] = byte;
    // UUIDv7 version and variant bits.
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    uuid::Uuid::from_bytes(bytes)
        .to_string()
        .parse()
        .expect("synthetic sandbox ID")
}

#[test]
fn growth_counts_new_cgroups_from_zero_after_the_first_sweep() {
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    let counters = |sampled_at, inode, refaults, max| VmCounters {
        sampled_at: at(sampled_at),
        identity: (1, inode),
        refault_file: Some(refaults),
        local_max_events: Some(max),
        io: None,
    };
    let growth = |elapsed, refaults, max| VmCgroupGrowth {
        elapsed: Duration::from_secs(elapsed),
        refault_file: refaults,
        local_max_events: max,
        io_read_bytes: None,
    };
    let (vm, other, late, restored) = (sandbox(1), sandbox(2), sandbox(3), sandbox(4));
    let tags = (CgroupLimitBucket::UpTo2Gib, AgeBucket::Under5m);
    let mut tracker = GrowthTracker::default();
    let sweep = |tracker: &mut GrowthTracker,
                 sweep_at,
                 resident: &[SandboxId],
                 sampled: Vec<(SandboxId, VmCounters)>| {
        let resident: HashSet<_> = resident.iter().copied().collect();
        let growth = tracker.record(
            at(sweep_at),
            &resident,
            sampled
                .into_iter()
                .map(|(id, counters)| (id, counters, tags.0, tags.1))
                .collect(),
        );
        let max_events = vms_with_max_events(&resident, &growth);
        let growth: Vec<_> = growth.into_iter().map(|(growth, ..)| growth).collect();
        (growth, max_events)
    };

    // The first sweep after start is only a baseline, even for VMs it does
    // not reach.
    assert_eq!(
        sweep(
            &mut tracker,
            0,
            &[vm, other],
            vec![(vm, counters(1, 9, 100, 2))]
        ),
        (vec![], None)
    );
    // Same cgroup: growth since its previous sample. `other` was resident
    // but unsampled at the first sweep, so its cgroup may be old: baseline.
    // `late` arrived after the first sweep: everything counts, since then.
    assert_eq!(
        sweep(
            &mut tracker,
            30,
            &[vm, other, late],
            vec![
                (vm, counters(31, 9, 160, 5)),
                (other, counters(32, 3, 1, 0)),
                (late, counters(33, 5, 40, 4)),
            ]
        ),
        (
            vec![growth(30, Some(60), Some(3)), growth(33, Some(40), Some(4))],
            Some(2)
        )
    );
    // Recreated while resident (new identity): counts from zero since the
    // previous sample. A counter that went backwards in the same cgroup is
    // unknown. `restored` arrived but was not reached: it counts from zero
    // at its first sample, since the sweep before it arrived.
    assert_eq!(
        sweep(
            &mut tracker,
            60,
            &[vm, other, late, restored],
            vec![(vm, counters(61, 10, 7, 1)), (other, counters(62, 3, 0, 0)),]
        ),
        (
            vec![growth(30, Some(7), Some(1)), growth(30, None, Some(0))],
            Some(1)
        )
    );
    assert_eq!(
        sweep(
            &mut tracker,
            90,
            &[vm, restored],
            vec![(restored, counters(95, 6, 50, 9))]
        ),
        (vec![growth(65, Some(50), Some(9))], Some(1))
    );
    // A VM that leaves keeps its identity while its cgroup exists, so a
    // return with the same cgroup grows from the last sample, not from zero.
    assert_eq!(tracker_departed(&tracker, &[vm, restored]), [other, late]);
    assert_eq!(
        sweep(
            &mut tracker,
            120,
            &[vm, restored, late],
            vec![(late, counters(121, 5, 46, 4))]
        ),
        (vec![growth(88, Some(6), Some(0))], Some(0))
    );
    // Once its cgroup is gone it is forgotten, and a return counts from zero
    // since the previous sweep.
    tracker.forget(&[other]);
    assert_eq!(
        sweep(
            &mut tracker,
            150,
            &[vm, other],
            vec![(other, counters(152, 11, 8, 2))]
        ),
        (vec![growth(32, Some(8), Some(2))], Some(1))
    );
    // Without a comparable local max count the gauge is unknown; with no
    // resident VM it is a known 0.
    assert_eq!(sweep(&mut tracker, 180, &[vm], vec![]), (vec![], None));
    assert_eq!(sweep(&mut tracker, 210, &[], vec![]), (vec![], Some(0)));
}

fn tracker_departed(tracker: &GrowthTracker, resident: &[SandboxId]) -> Vec<SandboxId> {
    let mut departed = tracker.departed(&resident.iter().copied().collect());
    departed.sort_unstable();
    departed
}

#[tokio::test(start_paused = true)]
async fn repeated_truncated_sweeps_sample_the_tail_of_the_inventory() {
    let targets = [0, 1, 2, 3, 4, 5];
    for (delays, nominal_completions) in [([3000; 6], 2), ([1000, 3500, 4500, 1000, 3500, 4500], 3)]
    {
        let completed = std::sync::Mutex::new(Vec::new());
        let visit = |target: usize| {
            let completed = &completed;
            async move {
                tokio::time::sleep(Duration::from_millis(delays[target])).await;
                completed.lock().unwrap().push(target);
            }
        };
        let mut cursor = 0;
        let max_sweeps = targets.len().div_ceil(nominal_completions) + 1;
        for _ in 0..max_sweeps {
            assert!(sweep(targets.to_vec(), &mut cursor, visit).await);
        }
        let mut sampled = completed.into_inner().unwrap();
        sampled.sort_unstable();
        sampled.dedup();
        assert_eq!(sampled, targets);
    }
}

fn resident_info(sandbox_id: SandboxId) -> SidecarInfo {
    SidecarInfo {
        guest_image: Default::default(),
        node_execution_id: None,
        sandbox_id: sandbox_id.to_string(),
        created_at: None,
        template: "seed".to_string(),
        uid: None,
        runtime_pid: None,
        spaced_host_pid: None,
        netgtw_pid: None,
        vsock_uds_path: None,
        process_env: Default::default(),
        network_tx_bytes: 0,
        network_rx_bytes: 0,
    }
}

#[tokio::test(start_paused = true)]
async fn first_sweep_after_recovery_baselines_the_recovered_vms() {
    let parent = tempfile::tempdir().expect("temporary cgroup parent");
    let vm = sandbox(1);
    let cgroup = parent.path().join(vm.to_string());
    std::fs::create_dir(&cgroup).unwrap();
    // A VM that survived the restart, with large lifetime counters.
    write_counters(&cgroup, 2_000_000, 40);
    let sidecars = Arc::new(Mutex::new(HashMap::new()));
    let (recovered, shutdown) = (CancellationToken::new(), CancellationToken::new());
    let (sweeps, mut swept) = tokio::sync::mpsc::unbounded_channel();
    let sampler = tokio::spawn(sample(
        Arc::clone(&sidecars),
        HostReads::new(1),
        Arc::from(parent.path()),
        recovered.clone(),
        shutdown.clone(),
        move |max_events, growth: &[(VmCgroupGrowth, CgroupLimitBucket, AgeBucket)]| {
            let growth: Vec<_> = growth
                .iter()
                .map(|(growth, ..)| (growth.refault_file, growth.local_max_events))
                .collect();
            sweeps.send((max_events, growth)).unwrap();
        },
    ));

    // Before recovery finishes the inventory is empty and nothing is swept.
    tokio::time::sleep(SAMPLE_INTERVAL * 3).await;
    assert_eq!(
        swept.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    );

    // Recovery re-registers the VM, then signals.
    sidecars
        .lock()
        .await
        .insert(vm.to_string(), resident_info(vm));
    recovered.cancel();
    assert_eq!(swept.recv().await, Some((None, vec![])));

    // The next sweep counts growth since that baseline.
    write_counters(&cgroup, 2_000_090, 41);
    assert_eq!(
        swept.recv().await,
        Some((Some(1), vec![(Some(90), Some(1))]))
    );
    shutdown.cancel();
    sampler.await.unwrap();
}
