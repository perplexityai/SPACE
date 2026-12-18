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
fn growth_counts_a_new_cgroup_from_zero_only_when_a_listing_lacked_it() {
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    // Each read takes a second, so a rate from zero must run to its end.
    let counters = |sampled_at, inode, refaults, max| VmCounters {
        sampled_at: at(sampled_at),
        read_by: at(sampled_at + 1),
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
    let (vm, other, late, fresh) = (sandbox(1), sandbox(2), sandbox(3), sandbox(4));
    let listing = |secs, cgroups: &[(SandboxId, u64)]| {
        Some(Listing {
            at: at(secs),
            cgroups: cgroups.iter().copied().collect(),
        })
    };
    let tags = (CgroupLimitBucket::UpTo2Gib, AgeBucket::Under5m);
    let mut tracker = GrowthTracker::default();
    let sweep = |tracker: &mut GrowthTracker,
                 listing: Option<Listing>,
                 resident: &[SandboxId],
                 sampled: Vec<(SandboxId, VmCounters)>| {
        let resident: HashSet<_> = resident.iter().copied().collect();
        let listed = listing.as_ref().map(|listing| listing.cgroups.len());
        let growth = tracker.record(
            listing,
            sampled
                .into_iter()
                .map(|(id, counters)| (id, counters, tags.0, tags.1))
                .collect(),
        );
        let max_events = vms_with_max_events(&resident, listed, &growth);
        let growth: Vec<_> = growth.into_iter().map(|(growth, ..)| growth).collect();
        (growth, max_events)
    };

    // The first sweep has no earlier listing, so every sample is a baseline:
    // its counters may predate the sandbox's registration.
    assert_eq!(
        sweep(
            &mut tracker,
            listing(0, &[(vm, 9), (other, 3)]),
            &[vm, other],
            vec![(vm, counters(1, 9, 100, 2))]
        ),
        (vec![], None)
    );
    // Same cgroup: growth since its previous sample. `other` was listed at
    // the previous sweep, so its first sample is a baseline. `late` was not,
    // so it counts from zero since that listing began, to the end of its read.
    assert_eq!(
        sweep(
            &mut tracker,
            listing(30, &[(vm, 9), (other, 3), (late, 5)]),
            &[vm, other, late],
            vec![
                (vm, counters(31, 9, 160, 5)),
                (other, counters(32, 3, 1, 0)),
                (late, counters(33, 5, 40, 4)),
            ]
        ),
        (
            vec![growth(30, Some(60), Some(3)), growth(34, Some(40), Some(4))],
            Some(2)
        )
    );
    // Recreated (new identity): counts from zero since the previous sample
    // began, when the cgroup it replaced still existed. A counter that went
    // backwards in the same cgroup is unknown.
    assert_eq!(
        sweep(
            &mut tracker,
            listing(60, &[(vm, 10), (other, 3), (late, 5)]),
            &[vm, other, late],
            vec![(vm, counters(61, 10, 7, 1)), (other, counters(62, 3, 0, 0))]
        ),
        (
            vec![growth(31, Some(7), Some(1)), growth(30, None, Some(0))],
            Some(1)
        )
    );
    // A VM that leaves keeps its last sample while its cgroup exists, so a
    // return with the same cgroup grows from that sample, and a return with
    // a new cgroup counts from zero since it.
    assert_eq!(tracker_departed(&tracker, &[vm]), [other, late]);
    assert_eq!(
        sweep(
            &mut tracker,
            listing(120, &[(vm, 10), (other, 11), (late, 5)]),
            &[vm, other, late],
            vec![
                (late, counters(121, 5, 46, 4)),
                (other, counters(122, 11, 8, 2))
            ]
        ),
        (
            vec![growth(88, Some(6), Some(0)), growth(61, Some(8), Some(2))],
            Some(1)
        )
    );
    // Once its cgroup is gone it is forgotten. A return with a cgroup the
    // previous listing had under another inode counts from zero since it.
    tracker.forget(&[other]);
    assert_eq!(
        sweep(
            &mut tracker,
            listing(150, &[(vm, 10), (other, 12)]),
            &[vm, other],
            vec![(other, counters(152, 12, 9, 3))]
        ),
        (vec![growth(33, Some(9), Some(3))], Some(1))
    );
    // After a failed listing, a new cgroup's first sample is a baseline.
    assert_eq!(sweep(&mut tracker, None, &[vm], vec![]), (vec![], None));
    assert_eq!(
        sweep(
            &mut tracker,
            listing(210, &[(vm, 10), (fresh, 20)]),
            &[vm, fresh],
            vec![(fresh, counters(212, 20, 5, 1))]
        ),
        (vec![], None)
    );
    // With no resident VM the gauge is a known 0 only when the listing found
    // no jailer cgroup: an empty inventory before startup recovery is not.
    assert_eq!(
        sweep(&mut tracker, listing(240, &[]), &[], vec![]),
        (vec![], Some(0))
    );
    assert_eq!(
        sweep(&mut tracker, listing(270, &[(vm, 10)]), &[], vec![]),
        (vec![], None)
    );
    assert_eq!(sweep(&mut tracker, None, &[], vec![]), (vec![], None));
}

#[test]
fn a_bound_survives_sweeps_that_list_but_do_not_sample_the_cgroup() {
    let start = Instant::now();
    let at = |secs| start + Duration::from_secs(secs);
    let counters = |sampled_at, inode, max| VmCounters {
        sampled_at: at(sampled_at),
        read_by: at(sampled_at + 1),
        identity: (1, inode),
        refault_file: None,
        local_max_events: Some(max),
        io: None,
    };
    let listing = |secs, cgroups: &[(SandboxId, u64)]| {
        Some(Listing {
            at: at(secs),
            cgroups: cgroups.iter().copied().collect(),
        })
    };
    let (vm, restored) = (sandbox(1), sandbox(2));
    let tags = (CgroupLimitBucket::UpTo2Gib, AgeBucket::Under5m);
    let record = |tracker: &mut GrowthTracker, listing, sampled: Vec<(SandboxId, VmCounters)>| {
        let growth = tracker.record(
            listing,
            sampled
                .into_iter()
                .map(|(id, counters)| (id, counters, tags.0, tags.1))
                .collect(),
        );
        growth
            .into_iter()
            .map(|(growth, ..)| (growth.elapsed.as_secs(), growth.local_max_events))
            .collect::<Vec<_>>()
    };
    let mut tracker = GrowthTracker::default();
    assert_eq!(
        record(
            &mut tracker,
            listing(0, &[(vm, 9)]),
            vec![(vm, counters(1, 9, 2))]
        ),
        []
    );
    // `restored` appears after the first listing, is listed twice and is
    // missed by a failed listing between, and is first sampled at 91 s: it
    // still counts from zero since the listing that lacked it, so its
    // restore-time reclaim is kept.
    assert_eq!(
        record(&mut tracker, listing(30, &[(vm, 9), (restored, 4)]), vec![]),
        []
    );
    assert_eq!(record(&mut tracker, None, vec![]), []);
    assert_eq!(
        record(&mut tracker, listing(60, &[(vm, 9), (restored, 4)]), vec![]),
        []
    );
    assert_eq!(
        record(
            &mut tracker,
            listing(90, &[(vm, 9), (restored, 4)]),
            vec![(restored, counters(91, 4, 7))]
        ),
        [(92, Some(7))]
    );
    // A bound belongs to one inode: a cgroup recreated at the same name
    // before its first sample is bounded by the listing that had the old one.
    let mut tracker = GrowthTracker::default();
    record(&mut tracker, listing(0, &[]), vec![]);
    record(&mut tracker, listing(30, &[(restored, 4)]), vec![]);
    record(&mut tracker, listing(60, &[(restored, 5)]), vec![]);
    assert_eq!(
        record(
            &mut tracker,
            listing(90, &[(restored, 5)]),
            vec![(restored, counters(91, 5, 7))]
        ),
        [(62, Some(7))]
    );
}

#[test]
fn a_resident_vm_with_unchanged_local_max_is_a_known_zero() {
    let growth = |max| {
        (
            VmCgroupGrowth {
                elapsed: Duration::from_secs(30),
                refault_file: None,
                local_max_events: max,
                io_read_bytes: None,
            },
            CgroupLimitBucket::UpTo2Gib,
            AgeBucket::Under5m,
        )
    };
    let resident = HashSet::from([sandbox(1)]);
    assert_eq!(
        vms_with_max_events(&resident, Some(1), &[growth(Some(0))]),
        Some(0)
    );
    assert_eq!(
        vms_with_max_events(&resident, None, &[growth(Some(0))]),
        Some(0)
    );
    assert_eq!(
        vms_with_max_events(&resident, Some(1), &[growth(None)]),
        None
    );
}

#[test]
fn listing_names_jailer_cgroups_by_inode_and_skips_other_entries() {
    let parent = tempfile::tempdir().expect("temporary cgroup parent");
    let (vm, other) = (sandbox(1), sandbox(2));
    for name in [vm.to_string(), other.to_string(), format!("sbx-{vm}")] {
        std::fs::create_dir(parent.path().join(name)).unwrap();
    }
    std::fs::write(parent.path().join("memory.max"), "max\n").unwrap();
    let before = Instant::now();
    let listing = list_jailer_cgroups(parent.path()).expect("readable parent");
    assert!(listing.at >= before);
    assert_eq!(
        listing.cgroups,
        HashMap::from([
            (vm, identity(&parent.path().join(vm.to_string())).1),
            (other, identity(&parent.path().join(other.to_string())).1),
        ])
    );
    assert_eq!(list_jailer_cgroups(&parent.path().join("missing")), None);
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
async fn a_surviving_vm_is_unknown_then_baselined_then_grows_and_a_new_vm_counts_from_zero() {
    let parent = tempfile::tempdir().expect("temporary cgroup parent");
    let vm = sandbox(1);
    let cgroup = parent.path().join(vm.to_string());
    std::fs::create_dir(&cgroup).unwrap();
    // A VM that survived a restart, with large lifetime counters, not yet
    // re-registered by startup recovery.
    write_counters(&cgroup, 2_000_000, 40);
    let sidecars = Arc::new(Mutex::new(HashMap::new()));
    let shutdown = CancellationToken::new();
    let (sweeps, mut swept) = tokio::sync::mpsc::unbounded_channel();
    let sampler = tokio::spawn(sample(
        Arc::clone(&sidecars),
        HostReads::new(1),
        Arc::from(parent.path()),
        shutdown.clone(),
        move |max_events, growth: &[(VmCgroupGrowth, CgroupLimitBucket, AgeBucket)]| {
            let mut growth: Vec<_> = growth
                .iter()
                .map(|(growth, ..)| (growth.refault_file, growth.local_max_events))
                .collect();
            growth.sort_unstable();
            sweeps.send((max_events, growth)).unwrap();
        },
    ));
    // Each sweep reports within one interval plus its listing and sampling
    // deadlines; a missing sweep fails the test instead of hanging it.
    let mut next_sweep = async || {
        tokio::time::timeout(SAMPLE_INTERVAL + SWEEP_DEADLINE * 2, swept.recv())
            .await
            .expect("the sampler reports every sweep")
    };

    // An empty inventory with a listed jailer cgroup is unknown, not 0.
    assert_eq!(next_sweep().await, Some((None, vec![])));

    // Once re-registered, the first sample is a baseline, not the lifetime
    // counters as growth: the previous listing already had the cgroup.
    sidecars
        .lock()
        .await
        .insert(vm.to_string(), resident_info(vm));
    assert_eq!(next_sweep().await, Some((None, vec![])));

    // The next sweep counts growth since that baseline.
    write_counters(&cgroup, 2_000_090, 41);
    assert_eq!(
        next_sweep().await,
        Some((Some(1), vec![(Some(90), Some(1))]))
    );

    // A VM whose cgroup the previous sweep's listing lacked counts its whole
    // counters from zero.
    let new_vm = sandbox(2);
    let new_cgroup = parent.path().join(new_vm.to_string());
    std::fs::create_dir(&new_cgroup).unwrap();
    write_counters(&new_cgroup, 500, 3);
    sidecars
        .lock()
        .await
        .insert(new_vm.to_string(), resident_info(new_vm));
    assert_eq!(
        next_sweep().await,
        Some((Some(1), vec![(Some(0), Some(0)), (Some(500), Some(3))]))
    );
    shutdown.cancel();
    tokio::time::timeout(SAMPLE_INTERVAL, sampler)
        .await
        .expect("the sampler stops on shutdown")
        .unwrap();
}
