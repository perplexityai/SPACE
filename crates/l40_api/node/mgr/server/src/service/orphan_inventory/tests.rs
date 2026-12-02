use super::*;

fn roots(dir: &Path) -> [PathBuf; 6] {
    let roots = ["netns", "cgroup", "run", "cache", "proc", "gateway"].map(|name| dir.join(name));
    for root in &roots {
        std::fs::create_dir(root).unwrap();
    }
    roots
}

#[test]
fn paged_walk_is_complete_bounded_and_never_claims_failed_evidence_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let roots = roots(dir.path());
    let namespaces = roots.first().unwrap();
    let expected: HashSet<_> = (0..600).map(|n| format!("sns-{n:06}")).collect();
    for name in &expected {
        std::fs::write(namespaces.join(name), []).unwrap();
    }
    let cache = roots.get(3).unwrap();
    for shared in ["shared", ".fork-copy-staging", "templates"] {
        std::fs::create_dir(cache.join(shared)).unwrap();
    }
    let orphan = SandboxId::new().to_string();
    std::fs::create_dir(cache.join(&orphan)).unwrap();
    let expected_runs: HashSet<_> = [2, 5]
        .map(|index| {
            let path = roots.get(index).unwrap().join(&orphan);
            std::fs::create_dir(&path).unwrap();
            path.display().to_string()
        })
        .into_iter()
        .collect();
    let registry = OrphanInventory::default();
    let mut token = String::new();
    let mut seen = HashSet::new();
    let mut seen_cache = Vec::new();
    let mut seen_runs = HashSet::new();
    let mut pages = 0;
    loop {
        let page = registry
            .page_with(
                ListOrphanCandidatesRequest { page_token: token },
                &[],
                &roots,
                || Ok(NftInventory::Enumerated(vec![])),
            )
            .unwrap();
        assert!(
            page.orphaned_namespaces.len()
                + page.orphaned_cache_dirs.len()
                + page.orphaned_run_dirs.len()
                <= PAGE_ENTRIES
        );
        assert!(page.scan_started_at_unix_ms > 0);
        seen.extend(page.orphaned_namespaces);
        seen_cache.extend(page.orphaned_cache_dirs);
        seen_runs.extend(page.orphaned_run_dirs);
        pages += 1;
        token = page.next_page_token;
        if token.is_empty() {
            assert!(page.complete);
            let coverage = page.orphan_inventory_coverage.unwrap();
            assert_eq!(coverage.gateway_run_dirs(), OrphanResourceState::Enumerated);
            assert_eq!(
                coverage.root_forward_chain(),
                OrphanResourceState::Enumerated
            );
            break;
        }
        assert!(!page.complete);
        assert!(page.orphan_inventory_coverage.is_none());
    }
    assert!(pages > 1);
    assert_eq!(seen, expected);
    assert_eq!(seen_cache, [cache.join(orphan).display().to_string()]);
    assert_eq!(seen_runs, expected_runs);
    assert!(registry.scans.lock().unwrap().is_empty());

    let mut missing_roots = roots.clone();
    *missing_roots.first_mut().unwrap() = dir.path().join("missing-netns");
    let page = registry
        .page_with(
            ListOrphanCandidatesRequest {
                page_token: String::new(),
            },
            &[],
            &missing_roots,
            || Ok(NftInventory::Enumerated(vec![])),
        )
        .unwrap();
    assert!(!page.complete);
    assert!(page.next_page_token.is_empty());
    assert!(!page.warnings.is_empty());
    assert_eq!(page.orphaned_cache_dirs.len(), 1);
}

#[test]
fn cursor_limits_expiry_and_replay_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let roots = roots(dir.path());
    for n in 0..600 {
        std::fs::write(roots.first().unwrap().join(format!("sns-{n}")), []).unwrap();
    }
    let registry = OrphanInventory::default();
    let read = |token: String| {
        registry.page_with(
            ListOrphanCandidatesRequest { page_token: token },
            &[],
            &roots,
            || Ok(NftInventory::Enumerated(vec![])),
        )
    };
    let first = read(String::new()).unwrap();
    let second = read(first.next_page_token.clone()).unwrap();
    assert_eq!(
        read(first.next_page_token).unwrap_err().code(),
        tonic::Code::Aborted
    );
    for _ in 1..MAX_SCANS {
        read(String::new()).unwrap();
    }
    // Force the abandoned continuation to be the LRU without wall-clock waits.
    let id: Uuid = second
        .next_page_token
        .split_once(':')
        .unwrap()
        .0
        .parse()
        .unwrap();
    registry.scans.lock().unwrap().get_mut(&id).unwrap().touched =
        Instant::now() - Duration::from_secs(1);
    let replacement = read(String::new()).unwrap();
    assert!(!replacement.next_page_token.is_empty());
    assert_eq!(registry.scans.lock().unwrap().len(), MAX_SCANS);
    assert_eq!(
        read(second.next_page_token).unwrap_err().code(),
        tonic::Code::Aborted
    );
    for scan in registry.scans.lock().unwrap().values_mut() {
        scan.touched = Instant::now() - CURSOR_IDLE_TTL;
    }
    assert_eq!(
        read(replacement.next_page_token).unwrap_err().code(),
        tonic::Code::Aborted
    );
    assert!(registry.scans.lock().unwrap().is_empty());
}

#[test]
fn process_evidence_preserves_tracked_ancestry_and_unreadable_is_not_absence() {
    let dir = tempfile::tempdir().unwrap();
    let roots = roots(dir.path());
    let processes = roots.get(4).unwrap();
    let tracked = SandboxId::new().to_string();
    let orphan = SandboxId::new().to_string();
    for (pid, cgroup) in [
        (101, format!("0::/space/sbx-{tracked}/child\n").into_bytes()),
        (102, format!("0::/space/{orphan}\n").into_bytes()),
        (103, vec![255]),
    ] {
        let process = processes.join(pid.to_string());
        std::fs::create_dir(&process).unwrap();
        std::fs::write(process.join("comm"), "firecracker\n").unwrap();
        std::fs::write(process.join("cgroup"), cgroup).unwrap();
    }
    // execveat on older kernels can leave a numeric comm. The executable
    // identity still identifies the VMM; cgroup ancestry protects live leases.
    #[cfg(unix)]
    for (pid, owner) in [(104, &orphan), (105, &tracked)] {
        let process = processes.join(pid.to_string());
        std::fs::create_dir(&process).unwrap();
        std::fs::write(process.join("comm"), "7\n").unwrap();
        std::os::unix::fs::symlink("/runtime/bin/cloud-hypervisor", process.join("exe")).unwrap();
        std::fs::write(
            process.join("cgroup"),
            format!("0::/space/sbx-{owner}/vm\n"),
        )
        .unwrap();
    }
    let evidence = Evidence {
        sandboxes: HashSet::from([tracked]),
        slots: HashSet::new(),
        pids: HashSet::new(),
    };
    let page = Scan::new().page(&evidence, &roots, || Ok(NftInventory::Enumerated(vec![])));
    let mut expected = vec![format!("102:{orphan}")];
    #[cfg(unix)]
    expected.push(format!("104:{orphan}"));
    let mut found = page.orphaned_processes;
    found.sort();
    assert_eq!(found, expected);
    assert!(!page.complete);
    assert!(page.next_page_token.is_empty());
    assert!(!page.warnings.is_empty());
}

#[test]
fn diagnostic_starts_never_displace_normal_cursors() {
    let dir = tempfile::tempdir().unwrap();
    let roots = roots(dir.path());
    for n in 0..900 {
        std::fs::write(roots[0].join(format!("sns-{n}")), []).unwrap();
    }
    let registry = OrphanInventory::default();
    let read = |token: String| {
        registry.page_with(
            ListOrphanCandidatesRequest { page_token: token },
            &[],
            &roots,
            || Ok(NftInventory::Enumerated(vec![])),
        )
    };
    let normal = read(String::new()).unwrap().next_page_token;
    let diagnostic = read("diagnostic-start-v1".into()).unwrap().next_page_token;
    for _ in 2..MAX_SCANS {
        read(String::new()).unwrap();
    }
    assert_eq!(
        read("diagnostic-start-v1".into()).unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    read(String::new()).unwrap();
    assert_eq!(read(diagnostic).unwrap_err().code(), tonic::Code::Aborted);
    read(normal).unwrap();
}

#[test]
fn gateway_absence_is_distinct_from_enumerated_and_other_root_failures() {
    for case in [
        "empty",
        "absent",
        "parent_missing",
        "dangling",
        "not_directory",
        "parent_file",
        "cache_missing",
        "proc_missing",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut roots = roots(dir.path());
        let expected = match case {
            "empty" => Some(OrphanResourceState::Enumerated),
            "absent" => {
                std::fs::remove_dir(&roots[5]).unwrap();
                Some(OrphanResourceState::Absent)
            }
            "parent_missing" => {
                roots[5] = dir.path().join("missing/gateway");
                None
            }
            "dangling" => {
                std::fs::remove_dir(&roots[5]).unwrap();
                std::os::unix::fs::symlink(dir.path().join("missing"), &roots[5]).unwrap();
                None
            }
            "not_directory" => {
                std::fs::remove_dir(&roots[5]).unwrap();
                std::fs::write(&roots[5], []).unwrap();
                None
            }
            "parent_file" => {
                let file = dir.path().join("file");
                std::fs::write(&file, []).unwrap();
                roots[5] = file.join("gateway");
                None
            }
            "cache_missing" | "proc_missing" => {
                std::fs::remove_dir(&roots[if case == "cache_missing" { 3 } else { 4 }]).unwrap();
                None
            }
            _ => unreachable!(),
        };
        // Force a continuation after the gateway source, proving retained state.
        for n in 0..300 {
            std::fs::write(
                roots[if case == "cache_missing" { 4 } else { 3 }].join(format!("entry-{n}")),
                [],
            )
            .unwrap();
        }
        let registry = OrphanInventory::default();
        let mut token = String::new();
        let mut warnings = Vec::new();
        loop {
            let page = registry
                .page_with(
                    ListOrphanCandidatesRequest { page_token: token },
                    &[],
                    &roots,
                    || Ok(NftInventory::Absent),
                )
                .unwrap();
            warnings.extend(page.warnings);
            token = page.next_page_token;
            if !token.is_empty() {
                assert!(!page.complete);
                assert!(page.orphan_inventory_coverage.is_none());
                continue;
            }
            assert_eq!(page.complete, expected.is_some(), "{case}");
            if let Some(expected) = expected {
                let coverage = page.orphan_inventory_coverage.unwrap();
                assert_eq!(coverage.gateway_run_dirs(), expected, "{case}");
                assert_eq!(coverage.root_forward_chain(), OrphanResourceState::Absent);
            } else {
                assert!(page.orphan_inventory_coverage.is_none(), "{case}");
                assert!(!warnings.is_empty(), "{case}");
            }
            break;
        }
    }
}

#[test]
fn gateway_absence_requires_raw_enoent_and_readable_parent_before_leaf_check() {
    for (open, parent, leaf, absent) in [
        (libc::ENOENT, None, Some(libc::ENOENT), true),
        (libc::ENOENT, None, None, false), // Existing leaf, including symlinks.
        (libc::ENOENT, Some(libc::ENOENT), Some(libc::ENOENT), false),
        (libc::ENOENT, Some(libc::EACCES), Some(libc::ENOENT), false),
        (libc::ENOENT, Some(libc::EPERM), Some(libc::ENOENT), false),
        (libc::ENOENT, Some(libc::ENOTDIR), Some(libc::ENOENT), false),
        (libc::ENOENT, None, Some(libc::EACCES), false),
        (libc::ENOENT, None, Some(libc::EPERM), false),
        (libc::ENOENT, None, Some(libc::ENOTDIR), false),
        (libc::ENOENT, None, Some(libc::EIO), false),
        (libc::EACCES, None, Some(libc::ENOENT), false),
        (libc::EPERM, None, Some(libc::ENOENT), false),
        (libc::ENOTDIR, None, Some(libc::ENOENT), false),
        (libc::EIO, None, Some(libc::ENOENT), false),
    ] {
        let result = |errno: Option<i32>| {
            errno.map_or(Ok(()), |errno| Err(io::Error::from_raw_os_error(errno)))
        };
        assert_eq!(
            gateway_absent(
                Path::new("/parent/gateway"),
                &io::Error::from_raw_os_error(open),
                |_| {
                    assert_eq!(open, libc::ENOENT);
                    result(parent)
                },
                |_| {
                    assert!(parent.is_none());
                    result(leaf)
                }
            ),
            absent
        );
    }
    assert!(!gateway_absent(
        Path::new("/parent/gateway"),
        &io::ErrorKind::NotFound.into(),
        |_| panic!("not raw ENOENT"),
        |_| panic!("not raw ENOENT")
    ));
}

const NFT_META: &str = r#"{"metainfo":{"version":"1.1.0","release_name":"Commodore Bullmoose","json_schema_version":1}}"#;
const NFT_CHAIN: &str = r#"{"chain":{"family":"inet","table":"space","name":"forward","handle":2,"type":"filter","hook":"forward","prio":0,"policy":"accept"}}"#;
/// A netdev base chain bound to the devices `DEVS` stands for.
const NFT_NETDEV_CHAIN: &str = r#"{"chain":{"family":"netdev","table":"filter","name":"ingress","handle":3,"type":"filter","hook":"ingress","prio":0,"policy":"accept","dev":DEVS}}"#;

#[test]
fn nft_chain_listing_requires_valid_records_and_exact_identity() {
    for (records, expected) in [
        (String::new(), Some(false)),
        (NFT_META.into(), Some(false)),
        (
            format!(
                r#"{NFT_META},{{"table":{{"family":"inet","name":"space","handle":1}}}},{NFT_CHAIN}"#
            ),
            Some(true),
        ),
        (NFT_CHAIN.replace("forward", "forward-other"), Some(false)),
        (NFT_CHAIN.replace("space", "space-other"), Some(false)),
        (NFT_CHAIN.replace("inet", "ip"), Some(false)),
        (
            format!(
                "{},{NFT_CHAIN}",
                NFT_NETDEV_CHAIN.replace("DEVS", r#""eth0""#)
            ),
            Some(true),
        ),
        (
            format!(
                "{},{NFT_CHAIN}",
                NFT_NETDEV_CHAIN.replace("DEVS", r#"["eth0","eth1"]"#)
            ),
            Some(true),
        ),
        (NFT_NETDEV_CHAIN.replace("DEVS", "[]"), None),
        (NFT_NETDEV_CHAIN.replace("DEVS", r#"["eth0",1]"#), None),
        (format!("{NFT_CHAIN},{{\"unknown\":{{}}}}"), None),
        (
            r#"{"chain":{"family":"inet","name":"forward"}}"#.into(),
            None,
        ),
        (
            r#"{"chain":{"family":"inet","table":"space","name":null}}"#.into(),
            None,
        ),
        (r#"{"table":{}}"#.into(), None),
        (r#"{"metainfo":{}}"#.into(), None),
        (NFT_CHAIN.replace("\"prio\":0", "\"prio\":\"bad\""), None),
        (r#"{"rule":{}}"#.into(), None),
        (r#"{"chain":{},"table":{}}"#.into(), None),
        ("null".into(), None),
    ] {
        let json = format!(r#"{{"nftables":[{records}]}}"#);
        assert_eq!(has_forward_chain(json.as_bytes()).ok(), expected, "{json}");
    }
    for json in [
        "",
        "{}",
        "[]",
        r#"{"nftables":null}"#,
        r#"{"nftables":{}}"#,
        r#"{"nftables":[],"error":1}"#,
        r#"{"nftables":["#,
        r#"{"nftables":[]} trailing"#,
    ] {
        assert!(has_forward_chain(json.as_bytes()).is_err(), "{json}");
    }
}

#[test]
fn nft_commands_fail_closed_and_warnings_never_certify_absence() {
    use std::os::unix::process::ExitStatusExt;
    let output = |status, stdout: &str, stderr: &str| std::process::Output {
        status: std::process::ExitStatus::from_raw(status),
        stdout: stdout.as_bytes().to_vec(),
        stderr: stderr.as_bytes().to_vec(),
    };
    for target in [false, true] {
        for failure in 0..10 {
            let mut calls = 0;
            let result = nft_candidates_with(|args, budget| {
                assert!(budget <= crate::host_command::PROBE_BUDGET);
                calls += 1;
                if calls == 1 {
                    assert_eq!(args, ["-j", "list", "chains"]);
                    if target {
                        return Ok(output(0, &format!(r#"{{"nftables":[{NFT_CHAIN}]}}"#), ""));
                    }
                } else {
                    assert_eq!(args, ["list", "chain", "inet", "space", "forward"]);
                }
                match failure {
                    0 => Err(io::Error::from_raw_os_error(libc::ENOENT)),
                    1 => Err(io::Error::from_raw_os_error(libc::EACCES)),
                    2 => Err(io::Error::from_raw_os_error(libc::EPERM)),
                    3 => Err(io::ErrorKind::TimedOut.into()),
                    4 => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "host command output limit exceeded",
                    )),
                    5 => Err(io::ErrorKind::Other.into()),
                    6 => Ok(output(256, "partial", "No such file or directory")),
                    7 => Ok(output(9, "partial", "")),
                    8 => Ok(output(0, "", "")),
                    9 => Ok(output(0, r#"{"nftables":[]}"#, "permission denied")),
                    _ => unreachable!(),
                }
            });
            assert!(result.is_err(), "target={target} failure={failure}");
            let dir = tempfile::tempdir().unwrap();
            let page =
                Scan::new().page(&Evidence::from_records(&[]), &roots(dir.path()), || result);
            assert!(!page.complete);
            assert!(page.orphan_inventory_coverage.is_none());
            assert!(
                page.warnings
                    .iter()
                    .any(|warning| warning.starts_with("Nft:"))
            );
        }
    }
    let absent = nft_candidates_with(|args, _| {
        assert_eq!(args, ["-j", "list", "chains"]);
        Ok(output(0, &format!(r#"{{"nftables":[{NFT_META}]}}"#), ""))
    })
    .unwrap();
    assert_eq!(absent, NftInventory::Absent);
    let present = nft_candidates_with(|args, _| {
        Ok(if args[0] == "-j" {
            output(0, &format!(r#"{{"nftables":[{NFT_CHAIN}]}}"#), "")
        } else {
            output(
                0,
                "table inet space { chain forward { iifname \"sveth-123abc\" accept } }",
                "",
            )
        })
    })
    .unwrap();
    assert_eq!(
        present,
        NftInventory::Enumerated(vec!["sveth-123abc".into()])
    );
}

#[test]
fn iterator_failures_remain_incomplete_after_continuation() {
    for source in [
        Source::Namespaces,
        Source::Cgroups,
        Source::RunDirs,
        Source::GatewayRunDirs,
        Source::CacheDirs,
        Source::Processes,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let roots = roots(dir.path());
        let evidence = Evidence::from_records(&[]);
        let mut scan = Scan {
            source,
            ..Scan::new()
        };
        let mut page = ListOrphanCandidatesResponse::default();
        scan.walk_entry(
            Some(Err(io::Error::from_raw_os_error(libc::EIO))),
            &evidence,
            &mut page,
        );
        assert_eq!(page.warnings.len(), 1);
        let terminal = scan.page(&evidence, &roots, || Ok(NftInventory::Absent));
        assert_eq!(scan.source, Source::Done);
        assert!(!terminal.complete);
        assert!(terminal.orphan_inventory_coverage.is_none());
    }
}

/// Every page of the walk `token` starts or continues, through its last.
fn walk(
    registry: &OrphanInventory,
    roots: &[PathBuf; 6],
    nft: &[&str],
    mut token: String,
) -> Vec<ListOrphanCandidatesResponse> {
    let mut pages = Vec::new();
    loop {
        let page = registry
            .page_with(
                ListOrphanCandidatesRequest { page_token: token },
                &[],
                roots,
                || {
                    Ok(NftInventory::Enumerated(
                        nft.iter().map(|n| n.to_string()).collect(),
                    ))
                },
            )
            .unwrap();
        token = page.next_page_token.clone();
        pages.push(page);
        if token.is_empty() {
            return pages;
        }
    }
}

/// Catches counting cgroups, run or cache directories, or leaving out a
/// process, a namespace or an nft rule, or counting one in another's place.
#[test]
fn only_orphans_that_can_carry_traffic_are_counted() {
    let dir = tempfile::tempdir().unwrap();
    let roots = roots(dir.path());
    let [netns, cgroup, run, cache, proc, gateway] = &roots;
    std::fs::write(netns.join("sns-000001"), []).unwrap();
    let orphan = SandboxId::new().to_string();
    std::fs::create_dir(cgroup.join(format!("sbx-{orphan}"))).unwrap();
    for root in [run, cache, gateway] {
        std::fs::create_dir(root.join(&orphan)).unwrap();
    }
    // Two processes, so counting another kind in place of one is seen.
    for pid in ["201", "202"] {
        let process = proc.join(pid);
        std::fs::create_dir(&process).unwrap();
        std::fs::write(process.join("comm"), "firecracker\n").unwrap();
        let cgroup = format!("0::/space/sbx-{orphan}/vm\n");
        std::fs::write(process.join("cgroup"), cgroup).unwrap();
    }
    let registry = OrphanInventory::default();

    let pages = walk(&registry, &roots, &["sveth-gone01"], String::new());

    let last = pages.last().unwrap();
    assert!(last.complete, "{:?}", last.warnings);
    let found = |kind: fn(&ListOrphanCandidatesResponse) -> usize| -> usize {
        pages.iter().map(kind).sum()
    };
    assert_eq!(found(|page| page.orphaned_cgroups.len()), 1);
    assert_eq!(found(|page| page.orphaned_run_dirs.len()), 2);
    assert_eq!(found(|page| page.orphaned_cache_dirs.len()), 1);
    assert_eq!(found(|page| page.orphaned_nft_rules.len()), 1);
    assert_eq!(
        registry.last_count(),
        Some(OrphanCount {
            count: 4,
            scan_started_at_unix_ms: last.scan_started_at_unix_ms,
        })
    );
}

/// Catches a count kept from a walk that failed or hasn't finished, and an
/// earlier-started walk that finishes later replacing a later one's.
#[test]
fn only_a_later_started_complete_walk_replaces_the_count() {
    let dir = tempfile::tempdir().unwrap();
    let roots = roots(dir.path());
    std::fs::write(roots[0].join("sns-000001"), []).unwrap();
    let registry = OrphanInventory::default();
    assert_eq!(registry.last_count(), None);
    let pages = walk(&registry, &roots, &[], String::new());
    let kept = registry.last_count();
    assert_eq!(
        kept,
        Some(OrphanCount {
            count: 1,
            scan_started_at_unix_ms: pages[0].scan_started_at_unix_ms,
        })
    );

    for n in 2..=600 {
        std::fs::write(roots[0].join(format!("sns-{n:06}")), []).unwrap();
    }
    // The namespaces are walked first, so a failure later in the walk has
    // already counted them.
    let mut failing = roots.clone();
    failing[4] = dir.path().join("missing-proc");
    let failed = walk(&registry, &failing, &[], String::new());
    assert!(!failed.last().unwrap().complete);
    let first = registry
        .page_with(
            ListOrphanCandidatesRequest {
                page_token: String::new(),
            },
            &[],
            &roots,
            || Ok(NftInventory::Enumerated(vec![])),
        )
        .unwrap();
    assert!(!first.orphaned_namespaces.is_empty());
    assert_eq!(registry.last_count(), kept);

    // The unfinished walk started first; another starts and completes.
    let earlier: Uuid = first
        .next_page_token
        .split_once(':')
        .unwrap()
        .0
        .parse()
        .unwrap();
    // Both clocks, so the two counts differ even when both walks began in
    // the same millisecond.
    if let Some(scan) = registry.scans.lock().unwrap().get_mut(&earlier) {
        scan.started -= Duration::from_millis(1);
        scan.started_at -= 1;
    }
    let later = walk(&registry, &roots, &[], String::new());
    let replaced = registry.last_count();
    assert_eq!(
        replaced,
        Some(OrphanCount {
            count: 600,
            scan_started_at_unix_ms: later[0].scan_started_at_unix_ms,
        })
    );
    assert!(
        walk(&registry, &roots, &[], first.next_page_token)
            .last()
            .unwrap()
            .complete
    );
    assert_eq!(registry.last_count(), replaced);
}
