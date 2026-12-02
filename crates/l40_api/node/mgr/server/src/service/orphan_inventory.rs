//! Read-only, bounded walks. Cursors retain directory iterators, not a growing
//! materialized inventory. Results are candidates, never deletion authority.

use std::collections::{HashMap, HashSet};
use std::fs::ReadDir;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use pplx_space_sandbox_model::SandboxId;
use tonic::Status;
use uuid::Uuid;

use super::{CACHE_DIR, RUN_DIR};
use crate::proto::{
    ListOrphanCandidatesRequest, ListOrphanCandidatesResponse, OrphanInventoryCoverage,
    OrphanResourceState,
};
use crate::slot_pool::SlotRecord;

const PAGE_ENTRIES: usize = 256;
const PAGE_BUDGET: Duration = Duration::from_secs(2);
const CURSOR_IDLE_TTL: Duration = Duration::from_secs(600);
const MAX_SCANS: usize = 4;
const MAX_WARNINGS: usize = 8;

#[derive(Clone, Default)]
pub(super) struct OrphanInventory {
    scans: Arc<Mutex<HashMap<Uuid, Scan>>>,
    // Apart from `scans`, whose lock refuses when busy rather than wait.
    last: Arc<Mutex<Option<(Instant, OrphanCount)>>>,
}

/// How many entries that can carry traffic the latest-started complete scan
/// found: untracked runtime processes, unknown `sns-` namespaces and root
/// forward chain rules for missing links. One orphaned sandbox can leave
/// several. Cgroups, run and cache directories carry no traffic, so they
/// don't count. Information only, never proof.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OrphanCount {
    pub(crate) count: u64,
    /// When that scan started, on this node's clock: every entry it counted
    /// existed then or later.
    pub(crate) scan_started_at_unix_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    Namespaces,
    Cgroups,
    RunDirs,
    GatewayRunDirs,
    CacheDirs,
    Processes,
    Nft,
    Done,
}

impl Source {
    fn next(self) -> Self {
        match self {
            Self::Namespaces => Self::Cgroups,
            Self::Cgroups => Self::RunDirs,
            Self::RunDirs => Self::GatewayRunDirs,
            Self::GatewayRunDirs => Self::CacheDirs,
            Self::CacheDirs => Self::Processes,
            Self::Processes => Self::Nft,
            Self::Nft | Self::Done => Self::Done,
        }
    }

    fn root(self) -> Option<usize> {
        match self {
            Self::Namespaces => Some(0),
            Self::Cgroups => Some(1),
            Self::RunDirs => Some(2),
            Self::CacheDirs => Some(3),
            Self::Processes => Some(4),
            Self::GatewayRunDirs => Some(5),
            Self::Nft | Self::Done => None,
        }
    }
}

struct Scan {
    diagnostic: bool,
    sequence: u64,
    touched: Instant,
    started: Instant,
    started_at: i64,
    failed: bool,
    traffic: u64,
    coverage: OrphanInventoryCoverage,
    source: Source,
    entries: Option<ReadDir>,
    nft: Option<std::vec::IntoIter<String>>,
}

impl Scan {
    fn new() -> Self {
        Self {
            diagnostic: false,
            sequence: 0,
            touched: Instant::now(),
            started: Instant::now(),
            started_at: jiff::Timestamp::now().as_millisecond(),
            failed: false,
            traffic: 0,
            coverage: OrphanInventoryCoverage::default(),
            source: Source::Namespaces,
            entries: None,
            nft: None,
        }
    }

    fn warning(&mut self, page: &mut ListOrphanCandidatesResponse, error: impl std::fmt::Display) {
        self.failed = true;
        if page.warnings.len() < MAX_WARNINGS {
            page.warnings.push(format!("{:?}: {error}", self.source));
        }
    }

    fn advance(&mut self) {
        self.entries = None;
        self.source = self.source.next();
    }

    fn walk_entry(
        &mut self,
        entry: Option<io::Result<std::fs::DirEntry>>,
        evidence: &Evidence,
        page: &mut ListOrphanCandidatesResponse,
    ) {
        match entry {
            Some(Ok(entry)) => {
                if let Err(error) = inspect_entry(self.source, entry, evidence, page) {
                    self.warning(page, error);
                }
            }
            Some(Err(error)) => {
                self.warning(page, error);
                self.advance();
            }
            None => {
                if self.source == Source::GatewayRunDirs {
                    self.coverage.gateway_run_dirs = OrphanResourceState::Enumerated.into();
                }
                self.advance();
            }
        }
    }

    fn page(
        &mut self,
        evidence: &Evidence,
        roots: &[PathBuf; 6],
        nft: impl FnOnce() -> Result<NftInventory, Status>,
    ) -> ListOrphanCandidatesResponse {
        let started = Instant::now();
        let mut page = ListOrphanCandidatesResponse {
            scan_started_at_unix_ms: self.started_at,
            observed_at_unix_ms: jiff::Timestamp::now().as_millisecond(),
            ..Default::default()
        };
        let mut nft = Some(nft);
        for _ in 0..PAGE_ENTRIES {
            if started.elapsed() >= PAGE_BUDGET || self.source == Source::Done {
                break;
            }
            if let Some(root) = self.source.root().and_then(|index| roots.get(index)) {
                if self.entries.is_none() {
                    match std::fs::read_dir(root) {
                        Ok(entries) => self.entries = Some(entries),
                        Err(error) => {
                            if self.source == Source::GatewayRunDirs
                                && gateway_absent(
                                    root,
                                    &error,
                                    |parent| std::fs::read_dir(parent).map(drop),
                                    |leaf| std::fs::symlink_metadata(leaf).map(drop),
                                )
                            {
                                self.coverage.gateway_run_dirs = OrphanResourceState::Absent.into();
                            } else {
                                self.warning(&mut page, error);
                            }
                            self.advance();
                            continue;
                        }
                    }
                }
                let entry = self.entries.as_mut().and_then(Iterator::next);
                self.walk_entry(entry, evidence, &mut page);
            } else if self.source == Source::Nft {
                if self.nft.is_none() {
                    match nft.take().expect("nft source initialized once per page")() {
                        Ok(inventory) => {
                            let names = match inventory {
                                NftInventory::Absent => {
                                    self.coverage.root_forward_chain =
                                        OrphanResourceState::Absent.into();
                                    Vec::new()
                                }
                                NftInventory::Enumerated(names) => {
                                    self.coverage.root_forward_chain =
                                        OrphanResourceState::Enumerated.into();
                                    names
                                }
                            };
                            self.nft = Some(names.into_iter());
                            // Listing itself can consume the page's time budget.
                            continue;
                        }
                        Err(error) => {
                            self.warning(&mut page, error);
                            self.advance();
                            continue;
                        }
                    }
                }
                match self.nft.as_mut().and_then(Iterator::next) {
                    Some(name) => match crate::net::try_link_exists_in(&name, None) {
                        Ok(false) => page.orphaned_nft_rules.push(name),
                        Ok(true) => {}
                        Err(error) => self.warning(&mut page, error),
                    },
                    None => self.advance(),
                }
            }
        }
        self.touched = Instant::now();
        self.sequence += 1;
        self.traffic += [
            &page.orphaned_processes,
            &page.orphaned_namespaces,
            &page.orphaned_nft_rules,
        ]
        .into_iter()
        .map(|found| found.len() as u64)
        .sum::<u64>();
        page.complete = self.source == Source::Done && !self.failed;
        if page.complete {
            page.orphan_inventory_coverage = Some(self.coverage);
        }
        page
    }
}

struct Evidence {
    sandboxes: HashSet<String>,
    slots: HashSet<String>,
    pids: HashSet<u32>,
}

impl Evidence {
    fn from_records(records: &[SlotRecord]) -> Self {
        Self {
            sandboxes: records
                .iter()
                .filter(|r| !r.info.sandbox_id.is_empty())
                .map(|r| r.info.sandbox_id.clone())
                .collect(),
            slots: records.iter().map(|r| r.info.slot_label()).collect(),
            pids: records.iter().filter_map(|r| r.info.pid).collect(),
        }
    }
}

fn inspect_entry(
    source: Source,
    entry: std::fs::DirEntry,
    evidence: &Evidence,
    page: &mut ListOrphanCandidatesResponse,
) -> io::Result<()> {
    let name = entry.file_name().to_string_lossy().into_owned();
    let path = entry.path().display().to_string();
    match source {
        Source::Namespaces => {
            if let Some(label) = name.strip_prefix("sns-")
                && !evidence.slots.contains(label)
            {
                page.orphaned_namespaces.push(name);
            }
        }
        Source::Cgroups => {
            let id = name.trim_prefix("sbx-");
            if id.parse::<SandboxId>().is_ok() && !evidence.sandboxes.contains(id) {
                page.orphaned_cgroups.push(path);
            }
        }
        Source::RunDirs | Source::GatewayRunDirs | Source::CacheDirs => {
            // Shared service/cache directories are not sandbox resources.
            if name.parse::<SandboxId>().is_ok() && !evidence.sandboxes.contains(&name) {
                match source {
                    Source::RunDirs | Source::GatewayRunDirs => page.orphaned_run_dirs.push(path),
                    Source::CacheDirs => page.orphaned_cache_dirs.push(path),
                    _ => unreachable!("directory source matched above"),
                }
            }
        }
        Source::Processes => {
            let Ok(pid) = name.parse::<u32>() else {
                return Ok(());
            };
            if evidence.pids.contains(&pid) {
                return Ok(());
            }
            let comm = match read_proc(&entry.path().join("comm")) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                other => other?,
            };
            let named_runtime = matches!(
                comm.trim(),
                "firecracker" | "cloud-hyperviso" | "space-spaced-ho" | "space-netgtw-sv"
            );
            if !named_runtime {
                // execveat may leave the descriptor number in comm. Resolve
                // the executable link without trusting the process's argv.
                let executable = match std::fs::read_link(entry.path().join("exe")) {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                    other => other?,
                };
                let name = executable.file_name().and_then(|name| name.to_str());
                if !matches!(
                    name.map(|name| name.trim_end_matches(" (deleted)")),
                    Some(
                        "firecracker"
                            | "cloud-hypervisor"
                            | "space-spaced-host-svc"
                            | "space-netgtw-svc"
                    )
                ) {
                    return Ok(());
                }
            }
            let cgroup = match read_proc(&entry.path().join("cgroup")) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                other => other?,
            };
            // Walk all ancestors, including sidecar sbx-<id> cgroups. A PID
            // missing from pidfiles can still belong to a tracked lease.
            let ids: Vec<_> = cgroup
                .lines()
                .flat_map(|line| line.trim_end_matches(" (deleted)").split('/'))
                .filter_map(|part| part.trim_prefix("sbx-").parse::<SandboxId>().ok())
                .collect();
            if !ids
                .iter()
                .any(|id| evidence.sandboxes.contains(&id.to_string()))
            {
                let id = ids
                    .first()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "unknown".into());
                page.orphaned_processes.push(format!("{pid}:{id}"));
            }
        }
        Source::Nft | Source::Done => unreachable!("not a directory source"),
    }
    Ok(())
}

fn read_proc(path: &Path) -> io::Result<String> {
    let mut text = String::new();
    std::fs::File::open(path)?
        .take(4097)
        .read_to_string(&mut text)?;
    if text.len() > 4096 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "process evidence exceeds budget",
        ));
    }
    Ok(text)
}

impl OrphanInventory {
    pub(super) fn page(
        &self,
        request: ListOrphanCandidatesRequest,
        records: &[SlotRecord],
    ) -> Result<ListOrphanCandidatesResponse, Status> {
        self.page_with(
            request,
            records,
            &[
                "/var/run/netns".into(),
                "/sys/fs/cgroup/space".into(),
                RUN_DIR.into(),
                CACHE_DIR.into(),
                "/proc".into(),
                pplx_space_host_layout::paths::NET_GATEWAY_RUN_DIR.into(),
            ],
            nft_candidates,
        )
    }

    fn page_with(
        &self,
        request: ListOrphanCandidatesRequest,
        records: &[SlotRecord],
        roots: &[PathBuf; 6],
        nft: impl FnOnce() -> Result<NftInventory, Status>,
    ) -> Result<ListOrphanCandidatesResponse, Status> {
        let mut scans = self.scans.try_lock().map_err(|_| {
            Status::resource_exhausted(
                pplx_space_node_mgr_client::proto::ORPHAN_INVENTORY_BUSY_REFUSAL,
            )
        })?;
        scans.retain(|_, scan| scan.touched.elapsed() < CURSOR_IDLE_TTL);
        let diagnostic =
            request.page_token == pplx_space_node_mgr_client::proto::DIAGNOSTIC_ORPHAN_START;
        let id = if request.page_token.is_empty() || diagnostic {
            if scans.len() >= MAX_SCANS {
                if diagnostic {
                    return Err(Status::resource_exhausted(
                        "orphan diagnostic capacity exhausted",
                    ));
                }
                // A lost response can strand its single-use cursor. Normal
                // callers reclaim diagnostics first, then the least recently
                // used normal scan as before. Its continuation fails Aborted.
                // The registry lock excludes any currently running page.
                if let Some(oldest) = scans
                    .iter()
                    .min_by_key(|(_, scan)| (!scan.diagnostic, scan.touched))
                    .map(|(id, _)| *id)
                {
                    scans.remove(&oldest);
                }
            }
            let id = Uuid::now_v7();
            scans.insert(
                id,
                Scan {
                    diagnostic,
                    ..Scan::new()
                },
            );
            id
        } else {
            let (id, sequence) = request
                .page_token
                .split_once(':')
                .ok_or_else(|| Status::invalid_argument("invalid orphan page token"))?;
            let id: Uuid = id
                .parse()
                .map_err(|_| Status::invalid_argument("invalid orphan cursor id"))?;
            let sequence: u64 = sequence
                .parse()
                .map_err(|_| Status::invalid_argument("invalid orphan page sequence"))?;
            let scan = scans.get(&id).ok_or_else(|| {
                Status::aborted("orphan cursor expired or service restarted; restart scan")
            })?;
            if sequence != scan.sequence {
                return Err(Status::aborted(
                    "orphan cursor already consumed; restart scan",
                ));
            }
            id
        };
        let scan = scans
            .get_mut(&id)
            .expect("cursor inserted or checked above");
        let mut page = scan.page(&Evidence::from_records(records), roots, nft);
        if page.complete {
            let count = OrphanCount {
                count: scan.traffic,
                scan_started_at_unix_ms: scan.started_at,
            };
            self.record(scan.started, count);
        }
        let finished = scan.source == Source::Done;
        if !finished {
            page.next_page_token = format!("{id}:{}", scan.sequence);
        }
        if finished {
            scans.remove(&id);
        }
        Ok(page)
    }

    /// Keeps `count` unless a complete scan that started later is kept:
    /// overlapping scans can finish out of order. Ordered on the monotonic
    /// clock, which the wall clock the count reports can step against.
    pub(super) fn record(&self, started: Instant, count: OrphanCount) {
        let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        if last.is_none_or(|(kept, _)| kept <= started) {
            *last = Some((started, count));
        }
    }

    /// The latest-started complete scan's count; `None`, unknown, until this
    /// process completes one.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "read only by the firewall rules sync binding, which only a test fixture provides"
        )
    )]
    pub(super) fn last_count(&self) -> Option<OrphanCount> {
        self.last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map(|(_, count)| count)
    }
}

// Check the parent first: ENOENT on a leaf alone also describes missing ancestors.
// lstat then excludes every existing symlink, including a dangling one.
fn gateway_absent(
    root: &Path,
    error: &io::Error,
    read_parent: impl FnOnce(&Path) -> io::Result<()>,
    stat_leaf: impl FnOnce(&Path) -> io::Result<()>,
) -> bool {
    error.raw_os_error() == Some(libc::ENOENT)
        && root
            .parent()
            .is_some_and(|parent| read_parent(parent).is_ok())
        && stat_leaf(root).is_err_and(|error| error.raw_os_error() == Some(libc::ENOENT))
}

#[derive(Debug, PartialEq, Eq)]
enum NftInventory {
    Absent,
    Enumerated(Vec<String>),
}

fn nft_candidates() -> Result<NftInventory, Status> {
    nft_candidates_with(|args, budget| {
        crate::host_command::output(
            crate::host_command::Command::new("nft").args(args),
            budget,
            &[],
        )
    })
}

// Both reads share the existing host-command deadline and output cap. No netns
// switch: this inventory covers only the root forward chain, not a firewall audit.
fn nft_candidates_with(
    mut run: impl FnMut(&[&str], Duration) -> io::Result<std::process::Output>,
) -> Result<NftInventory, Status> {
    let started = Instant::now();
    let mut read = |args: &[&str]| -> Result<Vec<u8>, Status> {
        let budget = crate::host_command::PROBE_BUDGET.saturating_sub(started.elapsed());
        if budget.is_zero() {
            return Err(Status::unavailable("nft inventory deadline exceeded"));
        }
        let output = run(args, budget)
            .map_err(|error| Status::unavailable(format!("nft inventory: {error}")))?;
        if !output.status.success() || !output.stderr.is_empty() {
            return Err(Status::unavailable(format!(
                "nft inventory command failed ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
                    .chars()
                    .take(512)
                    .collect::<String>()
            )));
        }
        Ok(output.stdout)
    };
    if !has_forward_chain(&read(&["-j", "list", "chains"])?)? {
        return Ok(NftInventory::Absent);
    }
    // Disappearance between reads remains incomplete; never reinterpret errors.
    let output = read(&["list", "chain", "inet", "space", "forward"])?;
    let text = std::str::from_utf8(&output)
        .map_err(|error| Status::unavailable(format!("nft inventory: {error}")))?;
    if text.trim().is_empty() {
        return Err(Status::unavailable(
            "nft inventory returned empty chain output",
        ));
    }
    Ok(NftInventory::Enumerated(
        super::validation::concrete_sveth_names(text),
    ))
}

// libnftables-json(5): list output is an nftables array of metainfo and
// ruleset objects. Validate every record, even after finding the target.
fn has_forward_chain(output: &[u8]) -> Result<bool, Status> {
    let invalid = || Status::unavailable("nft inventory malformed chain listing");
    let value: serde_json::Value = serde_json::from_slice(output).map_err(|_| invalid())?;
    let envelope = value.as_object().ok_or_else(invalid)?;
    if envelope.len() != 1 {
        return Err(invalid());
    }
    let records = envelope
        .get("nftables")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(invalid)?;
    let mut present = false;
    for record in records {
        let record = record.as_object().ok_or_else(invalid)?;
        if record.len() != 1 {
            return Err(invalid());
        }
        let (kind, body) = record.iter().next().ok_or_else(invalid)?;
        let body = body.as_object().ok_or_else(invalid)?;
        let string = |key: &str| {
            body.get(key)
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(invalid)
        };
        match kind.as_str() {
            "metainfo" => {
                string("version")?;
                string("release_name")?;
                if body
                    .get("json_schema_version")
                    .and_then(serde_json::Value::as_u64)
                    != Some(1)
                    || body.keys().any(|key| {
                        !matches!(
                            key.as_str(),
                            "version" | "release_name" | "json_schema_version"
                        )
                    })
                {
                    return Err(invalid());
                }
            }
            "table" | "chain" => {
                let family = string("family")?;
                if !matches!(family, "ip" | "ip6" | "inet" | "arp" | "bridge" | "netdev") {
                    return Err(invalid());
                }
                let name = string("name")?;
                if kind == "chain" {
                    let table = string("table")?;
                    present |= family == "inet" && table == "space" && name == "forward";
                }
                for (key, value) in body {
                    let valid = match key.as_str() {
                        "family" | "name" => value.is_string(),
                        "table" | "type" | "hook" | "policy" if kind == "chain" => {
                            value.is_string()
                        }
                        // A netdev chain bound to one device names it; one
                        // bound to more lists them.
                        "dev" if kind == "chain" => {
                            value.is_string()
                                || value.as_array().is_some_and(|devs| {
                                    !devs.is_empty()
                                        && devs.iter().all(serde_json::Value::is_string)
                                })
                        }
                        "prio" if kind == "chain" => value.is_i64(),
                        "handle" => value.is_u64(),
                        "comment" => value.is_string(),
                        "flags" if kind == "table" => {
                            let flag = |value: &serde_json::Value| {
                                matches!(value.as_str(), Some("dormant" | "owner" | "persist"))
                            };
                            flag(value)
                                || value.as_array().is_some_and(|flags| flags.iter().all(flag))
                        }
                        _ => false,
                    };
                    if !valid {
                        return Err(invalid());
                    }
                }
            }
            _ => return Err(invalid()),
        }
    }
    Ok(present)
}

#[cfg(test)]
mod tests;
