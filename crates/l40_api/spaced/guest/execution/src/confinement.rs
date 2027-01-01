//! Compile grants once in the trusted launcher, never in a forked child.
#[cfg(all(test, target_env = "musl"))]
mod tests;

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use pplx_space_guest_process::GuestUserName;
use pplx_space_policy_decision::{Action, Decision, PathPolicy, Target, valid_path};
use rustix::fs::{CWD, Mode, OFlags, ResolveFlags, openat2};
use tokio::process::Command;
use tonic::{Request, Response, Status};

use crate::{ExecutionService, Process, StartRequest};
use pplx_space_spaced_guest_protocol::proto::operations::{
    ConfinementAck, ConfinementLevel as WireLevel, ConfinementProfile,
};
use prost::Message;
use sha2::{Digest, Sha256};

/// The launcher chooses one source of authority before serving requests.
#[derive(Clone, Debug, Default)]
pub enum ConfinementMode {
    #[default]
    Disabled,
    Fixed(Confinement),
    /// Refuse process and file requests until the host installs a profile.
    HostManaged,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfinementState {
    Disabled,
    Pending,
    Active(ConfinementLevel),
}

// Service clones and identity workers share one publication point.
pub(crate) enum SandboxPolicy {
    Fixed(Arc<Ruleset>),
    Managed(Box<RwLock<Option<Applied>>>),
}

pub(crate) struct Applied {
    pending: Option<(u64, Vec<u8>, crate::MaintenanceHold)>,
    tools: Vec<SelectedTool>,
    profile: ConfinementProfile,
    ack: ConfinementAck,
    rules: Arc<Ruleset>,
    maximum: Option<ConfinementProfile>,
    anchors: Arc<[Anchor]>,
}

impl SandboxPolicy {
    pub(crate) fn rules(&self) -> Result<Arc<Ruleset>, Status> {
        match self {
            Self::Fixed(rules) => Ok(rules.clone()),
            Self::Managed(slot) => slot
                .try_read()
                .map_err(|_| Status::unavailable("profile publication in progress"))?
                .as_ref()
                .filter(|active| active.pending.is_none())
                .map(|active| active.rules.clone())
                .ok_or_else(|| Status::failed_precondition("sandbox confinement pending")),
        }
    }
}

impl From<ConfinementProfile> for Confinement {
    fn from(profile: ConfinementProfile) -> Self {
        Self {
            landlock: if profile.allow_rpc_only {
                LandlockPolicy::BestEffort
            } else {
                LandlockPolicy::Required
            },
            read_only: profile.read_only.into_iter().map(Into::into).collect(),
            read_write: profile.read_write.into_iter().map(Into::into).collect(),
            execute: profile.execute.into_iter().map(Into::into).collect(),
            execute_roots: profile.execute_roots.into_iter().map(Into::into).collect(),
        }
    }
}

impl ExecutionService {
    pub fn confinement_state(&self) -> ConfinementState {
        match self.active_rules() {
            Ok(None) => ConfinementState::Disabled,
            Ok(Some(rules)) => ConfinementState::Active(rules.level()),
            Err(_) => ConfinementState::Pending,
        }
    }

    pub(crate) fn active_rules(&self) -> Result<Option<Arc<Ruleset>>, Status> {
        self.inner
            .confinement
            .as_deref()
            .map(SandboxPolicy::rules)
            .transpose()
    }

    fn managed_slot(&self) -> Option<&RwLock<Option<Applied>>> {
        match self.inner.confinement.as_deref() {
            Some(SandboxPolicy::Managed(slot)) => Some(slot),
            _ => None,
        }
    }

    pub fn requires_confinement(&self) -> bool {
        self.managed_slot().is_some()
    }

    pub(crate) fn admit_drain(
        &self,
    ) -> Result<tokio_util::task::task_tracker::TaskTrackerToken, Status> {
        if let Some(slot) = self.managed_slot()
            && let Some((_, _, hold)) = slot
                .try_read()
                .map_err(|_| Status::unavailable("profile publication in progress"))?
                .as_ref()
                .and_then(|active| active.pending.as_ref())
        {
            return self.inner.lifecycle.admit_maintenance(hold);
        }
        self.inner.lifecycle.admit()
    }

    /// Blocking. Call under the guest configuration lock after applying access settings.
    pub fn install_confinement(
        &self,
        profile: ConfinementProfile,
        maximum: Option<ConfinementProfile>,
        generation: u64,
        service_generation: String,
    ) -> Result<(), Status> {
        let slot = self
            .managed_slot()
            .ok_or_else(|| Status::failed_precondition("host-managed confinement disabled"))?;
        if generation == 0 || service_generation.is_empty() {
            return Err(Status::invalid_argument("missing confinement generation"));
        }
        let profile_digest = profile.profile_digest(maximum.as_ref())?;
        let mut active = slot
            .write()
            .map_err(|_| Status::internal("profile publication failed"))?;
        let (rules, anchors) = if let Some(old) = active.as_mut() {
            if old.maximum != maximum
                || old.ack.service_generation != service_generation
                || generation < old.ack.generation
                || (maximum.is_none() && generation != old.ack.generation)
            {
                return Err(Status::failed_precondition(
                    "stale revision or different ceiling",
                ));
            }
            if old.pending.as_ref().is_some_and(|(revision, digest, _)| {
                generation < *revision || (generation == *revision && digest != &profile_digest)
            }) {
                return Err(Status::failed_precondition(
                    "stale or conflicting pending profile",
                ));
            }
            if old.profile == profile && old.pending.is_none() {
                old.pending = None;
                old.ack.generation = generation;
                return Ok(());
            }
            if generation == old.ack.generation || maximum.is_none() || profile.allow_rpc_only {
                return Err(Status::failed_precondition(
                    "profile replacement needs a new bounded revision",
                ));
            }
            let rules = Confinement::from(profile.clone())
                .compile_from(
                    self.inner.default_operation_user.clone(),
                    Source::Wire(&old.anchors),
                )
                .map_err(|_| Status::failed_precondition("profile exceeds pinned maximum"))?;
            let groups = self.inner.guest_cgroups.as_ref().ok_or_else(|| {
                Status::failed_precondition("live replacement requires workload tracking")
            })?;
            // A retry must not admit fresh work under the superseded revision.
            let admission = match old.pending.take() {
                Some((_, _, hold)) => hold,
                None => self.hold_for_update(uuid::Uuid::now_v7())?,
            };
            old.pending = Some((generation, profile_digest.clone(), admission));
            let removes =
                |prior: &[String], next: &[String]| prior.iter().any(|p| !next.contains(p));
            let narrowing = removes(&old.profile.read_write, &profile.read_write)
                || old
                    .profile
                    .read_only
                    .iter()
                    .any(|p| !profile.read_only.contains(p) && !profile.read_write.contains(p))
                || removes(&old.profile.execute, &profile.execute)
                || removes(&old.profile.execute_roots, &profile.execute_roots);
            // Start both drains before checking admission: a stalled reader or
            // child can itself be holding the last permit we are waiting for.
            let empty = groups.drain_workloads(narrowing).unwrap_or(false);
            self.inner.filesystem.retire_for_profile(narrowing)?;
            if self.inner.lifecycle.admitted_count() != 0
                || !self.inner.process_tasks.is_empty()
                || !empty
            {
                return Err(Status::unavailable(
                    "workloads still hold the previous profile",
                ));
            }
            (rules, old.anchors.clone())
        } else {
            let mut anchors = Vec::new();
            let user = self.inner.default_operation_user.clone();
            let source = if let Some(maximum) = maximum.clone() {
                // Only the normal subset becomes active. Resolve it against
                // pinned objects rather than reopening names from the guest.
                Confinement::from(maximum)
                    .compile_from(user.clone(), Source::Install(&mut anchors))
                    .map_err(|_| Status::failed_precondition("cannot pin confinement maximum"))?;
                Source::Wire(&anchors)
            } else {
                Source::Install(&mut anchors)
            };
            let rules = Confinement::from(profile.clone())
                .compile_from(user, source)
                .map_err(|e| {
                    Status::failed_precondition(format!("cannot install confinement: {e}"))
                })?;
            (rules, Arc::from(anchors))
        };
        let mut tools = Vec::new();
        if let Some(ceiling) = &maximum
            && profile.execute_roots.is_empty()
            && ceiling.execute_roots.is_empty()
        {
            let candidates = anchors.iter().filter(|a| {
                a.rights == EXECUTE
                    && a.target == Target::Exact
                    && !profile.execute.iter().any(|p| Path::new(p) == a.path)
            });
            if candidates.clone().take(17).count() <= 16 {
                for tool in candidates {
                    if let Ok(Some(qualified)) = SelectedTool::compile(
                        tool,
                        &profile,
                        &profile_digest,
                        &self.inner.default_operation_user,
                        &anchors,
                    ) {
                        tools.push(qualified);
                    }
                }
            }
        }
        let level = match rules.level() {
            ConfinementLevel::Landlock => WireLevel::Landlock,
            ConfinementLevel::RpcOnly => WireLevel::RpcOnly,
        };
        *active = Some(Applied {
            pending: None,
            maximum,
            profile: profile.clone(),
            anchors,
            ack: ConfinementAck {
                qualified_launches: tools
                    .iter()
                    .map(|tool| (tool.program.clone(), tool.digest.to_vec()))
                    .collect(),
                profile_digest: profile_digest.clone(),
                generation,
                service_generation: self
                    .inner
                    .dispatch_daemon
                    .get_or_init(|| service_generation)
                    .clone(),
                level: level as i32,
            },
            tools,
            rules,
        });
        Ok(())
    }

    pub fn confinement_ack(&self) -> Result<Option<ConfinementAck>, Status> {
        let Some(slot) = self.managed_slot() else {
            return Ok(None);
        };
        Ok(slot
            .try_read()
            .map_err(|_| Status::unavailable("profile publication in progress"))?
            .as_ref()
            .filter(|active| active.pending.is_none())
            .map(|active| active.ack.clone()))
    }

    /// Resolve native and wire limits in the same Start admission path.
    /// Neither source may override a restriction supplied by the other.
    pub(crate) fn launch_limits(
        &self,
        request: &mut Request<StartRequest>,
    ) -> Result<Option<LaunchPolicy>, Status> {
        let native = request
            .extensions_mut()
            .remove::<LaunchLimits>()
            .map(LaunchPolicy::Prepared);
        let Some(policy) = request.get_mut().confinement.take() else {
            return Ok(native);
        };
        let ack = self
            .confinement_ack()?
            .ok_or_else(|| Status::failed_precondition("no applied sandbox profile"))?;
        if policy.expected.as_ref() != Some(&ack) {
            return Err(Status::failed_precondition("sandbox confinement changed"));
        }
        if let Some(dispatch) = policy.dispatch {
            let Some(pplx_space_spaced_guest_protocol::proto::operations::dispatch_start::Target::Binding(dispatch)) = dispatch.target else {
                return Err(Status::permission_denied("missing dispatch binding"));
            };
            if dispatch.daemon_id != ack.service_generation || ack.level() != WireLevel::Landlock {
                return Err(Status::failed_precondition(
                    "dispatch requires the bound Linux guest",
                ));
            }
            let refused = || Status::permission_denied("dispatch has no verified launch");
            if native.is_some()
                || self.inner.guest_cgroups.is_none()
                || u64::try_from(dispatch.policy_revision).ok() != Some(ack.generation)
            {
                return Err(refused());
            }
            let active = self
                .managed_slot()
                .ok_or_else(refused)?
                .try_read()
                .map_err(|_| Status::unavailable("profile publication in progress"))?;
            let tool = active
                .as_ref()
                .and_then(|a| {
                    a.tools
                        .iter()
                        .find(|tool| tool.digest.as_slice() == dispatch.launch_digest)
                })
                .ok_or_else(refused)?;
            let rules = tool.rules.clone();
            let id = Sha256::digest(dispatch.encode_to_vec()).into();
            *request.get_mut() = StartRequest {
                command: vec![tool.program.clone()],
                cwd: Some("/".into()),
                clean_env: true,
                process_id: Some(dispatch.process_id),
                idempotency_key: Some(
                    uuid::Uuid::from_slice(&dispatch.dispatch_id)
                        .map_err(|_| Status::invalid_argument("invalid dispatch id"))?
                        .to_string(),
                ),
                ..Default::default()
            };
            if rules.level() != ConfinementLevel::Landlock
                || rules
                    .policy
                    .evaluate(Action::Execute, Path::new(&tool.program).as_os_str())
                    != Decision::Allow
            {
                return Err(refused());
            }
            return Ok(Some(LaunchPolicy::Selected(
                LaunchLimits { id, rules },
                tool.pin.clone(),
            )));
        }
        let Some(limits) = policy.limits else {
            return Ok(native);
        };
        if native.is_some() {
            return Err(Status::invalid_argument(
                "launch already restricted by the caller",
            ));
        }
        limits.validate()?;
        // A wire caller may have process access but no file RPCs. Reject
        // paths outside the ceiling before opening any grant as the daemon.
        let base = self
            .active_rules()?
            .ok_or_else(|| Status::failed_precondition("sandbox confinement pending"))?;
        for (paths, action) in [
            (&limits.read_only, Action::Read),
            (&limits.read_write, Action::Write),
            (&limits.execute, Action::Execute),
            (&limits.execute_roots, Action::Execute),
        ] {
            for path in paths {
                base.require_file(action, path)?;
            }
        }
        let id = Sha256::digest(limits.encode_to_vec()).into();
        Ok(Some(LaunchPolicy::Pending { limits, id }))
    }
}

/// The fixed launch has no arguments, environment, terminal or stdin and
/// runs in /. It grants execute on one read-only, statically linked object.
struct SelectedTool {
    pin: crate::WorkerExecutable,
    program: String,
    digest: [u8; 32],
    rules: Arc<Ruleset>,
}

// OverlayFS may report verity from a lower file before copy-up. Qualify
// the mounted image format itself, never attributes of the current layer.
fn immutable_image(magic: u32) -> bool {
    const SQUASHFS: u32 = 0x7371_7368;
    const EROFS: u32 = 0xe0f5_e1e2;
    matches!(magic, SQUASHFS | EROFS)
}

#[test]
fn only_read_only_images_qualify() {
    for magic in [
        libc::OVERLAYFS_SUPER_MAGIC,
        libc::EXT4_SUPER_MAGIC,
        libc::BTRFS_SUPER_MAGIC,
        0,
    ] {
        assert!(!immutable_image(magic.try_into().unwrap()));
    }
}

impl SelectedTool {
    fn compile(
        tool: &Anchor,
        normal: &ConfinementProfile,
        profiles: &[u8],
        user: &GuestUserName,
        anchors: &[Anchor],
    ) -> Result<Option<Self>, Status> {
        use object::read::elf::ProgramHeader as _;
        use std::io::Read;
        let invalid = || Status::failed_precondition("unqualified launch artifact");
        let path = tool.path.to_str().ok_or_else(invalid)?;
        if !rustix::fs::fstatvfs(&tool.file)
            .map_err(|_| invalid())?
            .f_flag
            .contains(rustix::fs::StatVfsMountFlags::RDONLY)
        {
            return Ok(None);
        }
        let file = std::fs::File::open(format!("/proc/self/fd/{}", tool.file.as_raw_fd()))
            .map_err(|_| invalid())?;
        let fs = rustix::fs::fstatfs(&file).map_err(|_| invalid())?;
        if !immutable_image(u32::try_from(fs.f_type).map_err(|_| invalid())?) {
            return Ok(None);
        }
        const LIMIT: u64 = 64 * 1024 * 1024;
        let mut bytes = Vec::new();
        if (&file)
            .take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid())?
            > LIMIT as usize
        {
            return Err(invalid());
        }
        let object::File::Elf64(elf) =
            object::File::parse(bytes.as_slice()).map_err(|_| invalid())?
        else {
            return Err(invalid());
        };
        if elf.elf_program_headers().iter().any(|h| {
            matches!(
                h.p_type(elf.endian()),
                object::elf::PT_INTERP | object::elf::PT_DYNAMIC
            )
        }) {
            return Err(invalid());
        }
        let mut hash = Sha256::new();
        hash.update(b"space/static-launch/v1\0");
        hash.update(profiles);
        hash.update(user.as_str().as_bytes());
        hash.update([0]);
        hash.update(path.as_bytes());
        hash.update([0]);
        hash.update(bytes);
        let mut profile = Confinement::from(normal.clone());
        profile.execute.push(tool.path.clone());
        let digest: [u8; 32] = hash.finalize().into();
        let rules = profile
            .compile_from(user.clone(), Source::Wire(anchors))
            .map_err(|_| invalid())?;
        Ok(Some(Self {
            pin: crate::WorkerExecutable::from_verified(file),
            program: path.to_owned(),
            digest,
            rules,
        }))
    }
}

pub(crate) enum LaunchPolicy {
    Prepared(LaunchLimits),
    Selected(LaunchLimits, crate::WorkerExecutable),
    Pending {
        limits: ConfinementProfile,
        id: [u8; 32],
    },
}

impl LaunchPolicy {
    pub(crate) fn id(&self) -> [u8; 32] {
        match self {
            Self::Prepared(limits) | Self::Selected(limits, _) => limits.id,
            Self::Pending { id, .. } => *id,
        }
    }

    // A completed Start must replay even if its grant paths no longer exist.
    pub(crate) async fn configure(
        self,
        service: &ExecutionService,
        admission: &pplx_space_common_grpc::RequestPermit,
        base: &Ruleset,
        command: &mut Command,
    ) -> Result<(), Status> {
        let (limits, id) = match self {
            Self::Prepared(limits) => return base.configure(command, Some(&limits.rules)),
            Self::Selected(selected, pin) => {
                selected.rules.install(command, Some(pin));
                return Ok(());
            }
            Self::Pending { limits, id } => (limits, id),
        };
        let operation = service.inner.lifecycle.admit()?;
        let permit = admission.clone();
        let owner = service.clone();
        let rules = service
            .inner
            .process_tasks
            .spawn_blocking(move || {
                let _operation = operation;
                let _permit = permit;
                let anchors = owner
                    .managed_slot()
                    .and_then(|slot| Some(slot.read().ok()?.as_ref()?.anchors.clone()))
                    .ok_or_else(|| io::Error::other("sandbox confinement pending"))?;
                owner
                    .prepare_limits(limits.into(), id, Source::Wire(&anchors))
                    .map(|limits| limits.rules)
            })
            .await
            .map_err(|_| Status::internal("launch policy task failed"))?
            .map_err(|_| Status::failed_precondition("cannot apply launch limits"))?;
        base.configure(command, Some(&rules))
    }
}

/// How a trusted launcher handles a guest without Landlock ABI 3.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LandlockPolicy {
    #[default]
    Required,
    /// Keep RPC checks, but allow unmediated access by launched programs.
    BestEffort,
}

/// Protection actually selected for a configured service.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfinementLevel {
    Landlock,
    RpcOnly,
}

/// Additive grants against a trusted guest filesystem at startup.
/// Read/write does not imply execute.
#[derive(Clone, Debug, Default)]
pub struct Confinement {
    pub landlock: LandlockPolicy,
    pub read_only: Vec<PathBuf>,
    pub read_write: Vec<PathBuf>,
    /// Exact regular files. Never interprets a directory as a recursive grant.
    pub execute: Vec<PathBuf>,
    /// Regular files or directory trees, resolved at installation.
    pub execute_roots: Vec<PathBuf>,
}

// Linux UAPI <linux/landlock.h>. Require ABI 3: earlier versions cannot
// mediate truncate(2). Handle all 15 filesystem rights through that ABI,
// but never grant creation of devices, sockets or named pipes.
const EXECUTE: u64 = 1;
const WRITE_FILE: u64 = 1 << 1;
const READ_FILE: u64 = 1 << 2;
const READ_DIR: u64 = 1 << 3;
const REMOVE_DIR: u64 = 1 << 4;
const REMOVE_FILE: u64 = 1 << 5;
const MAKE_DIR: u64 = 1 << 7;
const MAKE_REG: u64 = 1 << 8;
const MAKE_SYM: u64 = 1 << 12;
const REFER: u64 = 1 << 13;
const TRUNCATE: u64 = 1 << 14;
const HANDLED: u64 = (TRUNCATE << 1) - 1;
const READ: u64 = READ_FILE | READ_DIR;
const WRITE: u64 =
    WRITE_FILE | TRUNCATE | REMOVE_DIR | REMOVE_FILE | MAKE_DIR | MAKE_REG | MAKE_SYM | REFER;

#[repr(C, packed)]
struct PathBeneath {
    allowed_access: u64,
    parent_fd: RawFd,
}

pub(crate) struct Ruleset {
    pub(crate) enforcement: Enforcement,
    user: GuestUserName,
    policy: PathPolicy,
    exact_programs: Vec<PathBuf>,
}

pub(crate) enum Enforcement {
    Landlock(Arc<OwnedFd>),
    RpcOnly,
}

/// Prepared restrictions carry no authority to start a process. Only the
/// service that prepared them can apply them, including on retries.
#[derive(Clone)]
pub struct LaunchRestriction {
    owner: std::sync::Weak<crate::execution::ExecutionServiceInner>,
    limits: LaunchLimits,
}

#[derive(Clone)]
pub(crate) struct LaunchLimits {
    pub(crate) id: [u8; 32],
    pub(crate) rules: Arc<Ruleset>,
}

impl ExecutionService {
    /// Prepare an independent restriction against the service's fixed profile.
    /// Blocking: resolves trusted grant paths. Reuse the restriction for retries.
    pub fn restrict_launch(&self, limits: Confinement) -> io::Result<LaunchRestriction> {
        let id = Sha256::digest(uuid::Uuid::now_v7().as_bytes()).into();
        Ok(LaunchRestriction {
            owner: Arc::downgrade(&self.inner),
            limits: self.prepare_limits(limits, id, Source::Trusted)?,
        })
    }

    fn prepare_limits(
        &self,
        limits: Confinement,
        id: [u8; 32],
        source: Source<'_>,
    ) -> io::Result<LaunchLimits> {
        let base = self.active_rules().ok().flatten().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "launch limits require a service profile",
            )
        })?;
        let enforcement = match base.level() {
            ConfinementLevel::Landlock => Enforcement::Landlock(Arc::new(create_ruleset()?)),
            ConfinementLevel::RpcOnly if limits.landlock == LandlockPolicy::BestEffort => {
                Enforcement::RpcOnly
            }
            ConfinementLevel::RpcOnly => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "launch requires process-tree confinement",
                ));
            }
        };
        Ok(LaunchLimits {
            id,
            rules: limits.prepare(base.user.clone(), enforcement, source)?,
        })
    }
}

impl LaunchRestriction {
    pub fn confinement_level(&self) -> ConfinementLevel {
        self.limits.rules.level()
    }
}

impl ExecutionService {
    /// Use the same admission, retry, lifecycle and supervision as ordinary starts.
    pub async fn start_restricted(
        &self,
        restriction: &LaunchRestriction,
        mut request: Request<StartRequest>,
    ) -> Result<Response<<ExecutionService as Process>::StartStream>, Status> {
        if !restriction.owner.ptr_eq(&Arc::downgrade(&self.inner)) {
            return Err(Status::invalid_argument(
                "restriction belongs to another service",
            ));
        }
        if request.get_ref().process_id.is_some() {
            return Err(Status::invalid_argument(
                "restricted launches use service-assigned process IDs",
            ));
        }
        request.extensions_mut().insert(restriction.limits.clone());
        Process::start(self, request).await
    }
}

impl Confinement {
    pub(crate) fn compile(self, user: GuestUserName) -> io::Result<Arc<Ruleset>> {
        self.compile_from(user, Source::Trusted)
    }

    fn compile_from(self, user: GuestUserName, source: Source<'_>) -> io::Result<Arc<Ruleset>> {
        let enforcement = match probe() {
            Ok(()) => Enforcement::Landlock(Arc::new(create_ruleset()?)),
            Err(error)
                if self.landlock == LandlockPolicy::BestEffort
                    && error.kind() == io::ErrorKind::Unsupported =>
            {
                tracing::warn!(%error, "RPC-only confinement: guest processes can access files and launch descendants outside the profile");
                Enforcement::RpcOnly
            }
            Err(error) => return Err(error),
        };
        self.prepare(user, enforcement, source)
    }

    fn prepare(
        self,
        user: GuestUserName,
        enforcement: Enforcement,
        mut source: Source<'_>,
    ) -> io::Result<Arc<Ruleset>> {
        let mut policy = PathPolicy::default();
        for (paths, grant) in [
            (&self.read_only, Grant::Read),
            (&self.read_write, Grant::ReadWrite),
            (&self.execute, Grant::Program),
            (&self.execute_roots, Grant::ExecuteRoot),
        ] {
            for path in paths {
                add_rule(&enforcement, &mut policy, path, grant, &mut source)?;
            }
        }
        Ok(Arc::new(Ruleset {
            enforcement,
            user,
            policy,
            exact_programs: self.execute,
        }))
    }
}

fn probe() -> io::Result<()> {
    // SAFETY: the version query takes no attributes and dereferences nothing.
    let abi = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<u64>(),
            0usize,
            1u32,
        )
    };
    if abi < 0 {
        let error = io::Error::last_os_error();
        if !matches!(error.raw_os_error(), Some(libc::ENOSYS | libc::EOPNOTSUPP)) {
            return Err(error);
        }
        return Err(io::Error::new(io::ErrorKind::Unsupported, error));
    }
    if abi < 3 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Landlock ABI 3 required",
        ));
    }
    Ok(())
}

fn create_ruleset() -> io::Result<OwnedFd> {
    // SAFETY: the ABI 3 ruleset attribute is one __u64 handled_access_fs.
    let raw = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            &HANDLED,
            size_of::<u64>(),
            0u32,
        )
    };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful creation transfers a fresh CLOEXEC descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(raw as RawFd) })
}

#[derive(Clone, Copy)]
enum Grant {
    Read,
    ReadWrite,
    Program,
    ExecuteRoot,
}

struct Anchor {
    path: PathBuf,
    target: Target,
    rights: u64,
    file: std::fs::File,
}

enum Source<'a> {
    Trusted,
    Install(&'a mut Vec<Anchor>),
    Wire(&'a [Anchor]),
}

impl Source<'_> {
    fn open(&mut self, path: &Path, grant: Grant) -> io::Result<std::fs::File> {
        let rights = match grant {
            Grant::Read => READ,
            Grant::ReadWrite => READ | WRITE,
            Grant::Program | Grant::ExecuteRoot => EXECUTE,
        };
        let flags = OFlags::PATH | OFlags::CLOEXEC;
        // Bind aliases once during installation. A wire request can reuse an
        // approved object or walk below it, never resolve the alias again.
        if let Self::Wire(anchors) = self {
            let anchor = anchors
                .iter()
                .filter(|a| {
                    a.rights & rights == rights
                        && match a.target {
                            Target::Exact => path == a.path,
                            Target::Tree => path.starts_with(&a.path),
                        }
                })
                .max_by_key(|a| a.path.components().count())
                .ok_or_else(|| io::Error::from(io::ErrorKind::PermissionDenied))?;
            let relative = path
                .strip_prefix(&anchor.path)
                .map_err(|_| io::Error::from(io::ErrorKind::PermissionDenied))?;
            if relative.as_os_str().is_empty() {
                return anchor.file.try_clone();
            }
            return Ok(openat2(
                &anchor.file,
                relative,
                flags,
                Mode::empty(),
                ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
            )?
            .into());
        }
        Ok(std::fs::File::from(openat2(
            CWD,
            path,
            flags,
            Mode::empty(),
            if matches!(grant, Grant::ExecuteRoot) {
                ResolveFlags::NO_SYMLINKS
            } else {
                ResolveFlags::NO_MAGICLINKS
            },
        )?))
    }
}

fn add_rule(
    enforcement: &Enforcement,
    policy: &mut PathPolicy,
    path: &Path,
    grant: Grant,
    source: &mut Source<'_>,
) -> io::Result<()> {
    if !valid_path(path) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected absolute grant without ..",
        ));
    }
    let file = source.open(path, grant)?;
    let metadata = file.metadata()?;
    let mut rights = match grant {
        Grant::Read => READ,
        Grant::ReadWrite => READ | WRITE,
        Grant::ExecuteRoot if metadata.is_dir() => EXECUTE,
        Grant::Program | Grant::ExecuteRoot if metadata.is_file() => EXECUTE,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid executable grant",
            ));
        }
    };
    let target = if metadata.is_dir() {
        Target::Tree
    } else {
        Target::Exact
    };
    if let Source::Install(anchors) = source {
        anchors.push(Anchor {
            path: path.to_owned(),
            target,
            rights,
            file: file.try_clone()?,
        });
    }
    for (mask, action) in [
        (READ_FILE, Action::Read),
        (WRITE_FILE, Action::Write),
        (EXECUTE, Action::Execute),
    ] {
        if rights & mask != 0 {
            policy
                .add(action, target, path, Decision::Allow)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        }
    }
    let Enforcement::Landlock(fd) = enforcement else {
        return Ok(());
    };
    if (metadata.is_file() || metadata.is_dir())
        && rights & WRITE_FILE != 0
        && let Some(parent) = path.parent()
    {
        policy
            .add(
                Action::CheckDirectory,
                Target::Exact,
                parent,
                Decision::Allow,
            )
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    }
    if !metadata.is_dir() {
        rights &= EXECUTE | READ_FILE | WRITE_FILE | TRUNCATE;
    }
    let rule = PathBeneath {
        allowed_access: rights,
        parent_fd: file.as_raw_fd(),
    };
    // SAFETY: rule type 1 is PATH_BENEATH; both descriptors and the packed
    // attribute remain live until the kernel has copied the rule.
    if unsafe {
        libc::syscall(
            libc::SYS_landlock_add_rule,
            fd.as_raw_fd(),
            1u32,
            &rule,
            0u32,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl Ruleset {
    pub(crate) fn level(&self) -> ConfinementLevel {
        match self.enforcement {
            Enforcement::Landlock(_) => ConfinementLevel::Landlock,
            Enforcement::RpcOnly => ConfinementLevel::RpcOnly,
        }
    }

    pub(crate) fn read(&self, path: &str) -> Result<(), Status> {
        self.require_file(Action::Read, path)
    }

    pub(crate) fn check_only_parent(&self, path: &str) -> bool {
        self.policy.evaluate(Action::CheckDirectory, path) == Decision::Allow
            && self.policy.evaluate(Action::Write, path) != Decision::Allow
    }

    pub(crate) fn write(&self, path: &str) -> Result<(), Status> {
        // Only the kernel can distinguish a permitted in-place write from
        // creating a temporary sibling and renaming it over the destination.
        if self.level() == ConfinementLevel::RpcOnly {
            self.require_writable_parent(path)?;
        }
        self.require_file(Action::Write, path)
    }

    pub(crate) fn require_writable_parent(&self, path: &str) -> Result<(), Status> {
        if Path::new(path)
            .parent()
            .is_some_and(|parent| self.policy.evaluate(Action::Write, parent) == Decision::Allow)
        {
            Ok(())
        } else {
            Err(Status::permission_denied("parent directory not writable"))
        }
    }

    fn require_file(&self, action: Action, path: &str) -> Result<(), Status> {
        if self.policy.evaluate(action, path) != Decision::Allow {
            return Err(Status::permission_denied("file access not granted"));
        }
        Ok(())
    }

    pub(crate) fn require_user(&self, user: &GuestUserName) -> Result<(), Status> {
        if user != &self.user {
            return Err(Status::permission_denied("account not granted"));
        }
        Ok(())
    }

    pub(crate) fn configure(
        &self,
        command: &mut Command,
        limits: Option<&Ruleset>,
    ) -> Result<(), Status> {
        // Admission never searches a workload-controlled PATH.
        let program = command.as_std().get_program();
        let decision = match limits {
            Some(extra) => self
                .policy
                .restrict(&extra.policy)
                .evaluate(Action::Execute, program),
            None => self.policy.evaluate(Action::Execute, program),
        };
        if decision != Decision::Allow {
            return Err(Status::permission_denied("executable not granted"));
        }
        // Only exact grants may intentionally name an alias. A tree grant
        // must not follow even a pre-existing link on an RPC-only guest.
        if self.level() == ConfinementLevel::RpcOnly
            && std::iter::once(self).chain(limits).any(|rules| {
                !rules
                    .exact_programs
                    .iter()
                    .any(|p| p.as_os_str() == program)
            })
        {
            let path = std::ffi::CString::new(program.as_encoded_bytes())
                .map_err(|_| Status::invalid_argument("invalid executable path"))?;
            // SAFETY: the child uses an already allocated C string and only
            // openat2, close and errno. Lookup runs as the workload user.
            unsafe {
                command.pre_exec(move || {
                    openat2(
                        CWD,
                        path.as_c_str(),
                        OFlags::PATH | OFlags::CLOEXEC,
                        Mode::empty(),
                        ResolveFlags::NO_SYMLINKS,
                    )
                    .map(drop)
                    .map_err(|err| {
                        if err == rustix::io::Errno::LOOP {
                            io::Error::from_raw_os_error(libc::EACCES)
                        } else {
                            err.into()
                        }
                    })
                });
            }
        }
        // Grants within a Landlock layer are additive. Separate layers let the
        // kernel intersect the actual resolved objects, not just their names.
        self.install(command, None);
        if let Some(extra) = limits {
            extra.install(command, None);
        }
        Ok(())
    }

    fn install(&self, command: &mut Command, pin: Option<crate::WorkerExecutable>) {
        let Enforcement::Landlock(fd) = &self.enforcement else {
            return;
        };
        let fd = Arc::clone(fd);
        // SAFETY: credentials already installed no_new_privs. Only the
        // restriction syscall and errno access run between fork and exec.
        unsafe {
            command.pre_exec(move || {
                // The spawn thread owns the command even if the waiter disappears.
                let _keep_alive = &pin;
                restrict(fd.as_raw_fd())
            })
        };
    }
}

pub(crate) fn restrict(fd: RawFd) -> io::Result<()> {
    // SAFETY: the kernel validates the descriptor; there are no pointer arguments.
    if unsafe { libc::syscall(libc::SYS_landlock_restrict_self, fd, 0u32) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
