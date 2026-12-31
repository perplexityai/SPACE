//! Root-owned execution identities survive supervisor and node-manager restarts.
//! Identity changes take the runtime write lock; launch budgets additionally
//! serialize with updates through the Firecracker launch lock.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::PathBuf;

use pplx_space_atomic_file::{self as atomic_file, Durability, WriteOptions};
use pplx_space_execution_spec::VcpuCount;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug)]
pub(crate) struct ExecutionStore {
    root: PathBuf,
    pub(crate) dispatch: bool,
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fail_cutoff_sync: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Cutoff {
    pub execution: SandboxActivationAttemptId,
    pub operation: [u8; 16],
    pub launch_digest: [u8; 32],
    pub daemon: [u8; 16],
    pub dispatch: [u8; 16],
    pub withdrawn_at: Option<std::time::SystemTime>,
    pub stopped_at: Option<std::time::SystemTime>,
    pub deadlines: Option<(std::time::SystemTime, std::time::SystemTime)>,
}

impl Default for ExecutionStore {
    fn default() -> Self {
        Self {
            root: "/space/run/runtime-supervisor/executions".into(),
            dispatch: matches!(
                std::env::var("SPACE_POLICY_DISPATCH").as_deref(),
                Ok("1" | "drain")
            ),
            #[cfg(all(test, target_os = "linux"))]
            fail_cutoff_sync: false,
        }
    }
}

impl ExecutionStore {
    #[cfg(test)]
    pub(crate) fn at(root: PathBuf) -> Self {
        Self {
            root,
            dispatch: true,
            #[cfg(target_os = "linux")]
            fail_cutoff_sync: false,
        }
    }

    fn directory(&self, create: bool) -> io::Result<Option<File>> {
        if create {
            match fs::DirBuilder::new().mode(0o700).create(&self.root) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
        let directory = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&self.root)
        {
            Ok(directory) => directory,
            Err(error) if error.kind() == io::ErrorKind::NotFound && !create => return Ok(None),
            Err(error) => return Err(error),
        };
        let metadata = directory.metadata()?;
        if metadata.uid() != nix::unistd::Uid::effective().as_raw() || metadata.mode() & 0o077 != 0
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "execution store must be owned by the service and mode 0700",
            ));
        }
        Ok(Some(directory))
    }

    pub(crate) fn read(
        &self,
        sandbox: SandboxId,
    ) -> io::Result<Option<SandboxActivationAttemptId>> {
        let Some(_directory) = self.directory(false)? else {
            return Ok(None);
        };
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
            .open(self.root.join(sandbox.to_string()))
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.nlink() != 1 || metadata.len() != 36 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid execution identity file",
            ));
        }
        let mut raw = String::new();
        file.take(37).read_to_string(&mut raw)?;
        raw.parse()
            .map(Some)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    pub(crate) fn write(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
    ) -> io::Result<()> {
        let directory = self
            .directory(true)?
            .ok_or_else(|| io::Error::other("execution store disappeared"))?;
        // One fixed staging name per sandbox bounds interrupted writes. Only
        // this root-owned daemon can mutate the directory, under the same lock.
        write_record(
            &directory,
            &sandbox.to_string(),
            &format!(".{sandbox}.new"),
            |mut file| file.write_all(execution.to_string().as_bytes()),
        )
        .map_err(record_error)
    }

    /// The companion format leaves the original identity readable by older
    /// supervisors. Missing evidence never grants authority to raise CPU quota.
    pub(crate) fn cpu_budget(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
    ) -> io::Result<Option<VcpuCount>> {
        let Some(_directory) = self.directory(false)? else {
            return Ok(None);
        };
        let mut file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
            .open(self.root.join(format!("{sandbox}.cpu")))
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.nlink() != 1 || metadata.len() != 44 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid CPU budget file",
            ));
        }
        let mut bytes = [0; 44];
        file.read_exact(&mut bytes)?;
        if &bytes[..4] != b"CPU1" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unknown CPU budget format",
            ));
        }
        let identity: SandboxActivationAttemptId = std::str::from_utf8(&bytes[4..40])
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
            .parse()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if identity != execution {
            return Ok(None);
        }
        VcpuCount::try_from_u32(u32::from_be_bytes([
            bytes[40], bytes[41], bytes[42], bytes[43],
        ]))
        .map(Some)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    /// Publish before spawning and retain the budget on uncertain launch failure.
    /// A replay cannot rewrite it from a different launch request.
    pub(crate) fn record_cpu_budget(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
        budget: VcpuCount,
    ) -> io::Result<()> {
        if self.read(sandbox)? != Some(execution) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "execution changed",
            ));
        }
        if let Some(previous) = self.cpu_budget(sandbox, execution)? {
            return if budget <= previous {
                Ok(())
            } else {
                Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "launch CPU budget exceeds the recorded execution budget",
                ))
            };
        }
        let directory = self
            .directory(true)?
            .ok_or_else(|| io::Error::other("execution store disappeared"))?;
        write_record(
            &directory,
            &format!("{sandbox}.cpu"),
            &format!(".{sandbox}.cpu.new"),
            |mut file| {
                file.write_all(b"CPU1")?;
                file.write_all(execution.to_string().as_bytes())?;
                file.write_all(&budget.get().get().to_be_bytes())
            },
        )
        .map_err(record_error)
    }

    pub(crate) fn stopped(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
    ) -> io::Result<bool> {
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
            .open(self.root.join(format!("{sandbox}.stopped")))
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        let mut raw = String::new();
        file.take(37).read_to_string(&mut raw)?;
        let floor: SandboxActivationAttemptId = raw
            .parse()
            .map_err(|_| io::Error::other("invalid retired execution floor"))?;
        self.directory(false)?
            .ok_or_else(|| io::Error::other("execution store absent"))?
            .sync_all()?;
        Ok(execution <= floor)
    }

    pub(crate) fn mark_stopped(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
    ) -> io::Result<()> {
        // One durable fence per sandbox, not one file per activation.
        // A clock regression must refuse a stale bind, never lower the floor.
        if self.stopped(sandbox, execution)? {
            return Ok(());
        }
        let dir = self
            .directory(true)?
            .ok_or_else(|| io::Error::other("execution store absent"))?;
        let stop = format!("{sandbox}.stopped");
        write_record(&dir, &stop, &format!(".{stop}.new"), |mut file| {
            file.write_all(execution.to_string().as_bytes())
        })
        .map_err(record_error)
    }

    /// Ok means published. Only a successful directory sync permits dispatch.
    pub(crate) fn persist_cutoff(&self, sandbox: SandboxId, cutoff: Cutoff) -> io::Result<bool> {
        let dir = self
            .directory(false)?
            .ok_or_else(|| io::Error::other("execution store absent"))?;
        let name = cutoff_name(sandbox, cutoff.execution, cutoff.operation);
        // Bind has no operation ID. Index irreversible stops before publishing
        // the receipt so a delayed bind cannot resurrect a retired execution.
        if cutoff.stopped_at.is_some() {
            self.mark_stopped(sandbox, cutoff.execution)?;
        }
        let published = write_record(&dir, &name, &format!(".{name}.new"), |file| {
            serde_json::to_writer(file, &cutoff).map_err(io::Error::other)
        });
        #[cfg(all(test, target_os = "linux"))]
        let published = if self.fail_cutoff_sync && published.is_ok() {
            Err(atomic_file::AtomicWriteError::SyncDirectory(
                io::Error::other("injected sync error"),
            ))
        } else {
            published
        };
        match published {
            Ok(()) => Ok(true),
            Err(atomic_file::AtomicWriteError::SyncDirectory(_)) => Ok(false),
            Err(error) => Err(record_error(error)),
        }
    }

    pub(crate) fn cutoff(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
        operation: [u8; 16],
    ) -> io::Result<Option<Cutoff>> {
        let name = cutoff_name(sandbox, execution, operation);
        let Some(directory) = self.directory(false)? else {
            return Ok(None);
        };
        let record = match self.read_cutoff(&name) {
            Ok(record) if record.execution == execution && record.operation == operation => record,
            Ok(_) => return Err(io::Error::other("cutoff identity mismatch")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        // A prior publication may have lost its directory sync acknowledgement.
        directory.sync_all()?;
        Ok(Some(record))
    }

    pub(crate) fn reclaim_cutoff(&self, sandbox: SandboxId, binding: Cutoff) -> io::Result<()> {
        if !self.stopped(sandbox, binding.execution)?
            || self.read(sandbox)? == Some(binding.execution)
        {
            return Err(io::Error::other("execution not retired"));
        }
        let name = cutoff_name(sandbox, binding.execution, binding.operation);
        match fs::remove_file(self.root.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        self.directory(false)?
            .ok_or_else(|| io::Error::other("execution store absent"))?
            .sync_all()
    }

    fn read_cutoff(&self, name: &str) -> io::Result<Cutoff> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
            .open(self.root.join(name))?;
        let meta = file.metadata()?;
        if !meta.is_file() || meta.nlink() != 1 || meta.len() > 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid cutoff record",
            ));
        }
        Ok(serde_json::from_reader(file.take(1025))?)
    }

    // Startup, before accepting any launches. Never recover a lease onto
    // a successor that reused the sandbox name.
    pub(crate) fn cutoffs(&self) -> io::Result<Vec<(SandboxId, Cutoff)>> {
        let mut pending = Vec::new();
        let Some(_dir) = self.directory(false)? else {
            return Ok(pending);
        };
        for item in fs::read_dir(&self.root)? {
            let item = item?;
            let name = item.file_name();
            let Some(id) = name.to_str().and_then(|s| s.strip_suffix(".cutoff")) else {
                continue;
            };
            let sandbox = id
                .split('.')
                .next()
                .unwrap_or_default()
                .parse()
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid cutoff sandbox")
                })?;
            let cutoff = self.read_cutoff(&format!("{id}.cutoff"))?;
            if cutoff_name(sandbox, cutoff.execution, cutoff.operation) != format!("{id}.cutoff") {
                return Err(io::Error::other("cutoff file identity mismatch"));
            }
            if cutoff.withdrawn_at.is_none() && self.read(sandbox)? == Some(cutoff.execution) {
                if cutoff.deadlines.is_none() || pending.iter().any(|(id, _)| *id == sandbox) {
                    return Err(io::Error::other("invalid or duplicate live cutoff"));
                }
                pending.push((sandbox, cutoff));
            }
        }
        Ok(pending)
    }

    pub(crate) fn remove(&self, sandbox: SandboxId) -> io::Result<()> {
        let Some(directory) = self.directory(false)? else {
            return Ok(());
        };
        // Remove authority durably before its fence. A retry after an
        // uncertain directory sync must sync even if the name is gone.
        match fs::remove_file(self.root.join(sandbox.to_string())) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        directory.sync_all()?;
        for name in [format!(".{sandbox}.cpu.new"), format!("{sandbox}.cpu")] {
            match fs::remove_file(self.root.join(name)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        directory.sync_all()
    }
}

fn cutoff_name(
    sandbox: SandboxId,
    execution: SandboxActivationAttemptId,
    operation: [u8; 16],
) -> String {
    format!(
        "{sandbox}.{execution}.{}.cutoff",
        uuid::Uuid::from_bytes(operation)
    )
}

fn write_record(
    directory: &File,
    name: &str,
    temporary: &str,
    write: impl FnOnce(&File) -> io::Result<()>,
) -> Result<(), atomic_file::AtomicWriteError<io::Error>> {
    atomic_file::write_at_with(
        directory,
        name.as_ref(),
        WriteOptions::fixed(temporary.as_ref()),
        Durability::Durable,
        write,
    )
    .map(drop)
}

fn record_error(failure: atomic_file::AtomicWriteError<io::Error>) -> io::Error {
    use atomic_file::AtomicWriteError as Failed;
    match failure {
        Failed::CreateTemporary(error) | Failed::Rename(error) => error.into(),
        Failed::Write(error) | Failed::SyncFile(error) | Failed::SyncDirectory(error) => error,
        refused @ (Failed::InvalidTemporaryName | Failed::InvalidName) => {
            io::Error::new(io::ErrorKind::InvalidInput, refused.to_string())
        }
    }
}
