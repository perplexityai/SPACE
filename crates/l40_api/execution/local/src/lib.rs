//! Session-bound local sandboxes. Only the trusted application holds these handles.
//! Dropping a client connection does not discard a registered sandbox.
#![cfg(unix)]
mod network;
pub use network::{EgressProfiles, NetworkPolicy, NetworkPolicyV1, TcpRoute};
mod process;
mod s3;
pub use s3::{ObjectCredentials, S3Grant, VolumeSpec};
mod volume;
use process::Engine;
pub use process::{ExecOptions, Exit, Output, Process};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::SystemTime;
pub use volume::{Access, Attachment, Directory};

pub use pplx_space_sandbox_model::SandboxId;
use tempfile::TempDir;
use tokio::sync::Mutex;
use uuid::Uuid;

#[cfg(test)]
mod tests;

/// Authenticated by the embedding application, never supplied by a workload.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Session {
    pub organization: Uuid,
    pub user: Uuid,
    pub session: Uuid,
}

#[derive(Clone)]
pub struct Context {
    pub volumes: Vec<S3Grant>,
    /// No route means no network, even when the template allows egress.
    pub network: Option<TcpRoute>,
    /// The trusted resolver supplies the effective policy, not a caller overlay.
    pub revision: u64,
    pub directories: Vec<Directory>,
    pub protected: Vec<PathBuf>,
    /// Canonical program paths authorized by the trusted session.
    pub programs: Vec<PathBuf>,
    pub principal: Session,
    pub expires: SystemTime,
}

impl Context {
    fn check(&self) -> Result<()> {
        if self.revision == 0
            || self.expires <= SystemTime::now()
            || self.principal.organization.is_nil()
            || self.principal.user.is_nil()
            || self.principal.session.is_nil()
        {
            return Err(Error::Denied);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Runtime {
    Seatbelt,
    #[cfg(test)]
    Fixture,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Stopped,
    Running,
    Stopping,
    Deleted,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("operation not authorized")]
    Denied,
    #[error("unsupported runtime or capability")]
    Unsupported,
    #[error("sandbox is {0:?}")]
    State(State),
    #[error("workspace operation failed")]
    Workspace(#[from] std::io::Error),
    #[error("local worker interrupted")]
    Interrupted,
    #[error("execution service unavailable")]
    Execution,
    #[error("object read failed")]
    ObjectRead,
    #[error("cleanup incomplete; retry stop")]
    Cleanup,
}

pub type Result<T> = std::result::Result<T, Error>;
type Registry = Mutex<HashMap<SandboxId, Sandbox>>;

#[derive(Clone)]
pub struct Space(Arc<Registry>);

impl Space {
    pub fn local() -> Self {
        Self(Arc::default())
    }

    pub fn create(&self, context: Context) -> Create {
        Create {
            client: self.clone(),
            context,
            runtime: Runtime::Seatbelt,
            start: true,
        }
    }

    /// Look up an existing sandbox without revealing another session's IDs.
    pub async fn get(&self, id: SandboxId, principal: Session) -> Result<Sandbox> {
        let sandbox = self.0.lock().await.get(&id).cloned().ok_or(Error::Denied)?;
        let record = sandbox.record.lock().await;
        if record.context.principal != principal || record.state == State::Deleted {
            return Err(Error::Denied);
        }
        record.context.check()?;
        drop(record);
        Ok(sandbox)
    }
}

#[must_use]
pub struct Create {
    client: Space,
    context: Context,
    runtime: Runtime,
    start: bool,
}

impl Create {
    pub fn runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = runtime;
        self
    }

    pub fn start(mut self, start: bool) -> Self {
        self.start = start;
        self
    }

    pub async fn build(self) -> Result<Sandbox> {
        self.context.check()?;
        let workspace = tokio::task::spawn_blocking(|| {
            let mut builder = tempfile::Builder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                builder.permissions(std::fs::Permissions::from_mode(0o700));
            }
            builder.prefix("space-").tempdir()
        })
        .await
        .map_err(|_| Error::Interrupted)??;
        let path = tokio::fs::canonicalize(workspace.path()).await?;
        let sandbox = Sandbox {
            id: SandboxId::new(),
            registry: Arc::downgrade(&self.client.0),
            record: Arc::new(Mutex::new(Record {
                context: self.context,
                runtime: self.runtime,
                state: State::Stopped,
                workspace: Some(workspace),
                engine: None,
                attached: HashMap::new(),
                objects: HashMap::new(),
                path,
            })),
        };
        if self.start {
            sandbox.start().await?;
        }
        self.client
            .0
            .lock()
            .await
            .insert(sandbox.id, sandbox.clone());
        Ok(sandbox)
    }
}

#[derive(Clone)]
pub struct Sandbox {
    id: SandboxId,
    registry: Weak<Registry>,
    record: Arc<Mutex<Record>>,
}

struct Record {
    objects: HashMap<Uuid, s3::AttachedObject>,
    attached: HashMap<Uuid, Attachment>,
    engine: Option<Engine>,
    context: Context,
    runtime: Runtime,
    state: State,
    workspace: Option<TempDir>,
    path: PathBuf,
}

impl Sandbox {
    pub fn id(&self) -> SandboxId {
        self.id
    }

    pub async fn state(&self) -> State {
        self.record.lock().await.state
    }

    pub async fn workspace(&self) -> Result<PathBuf> {
        let record = self.record.lock().await;
        record.context.check()?;
        if record.state == State::Deleted {
            return Err(Error::State(record.state));
        }
        Ok(record.path.clone())
    }

    pub async fn start(&self) -> Result<()> {
        self.record.lock().await.start().await
    }

    pub async fn stop(&self) -> Result<()> {
        self.record.lock().await.stop().await
    }

    /// Close admission and release only owned storage. Retry interrupted cleanup.
    pub async fn delete(&self) -> Result<()> {
        let mut record = self.record.lock().await;
        if record.state != State::Deleted {
            record.stop().await?;
            record.state = State::Stopping;
            match tokio::fs::remove_dir_all(&record.path).await {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    return Err(error.into());
                }
                _ => (),
            }
            if let Some(dir) = record.workspace.take() {
                let _ = dir.keep();
            }
            record.attached.clear();
            record.objects.clear();
            record.context.volumes.clear();
            record.state = State::Deleted;
        }
        drop(record);
        if let Some(registry) = self.registry.upgrade() {
            registry.lock().await.remove(&self.id);
        }
        Ok(())
    }
}

impl Record {
    async fn start(&mut self) -> Result<()> {
        self.context.check()?;
        match self.state {
            State::Running => return Ok(()),
            State::Stopped => (),
            state => return Err(Error::State(state)),
        }
        self.validate_roots().await?;
        if self.runtime == Runtime::Seatbelt {
            self.engine = Some(Engine::open(self).await?);
        }
        self.state = State::Running;
        Ok(())
    }

    async fn stop(&mut self) -> Result<()> {
        if self.state == State::Deleted {
            return Err(Error::State(self.state));
        }
        self.state = State::Stopping;
        if let Some(engine) = &self.engine {
            engine.shutdown().await?;
        }
        self.engine = None;
        self.state = State::Stopped;
        Ok(())
    }
}
