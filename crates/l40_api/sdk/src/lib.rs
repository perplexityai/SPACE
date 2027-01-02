//! In-process SPACE sandboxes. Keep the client across requests, and delete
//! each sandbox when its session ends.
//!
//! ```
//! use pplx_space_sdk::{Space, Template};
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let component = wat::parse_str(r#"
//!   (component
//!     (core module $m
//!       (memory (export "mem") 1)
//!       (func (export "alloc") (param i32 i32 i32 i32) (result i32) i32.const 32)
//!       (func (export "echo") (param i32 i32) (result i32)
//!         i32.const 0 local.get 0 i32.store
//!         i32.const 4 local.get 1 i32.store
//!         i32.const 0))
//!     (core instance $i (instantiate $m))
//!     (alias core export $i "mem" (core memory $mem))
//!     (alias core export $i "alloc" (core func $alloc))
//!     (func (export "invoke") (param "input" (list u8)) (result (list u8))
//!       (canon lift (core func $i "echo") (memory $mem) (realloc $alloc))))
//! "#)?;
//! let space = Space::embedded().build()?;
//! let prepared = space.prepare(Template::component(component)).await?;
//! let sandbox = space.create(&prepared).await?;
//! assert_eq!(sandbox.invoke(b"hello").await?, b"hello");
//! sandbox.delete().await;
//! # Ok(())
//! # }
//! ```
#![forbid(unsafe_code)]

mod policy;
mod runtime;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use lru::LruCache;
use parking_lot::Mutex;
use policy::Access;
pub use policy::{EffectivePolicy, Policy, PolicyError};
use pplx_space_content_digest::Digest;
pub use pplx_space_sandbox_model::SandboxId;
use runtime::Guest;
pub use runtime::{ExecutionError, Limits};
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use wasmtime::component::Component;
use wasmtime::{Config, Engine};

const MAX_COMPONENT: usize = 32 << 20;
const MAX_MESSAGE: usize = 1 << 20;

#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    #[error("unable to read component")]
    Read(#[from] std::io::Error),
    #[error("component exceeds 32 MiB")]
    TooLarge,
    #[error("prepared component belongs to a different client")]
    ForeignComponent,
    #[error("embedded client is at capacity")]
    Busy,
    #[error("compilation task failed")]
    Compiler(#[from] tokio::task::JoinError),
    #[error("unable to build HTTPS client")]
    Transport(#[from] reqwest::Error),
    #[error(transparent)]
    Execution(#[from] ExecutionError),
}

/// Input to preparation. Files are resolved to their content when read.
#[derive(Clone)]
pub struct Template(Source);

impl std::fmt::Debug for Template {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Source::Path(_) => f.write_str("Template(file)"),
            Source::Binary(bytes) => f.debug_tuple("Template").field(&bytes.len()).finish(),
            Source::Ready(prepared) => prepared.fmt(f),
        }
    }
}

#[derive(Clone)]
enum Source {
    Path(PathBuf),
    Binary(Vec<u8>),
    Ready(Prepared),
}

impl Template {
    pub fn wasm(path: impl Into<PathBuf>) -> Self {
        Self(Source::Path(path.into()))
    }

    pub fn component(bytes: Vec<u8>) -> Self {
        Self(Source::Binary(bytes))
    }
}

/// Engine-local executable code. No instance, permissions or guest state.
#[derive(Clone)]
pub struct Prepared {
    digest: Digest,
    component: Component,
}

impl std::fmt::Debug for Prepared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Prepared").field(&self.digest).finish()
    }
}

impl Prepared {
    pub fn digest(&self) -> Digest {
        self.digest
    }
}

impl From<&Prepared> for Template {
    fn from(value: &Prepared) -> Self {
        Self(Source::Ready(value.clone()))
    }
}

#[derive(Debug)]
pub struct Embedded {
    capacity: NonZeroUsize,
    cache_size: NonZeroUsize,
    http: reqwest::ClientBuilder,
}

impl Embedded {
    pub fn capacity(mut self, max_live: NonZeroUsize) -> Self {
        self.capacity = max_live;
        self
    }

    pub fn cache_size(mut self, entries: NonZeroUsize) -> Self {
        self.cache_size = entries;
        self
    }

    pub fn build(self) -> Result<Space, CreateError> {
        self.build_with_config(Config::new())
    }

    fn build_with_config(self, mut config: Config) -> Result<Space, CreateError> {
        config.consume_fuel(true);
        let engine = Engine::new(&config).map_err(ExecutionError::from)?;
        Ok(Space(Arc::new(Client {
            engine,
            http: policy::transport(self.http)?,
            cache: Mutex::new(LruCache::new(self.cache_size)),
            compiler: Arc::new(Semaphore::new(2)),
            capacity: Arc::new(Semaphore::new(
                self.capacity.get().min(Semaphore::MAX_PERMITS),
            )),
            sessions: Mutex::default(),
        })))
    }
}

struct Client {
    engine: Engine,
    http: reqwest::Client,
    cache: Mutex<LruCache<Digest, Component>>,
    compiler: Arc<Semaphore>,
    capacity: Arc<Semaphore>,
    sessions: Mutex<BTreeMap<SandboxId, Arc<Session>>>,
}

#[derive(Clone)]
pub struct Space(Arc<Client>);

impl std::fmt::Debug for Space {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Space")
            .field("live", &self.0.sessions.lock().len())
            .finish()
    }
}

impl Space {
    pub fn embedded() -> Embedded {
        Embedded {
            capacity: NonZeroUsize::new(64).expect("positive capacity"),
            cache_size: NonZeroUsize::new(8).expect("positive cache size"),
            http: reqwest::Client::builder(),
        }
    }

    pub async fn prepare(&self, template: Template) -> Result<Prepared, CreateError> {
        let acquire = || {
            self.0
                .compiler
                .clone()
                .try_acquire_owned()
                .map_err(|_| CreateError::Busy)
        };
        let (permit, bytes) = match template.0 {
            Source::Ready(prepared) => {
                if !Engine::same(&self.0.engine, prepared.component.engine()) {
                    return Err(CreateError::ForeignComponent);
                }
                return Ok(prepared);
            }
            Source::Binary(bytes) => (acquire()?, bytes),
            Source::Path(path) => {
                let permit = acquire()?;
                let mut bytes = Vec::new();
                tokio::fs::File::open(path)
                    .await?
                    .take(MAX_COMPONENT as u64 + 1)
                    .read_to_end(&mut bytes)
                    .await?;
                (permit, bytes)
            }
        };
        if bytes.len() > MAX_COMPONENT {
            return Err(CreateError::TooLarge);
        }
        let client = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let digest = Digest::sha256(Sha256::digest(&bytes).into());
            let cached = client.cache.lock().get(&digest).cloned();
            let component = match cached {
                Some(component) => component,
                None => {
                    let component = Component::from_binary(&client.engine, &bytes)
                        .map_err(ExecutionError::from)?;
                    client.cache.lock().put(digest, component.clone());
                    component
                }
            };
            Ok(Prepared { digest, component })
        })
        .await?
    }

    pub fn create(&self, template: impl Into<Template>) -> Create {
        Create {
            space: self.clone(),
            template: template.into(),
            policy: Policy::default(),
            limits: Limits::default(),
        }
    }

    pub fn get(&self, id: SandboxId) -> Option<Sandbox> {
        self.0.sessions.lock().contains_key(&id).then(|| Sandbox {
            space: self.clone(),
            id,
        })
    }

    pub fn list(&self) -> Vec<SandboxId> {
        self.0.sessions.lock().keys().copied().collect()
    }
}

#[derive(Debug)]
pub struct Create {
    space: Space,
    template: Template,
    policy: Policy,
    limits: Limits,
}

impl Create {
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }

    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    async fn start(self) -> Result<Sandbox, CreateError> {
        let client = &self.space.0;
        let slot = client
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| CreateError::Busy)?;
        let prepared = self.space.prepare(self.template).await?;
        let id = SandboxId::new();
        let access = Arc::new(Access::new(id, self.policy, client.http.clone()));
        let guest = Guest::new(&prepared.component, self.limits, access.clone()).await?;
        let session = Session {
            guest: AsyncMutex::new(guest),
            access,
            stop: CancellationToken::new(),
            admission: Semaphore::new(2),
            _slot: slot,
        };
        client.sessions.lock().insert(id, Arc::new(session));
        Ok(Sandbox {
            space: self.space,
            id,
        })
    }
}

impl IntoFuture for Create {
    type Output = Result<Sandbox, CreateError>;
    type IntoFuture = std::pin::Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.start())
    }
}

struct Session {
    guest: AsyncMutex<Guest>,
    access: Arc<Access>,
    stop: CancellationToken,
    admission: Semaphore,
    _slot: OwnedSemaphorePermit,
}

/// A handle does not pin a deleted instance or implicitly destroy a live one.
#[derive(Clone, Debug)]
pub struct Sandbox {
    space: Space,
    id: SandboxId,
}

impl Sandbox {
    pub fn id(&self) -> SandboxId {
        self.id
    }

    fn session(&self) -> Option<Arc<Session>> {
        self.space.0.sessions.lock().get(&self.id).cloned()
    }

    pub async fn effective_policy(&self) -> Result<EffectivePolicy, PolicyError> {
        let session = self.session().ok_or(PolicyError::Deleted)?;
        session.access.current(&session.stop).await
    }

    pub async fn update_policy(&self, policy: Policy) -> Result<EffectivePolicy, PolicyError> {
        let session = self.session().ok_or(PolicyError::Deleted)?;
        session.access.replace(policy, &session.stop).await
    }

    /// One active invocation and at most one waiter per sandbox. Cancelling
    /// after entry retires the instance: partially mutated state is not reusable.
    pub async fn invoke(&self, input: &[u8]) -> Result<Vec<u8>, ExecutionError> {
        if input.len() > MAX_MESSAGE {
            return Err(ExecutionError::MessageSize);
        }
        let session = self.session().ok_or(ExecutionError::Deleted)?;
        let _ticket = session
            .admission
            .try_acquire()
            .map_err(|_| ExecutionError::Busy)?;
        let mut guest = session.guest.lock().await;
        let mut guard = InFlight(Some(self));
        let output = tokio::select! {
            biased;
            () = session.stop.cancelled() => return Err(ExecutionError::Deleted),
            result = guest.invoke(input) => result?,
        };
        guard.0 = None;
        Ok(output)
    }

    fn retire(&self) -> Option<Arc<Session>> {
        let session = self.space.0.sessions.lock().remove(&self.id)?;
        session.stop.cancel();
        Some(session)
    }

    /// Stop admission immediately and wait for active guest work to unwind.
    pub async fn delete(&self) {
        if let Some(session) = self.retire() {
            // Wait until a pending host call and the invocation future are dropped.
            drop(session.guest.lock().await);
        }
    }
}

struct InFlight<'a>(Option<&'a Sandbox>);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if let Some(sandbox) = self.0 {
            sandbox.retire();
        }
    }
}
