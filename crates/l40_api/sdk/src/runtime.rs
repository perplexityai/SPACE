use std::sync::Arc;
use std::time::Duration;

use pplx_space_byte_size::MemorySize;
use tokio::time::timeout;
use wasmtime::component::{Component, Linker, TypedFunc};
use wasmtime::{Store, StoreLimits, StoreLimitsBuilder};

use crate::{Access, MAX_MESSAGE};

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub memory: MemorySize,
    pub fuel: u64,
    pub deadline: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            memory: MemorySize::mib(64).expect("valid memory size"),
            fuel: 10_000_000,
            deadline: Duration::from_secs(5),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    #[error("sandbox was deleted")]
    Deleted,
    #[error("invocation queue is full")]
    Busy,
    #[error("message exceeds 1 MiB")]
    MessageSize,
    #[error("memory size exceeds addressable memory")]
    Memory,
    #[error("execution deadline expired")]
    Deadline(#[from] tokio::time::error::Elapsed),
    #[error("component execution failed: {0}")]
    Component(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl From<wasmtime::Error> for ExecutionError {
    fn from(error: wasmtime::Error) -> Self {
        Self::Component(error.into())
    }
}

struct Host {
    resources: StoreLimits,
    // Initializers have no network authority.
    access: Option<Arc<Access>>,
}

pub(super) struct Guest {
    store: Store<Host>,
    entry: TypedFunc<(Vec<u8>,), (Vec<u8>,)>,
    limits: Limits,
}

impl Guest {
    pub async fn new(
        component: &Component,
        limits: Limits,
        access: Arc<Access>,
    ) -> Result<Self, ExecutionError> {
        let engine = component.engine();
        let mut linker = Linker::<Host>::new(engine);
        linker.root().func_wrap_async("get", |ctx, (): ()| {
            Box::new(async move {
                let result = match &ctx.data().access {
                    Some(access) => access.get().await,
                    None => Err(403),
                };
                Ok((result,))
            })
        })?;
        let resources = StoreLimitsBuilder::new()
            .memory_size(
                usize::try_from(limits.memory.as_bytes()).map_err(|_| ExecutionError::Memory)?,
            )
            .memories(1)
            .instances(16)
            .tables(4)
            .table_elements(16_384)
            .trap_on_grow_failure(true)
            .build();
        let mut store = Store::new(
            engine,
            Host {
                resources,
                access: None,
            },
        );
        store.limiter(|host| &mut host.resources);
        store.set_fuel(limits.fuel)?;
        store.fuel_async_yield_interval(Some(32_768))?;
        let instance = timeout(
            limits.deadline,
            linker.instantiate_async(&mut store, component),
        )
        .await??;
        let entry = instance.get_typed_func(&mut store, "invoke")?;
        store.data_mut().access = Some(access);
        Ok(Self {
            store,
            entry,
            limits,
        })
    }

    pub async fn invoke(&mut self, request: &[u8]) -> Result<Vec<u8>, ExecutionError> {
        self.store.set_fuel(self.limits.fuel)?;
        let (output,) = timeout(
            self.limits.deadline,
            self.entry.call_async(&mut self.store, (request.to_vec(),)),
        )
        .await??;
        if output.len() > MAX_MESSAGE {
            return Err(ExecutionError::MessageSize);
        }
        Ok(output)
    }
}
