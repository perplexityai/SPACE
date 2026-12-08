//! Compiled execution-environment kernel metadata for Direct placement.

use std::{collections::BTreeMap, sync::LazyLock};

use pplx_space_cpu_arch::Arch;
use pplx_space_execution_catalog::catalog::{CompiledEnvironment, InitialEnvironment};
use pplx_space_execution_spec::ArtifactComponentKind;
use pplx_space_node_registration_store::direct::placement_candidates::{
    self, EnvironmentCatalogBinds, GatedCandidateRow, PullOnCreateBinds,
};
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_substrate_placement::environment_placement::{
    BindingScope, EnvironmentPlacementGate, snapshot_original_work_environment,
    snapshot_original_work_kernel_digest,
};

use super::SubstrateKind;

struct CachedCatalog {
    environment_refs: Vec<String>,
    runtime_digests: Vec<String>,
    stock_kernel_digests: Vec<Option<String>>,
    allows_pinned_kernels: Vec<bool>,
}

static CATALOG: LazyLock<CachedCatalog> = LazyLock::new(|| {
    let mut defs = BTreeMap::new();
    for arch in [Arch::X86_64, Arch::Aarch64] {
        if let Ok(initial) = InitialEnvironment::for_architecture(arch)
            && let Ok(def) = initial.definition()
        {
            let rt_digest = initial.release().digest().to_string();
            defs.insert(def.reference().to_string(), (def, rt_digest));
        }
        if let Ok(environments) = CompiledEnvironment::cached_for_architecture(arch) {
            for env in environments {
                let def = env.definition().clone();
                let rt_digest = env.release().digest().to_string();
                defs.insert(def.reference().to_string(), (def, rt_digest));
            }
        }
    }

    let (mut environment_refs, mut runtime_digests) = (Vec::new(), Vec::new());
    let (mut stock_kernel_digests, mut allows_pinned_kernels) = (Vec::new(), Vec::new());
    for (reference, (def, runtime_digest)) in defs {
        let Ok(req) = def.execution_requirements() else {
            continue;
        };
        let stock_kernel = req
            .components()
            .iter()
            .find(|c| c.kind == ArtifactComponentKind::Kernel)
            .and_then(|c| c.digest.map(|d| d.to_string()));
        let allows_pinned = def.allows_pinned_guest_kernel();
        environment_refs.push(reference);
        runtime_digests.push(runtime_digest);
        stock_kernel_digests.push(stock_kernel);
        allows_pinned_kernels.push(allows_pinned);
    }
    CachedCatalog {
        environment_refs,
        runtime_digests,
        stock_kernel_digests,
        allows_pinned_kernels,
    }
});

pub(super) fn catalog_binds() -> EnvironmentCatalogBinds<'static> {
    EnvironmentCatalogBinds {
        environment_refs: &CATALOG.environment_refs,
        runtime_digests: &CATALOG.runtime_digests,
        stock_kernel_digests: &CATALOG.stock_kernel_digests,
        allows_pinned_kernels: &CATALOG.allows_pinned_kernels,
    }
}

pub(super) async fn pull_on_create_candidates(
    pool: &Db,
    gate: EnvironmentPlacementGate,
    template: &str,
    content_hash: Option<&str>,
    runtime: &str,
) -> Result<Vec<GatedCandidateRow>, DbError> {
    let catalog = catalog_binds();
    let refuse = gate.refuses();
    let unpinned = PullOnCreateBinds {
        runtime,
        managed_by: SubstrateKind::Space,
        build_environment: None,
        refuse,
        template,
        content_hash,
        release_environment: None,
        release_kernel_digest: None,
        catalog,
    };
    let Some(hash) = content_hash.filter(|_| gate.evaluates()) else {
        return placement_candidates::pull_on_create_worker_candidates(pool, unpinned).await;
    };
    match pull_on_create_in_snapshot(pool, template, hash, unpinned).await {
        Ok(rows) => Ok(rows),
        Err(error) if !refuse => {
            tracing::warn!(template, content_hash = hash, %error, "shadow pull snapshot failed; placing as off");
            placement_candidates::pull_on_create_worker_candidates(pool, unpinned).await
        }
        Err(error) => Err(error),
    }
}

async fn pull_on_create_in_snapshot(
    pool: &Db,
    template: &str,
    hash: &str,
    base: PullOnCreateBinds<'_>,
) -> Result<Vec<GatedCandidateRow>, DbError> {
    let mut tx = pool.begin_snapshot().await?;
    let rel_env =
        snapshot_original_work_environment(&mut tx, template, hash, BindingScope::Release).await?;
    let env = match &rel_env {
        Some(env) => Some(env.clone()),
        None => {
            snapshot_original_work_environment(
                &mut tx,
                template,
                hash,
                BindingScope::ReleaseOrHolders,
            )
            .await?
        }
    };
    let rel_kernel = snapshot_original_work_kernel_digest(&mut tx, template, hash).await?;
    let binds = PullOnCreateBinds {
        build_environment: env.as_deref(),
        release_environment: rel_env.as_deref(),
        release_kernel_digest: rel_kernel.as_deref(),
        ..base
    };
    let rows = placement_candidates::pull_on_create_worker_candidates(&mut tx, binds).await?;
    tx.commit().await?;
    Ok(rows)
}
