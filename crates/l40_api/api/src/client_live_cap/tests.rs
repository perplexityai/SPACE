use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::time::Duration;

use pplx_space_accounts::ClientId;
use pplx_space_feature_flags::FeatureFlagClient;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;
use sqlx::postgres::PgPoolOptions;

use super::*;
use crate::controllers::substrate::{ActivationClientAttribution, Substrate};
use pplx_space_db_test_fixtures::try_redis_url;
use pplx_space_sandbox_admission_store::PendingTiming;

fn id(value: &str) -> ClientId {
    ClientId::parse(value).expect("valid id")
}

fn cap(value: u64) -> Option<NonZeroU64> {
    NonZeroU64::new(value)
}

fn config(per_client: Option<NonZeroU64>, unknown: Option<NonZeroU64>) -> ClientLiveCapConfig {
    ClientLiveCapConfig {
        per_client,
        unknown,
        per_client_memory_mib: None,
        unknown_memory_mib: None,
        known_clients: BTreeSet::from(["alpha".to_string()]),
        concurrency_overrides_active: true,
        redis_url: None,
    }
}

fn lazy_pool() -> sqlx::PgPool {
    // Counting never touches Postgres; a lazy pool keeps these Docker-free
    // apart from Redis.
    PgPoolOptions::new()
        .connect_lazy("postgres://unused@localhost/unused")
        .expect("lazy pool builds without connecting")
}

const TIMING: PendingTiming = PendingTiming {
    ttl: Duration::from_secs(30),
    grace: Duration::from_secs(60),
};

/// A cap over `substrate` with its pending set under a prefix of its own.
fn live_cap(
    substrate: Substrate,
    url: &str,
    config: ClientLiveCapConfig,
    timing: PendingTiming,
) -> ClientLiveCap {
    ClientLiveCap::with_config(
        substrate,
        ClientLiveCapConfig {
            redis_url: Some(url.to_string()),
            ..config
        },
        FeatureFlagClient::disabled(),
    )
    .isolated(&uuid::Uuid::now_v7().simple().to_string(), timing)
}

#[cfg(feature = "kubernetes")]
mod kubernetes_substrate {
    use axum::http::{Request, Response};
    use k8s_openapi::api::core::v1::Pod;
    use kube::client::{Body, ClientBuilder};
    use pplx_space_sandbox_pod::{
        SANDBOX_CLIENT_ID_LABEL, SANDBOX_ID_ANNOTATION, SANDBOX_MEMORY_MIB_ANNOTATION,
    };

    use super::*;
    use crate::controllers::substrate::kubernetes::KubernetesSubstrate;

    type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

    /// A running sandbox pod for `sandbox`, labeled with `client`.
    pub(super) fn labeled_pod(sandbox: SandboxId, client: &str) -> Pod {
        labeled_pod_with_memory(sandbox, client, None)
    }

    /// A running sandbox pod for `sandbox`, labeled with `client` and optional
    /// declared memory in MiB.
    pub(super) fn labeled_pod_with_memory(
        sandbox: SandboxId,
        client: &str,
        memory_mib: Option<u64>,
    ) -> Pod {
        let mut annotations = serde_json::Map::new();
        annotations.insert(
            SANDBOX_ID_ANNOTATION.to_string(),
            serde_json::Value::String(sandbox.to_string()),
        );
        if let Some(memory_mib) = memory_mib {
            annotations.insert(
                SANDBOX_MEMORY_MIB_ANNOTATION.to_string(),
                serde_json::Value::String(memory_mib.to_string()),
            );
        }
        serde_json::from_value(serde_json::json!({
            "metadata": {
                "name": format!("sandbox-{sandbox}"),
                "namespace": "space",
                "labels": { SANDBOX_CLIENT_ID_LABEL: client },
                "annotations": annotations,
            },
            "spec": { "containers": [] },
            "status": { "phase": "Running" },
        }))
        .expect("valid pod")
    }

    /// A Kubernetes substrate whose warm reflector shows exactly `pods`.
    pub(super) fn seeded(pods: Vec<Pod>) -> KubernetesSubstrate {
        let service = tower::service_fn(|_req: Request<Body>| async {
            Ok::<_, BoxError>(Response::new(Body::from(Vec::new())))
        });
        let client = ClientBuilder::new(service, "space").build();
        KubernetesSubstrate::with_seeded_caches(lazy_pool(), client, 1, pods)
    }

    pub(super) fn substrate(pods: Vec<Pod>) -> Substrate {
        Substrate::from_kubernetes(seeded(pods))
    }
}

#[cfg(feature = "kubernetes")]
use kubernetes_substrate::{labeled_pod, labeled_pod_with_memory, substrate as kubernetes};

#[cfg(feature = "kubernetes")]
/// Wait for a dropped reservation's background release to land: `client`
/// activating `sandbox` passes the read-only pre-check once it has.
async fn until_under_cap(cap: &ClientLiveCap, client: &ClientId, sandbox: SandboxId) {
    for _ in 0..100 {
        if cap.precheck(client, sandbox).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{client} stayed at its cap");
}

/// The pending set covers admissions the reflector hasn't seen yet: with no
/// pod visible anywhere, a client still can't be admitted past its cap.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn the_pending_set_counts_admissions_the_reflector_has_not_seen() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, config(cap(2), None), TIMING);
    let alpha = id("alpha");
    let first = cap.reserve(&alpha, SandboxId::new()).await?;
    let second = cap.reserve(&alpha, SandboxId::new()).await?;
    assert!(first.is_some() && second.is_some(), "under the cap");
    let refusal = cap
        .reserve(&alpha, SandboxId::new())
        .await
        .expect_err("two pending admissions fill a cap of two");
    assert!(refusal.message.contains("\"alpha\""), "{}", refusal.message);
    assert!(refusal.retry_after >= Duration::from_secs(5));
    // Another client's cap is its own.
    assert!(
        cap.reserve(&id("unlisted"), SandboxId::new())
            .await?
            .is_none()
    );
    Ok(())
}

/// A sandbox both pending and visible to the reflector counts once.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_pending_sandbox_the_reflector_shows_counts_once() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let seen = SandboxId::new();
    let cap = live_cap(
        kubernetes(vec![labeled_pod(seen, "alpha")]),
        &url,
        config(cap(2), None),
        TIMING,
    );
    let alpha = id("alpha");
    let _seen = cap.reserve(&alpha, seen).await?.expect("its own sandbox");
    let _second = cap
        .reserve(&alpha, SandboxId::new())
        .await?
        .expect("one sandbox held, counted once");
    cap.reserve(&alpha, SandboxId::new())
        .await
        .expect_err("now at the cap");
    Ok(())
}

/// A running sandbox is never refused (RFC Decision 6): a client at its cap
/// can still reach or replace a sandbox it holds, by reservation and by the
/// pre-check alike, while a new one is refused.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_running_sandbox_is_never_refused() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (held, other) = (SandboxId::new(), SandboxId::new());
    let cap = live_cap(
        kubernetes(vec![
            labeled_pod(held, "alpha"),
            labeled_pod(other, "alpha"),
        ]),
        &url,
        config(cap(2), None),
        TIMING,
    );
    let alpha = id("alpha");
    cap.precheck(&alpha, held)
        .await
        .expect("a held sandbox passes");
    let reached = cap
        .reserve(&alpha, held)
        .await
        .expect("a held sandbox is admitted");
    assert!(reached.is_some());
    let fresh = SandboxId::new();
    cap.precheck(&alpha, fresh)
        .await
        .expect_err("a new one is at the cap");
    cap.reserve(&alpha, fresh)
        .await
        .expect_err("a new one is at the cap");
    Ok(())
}

/// With attribution off no pod carries a client label, so the cap admits
/// rather than counting only the last half minute's admissions.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn attribution_off_admits_without_counting() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let mut substrate = kubernetes_substrate::seeded(vec![labeled_pod(SandboxId::new(), "alpha")]);
    substrate.k8s.activation_client_attribution = ActivationClientAttribution::Disabled;
    let cap = live_cap(
        Substrate::from_kubernetes(substrate),
        &url,
        config(cap(1), None),
        TIMING,
    );
    let alpha = id("alpha");
    for _ in 0..3 {
        assert!(cap.reserve(&alpha, SandboxId::new()).await?.is_none());
    }
    cap.precheck(&alpha, SandboxId::new()).await?;
    Ok(())
}

/// A stale pod cache never refuses on its frozen index, which may still hold
/// sandboxes the client deleted; the pending set alone bounds the admissions.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_stale_pod_cache_caps_by_the_pending_set_alone() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let frozen = kubernetes_substrate::seeded(vec![
        labeled_pod(SandboxId::new(), "alpha"),
        labeled_pod(SandboxId::new(), "alpha"),
    ]);
    frozen.mark_pod_watch_error_for_test();
    let cap = live_cap(
        Substrate::from_kubernetes(frozen),
        &url,
        config(cap(2), None),
        TIMING,
    );
    let alpha = id("alpha");
    let _first = cap
        .reserve(&alpha, SandboxId::new())
        .await?
        .expect("the frozen pods don't count");
    let _second = cap
        .reserve(&alpha, SandboxId::new())
        .await?
        .expect("one pending, under the cap");
    cap.reserve(&alpha, SandboxId::new())
        .await
        .expect_err("two pending admissions fill a cap of two");
    Ok(())
}

/// Direct has no per-client inventory (it answers `Unsupported`), so admission
/// admits without reserving anything, however many it already admitted.
#[tokio::test]
async fn direct_admits_as_unknown() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let direct = Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(lazy_pool())
            .with_activation_client_attribution(ActivationClientAttribution::Enabled),
    );
    let cap = live_cap(direct, &url, config(cap(1), None), TIMING);
    let alpha = id("alpha");
    for _ in 0..3 {
        assert!(cap.reserve(&alpha, SandboxId::new()).await?.is_none());
    }
    cap.precheck(&alpha, SandboxId::new()).await?;
    Ok(())
}

/// A failed attempt uncounts only itself: with two attempts sharing one
/// sandbox's member, dropping one keeps the sandbox counted, and dropping
/// the last releases it.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_failed_attempt_never_uncounts_a_sibling() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, config(cap(1), None), TIMING);
    let alpha = id("alpha");
    let shared = SandboxId::new();
    let first = cap.reserve(&alpha, shared).await?.expect("admitted");
    let sibling = cap.reserve(&alpha, shared).await?.expect("its own sandbox");
    drop(first);
    let probe = SandboxId::new();
    tokio::time::sleep(Duration::from_millis(200)).await;
    cap.precheck(&alpha, probe)
        .await
        .expect_err("the sibling still holds the member");
    drop(sibling);
    until_under_cap(&cap, &alpha, probe).await;
    Ok(())
}

/// A kept member covers the watch delay and then lapses on its own; a
/// teardown forgets it at once.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_kept_member_lapses_after_its_ttl_or_when_forgotten() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let short = PendingTiming {
        ttl: Duration::from_secs(1),
        grace: Duration::from_secs(1),
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, config(cap(1), None), short);
    let alpha = id("alpha");
    cap.reserve(&alpha, SandboxId::new())
        .await?
        .expect("admitted")
        .keep();
    let probe = SandboxId::new();
    cap.precheck(&alpha, probe)
        .await
        .expect_err("kept member counts");
    tokio::time::sleep(Duration::from_millis(1300)).await;
    cap.precheck(&alpha, probe)
        .await
        .expect("lapsed after its TTL");

    let torn_down = SandboxId::new();
    cap.reserve(&alpha, torn_down)
        .await?
        .expect("admitted")
        .keep();
    cap.precheck(&alpha, probe)
        .await
        .expect_err("kept member counts");
    let teardown = cap.teardown_snapshot(torn_down).await;
    cap.forget(teardown).await;
    cap.precheck(&alpha, probe).await.expect("forgotten");
    Ok(())
}

/// Once a pod may exist, dropping the reservation (a failure after the
/// substrate call) leaves the member to lapse rather than uncounting a pod
/// the reflectors haven't shown yet.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_reservation_whose_pod_may_exist_lapses_when_dropped() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let short = PendingTiming {
        ttl: Duration::from_secs(1),
        grace: Duration::from_secs(1),
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, config(cap(1), None), short);
    let alpha = id("alpha");
    let probe = SandboxId::new();
    let mut reservation = cap
        .reserve(&alpha, SandboxId::new())
        .await?
        .expect("admitted");
    reservation.pod_may_exist();
    drop(reservation);
    tokio::time::sleep(Duration::from_millis(200)).await;
    cap.precheck(&alpha, probe)
        .await
        .expect_err("the dropped member still counts");
    tokio::time::sleep(Duration::from_millis(1300)).await;
    cap.precheck(&alpha, probe)
        .await
        .expect("lapsed after its TTL");

    // Undone, the drop releases at once again.
    let mut reservation = cap
        .reserve(&alpha, SandboxId::new())
        .await?
        .expect("admitted");
    reservation.pod_may_exist();
    reservation.no_pod_yet();
    drop(reservation);
    // Well inside the 1 s TTL, so only a release, not a lapse, frees it.
    tokio::time::sleep(Duration::from_millis(200)).await;
    cap.precheck(&alpha, probe).await.expect("released at once");
    Ok(())
}

/// A warm hit moves the create's member to the adopted sandbox: the planned
/// id stops counting and the adopted one starts.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_swapped_member_counts_under_the_adopted_sandbox() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, config(cap(1), None), TIMING);
    let alpha = id("alpha");
    let (planned, adopted) = (SandboxId::new(), SandboxId::new());
    let mut create = cap.reserve(&alpha, planned).await?.expect("admitted");
    create.swap(adopted).await;
    assert_eq!(create.sandbox(), adopted);
    cap.precheck(&alpha, adopted)
        .await
        .expect("its own sandbox");
    cap.precheck(&alpha, planned)
        .await
        .expect_err("the planned id no longer counts as its own");
    create.keep();
    Ok(())
}

/// Unlisted ids share `unknown`'s cap through the pending set's registry, and
/// a listed id with no per-client default isn't capped at all.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn unlisted_ids_share_the_unknown_cap() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, config(None, cap(1)), TIMING);
    let _gamma = cap
        .reserve(&id("gamma"), SandboxId::new())
        .await?
        .expect("admitted");
    cap.reserve(&id("delta"), SandboxId::new())
        .await
        .expect_err("gamma's pending sandbox fills unknown's cap");
    cap.reserve(&ClientId::unknown(), SandboxId::new())
        .await
        .expect_err("so does a caller that sent no id");
    assert!(cap.reserve(&id("alpha"), SandboxId::new()).await?.is_none());
    assert!(
        cap.reserve(&ClientId::native(), SandboxId::new())
            .await?
            .is_none()
    );
    Ok(())
}

/// A Redis error admits: the cap is a guardrail, never a create-path SPOF.
/// The client is already at its cap of one, so only failing open admits.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_redis_error_admits() -> TestResult {
    let cap = live_cap(
        kubernetes(vec![labeled_pod(SandboxId::new(), "alpha")]),
        "redis://127.0.0.1:1",
        config(cap(1), cap(1)),
        TIMING,
    );
    assert!(cap.reserve(&id("alpha"), SandboxId::new()).await?.is_none());
    cap.precheck(&id("alpha"), SandboxId::new()).await?;
    Ok(())
}

/// The cap reads the flag through the feature-flag client, gated on the env
/// defaults.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn the_cap_reads_live_overrides_from_the_quotas_flag() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let cap = ClientLiveCap::with_config(
        kubernetes(Vec::new()),
        ClientLiveCapConfig {
            redis_url: Some(url.to_string()),
            ..config(cap(5), None)
        },
        FeatureFlagClient::fixed_json([(
            pplx_space_feature_flags::SPACE_API_CLIENT_CONCURRENCY_QUOTAS_FLAG.key(),
            serde_json::json!({ "live": { "alpha": 1 } }),
        )]),
    )
    .isolated(&uuid::Uuid::now_v7().simple().to_string(), TIMING);
    let alpha = id("alpha");
    let _held = cap
        .reserve(&alpha, SandboxId::new())
        .await?
        .expect("admitted");
    cap.reserve(&alpha, SandboxId::new())
        .await
        .expect_err("the flag lowered alpha's cap to one");
    Ok(())
}

/// A teardown forgets only the entries it snapshotted before its substrate
/// call: a wake that reserves the same sandbox once the teardown commits (a
/// resume racing a suspend's cleanup) keeps counting.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_teardown_forgets_only_the_entries_it_snapshotted() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, config(cap(1), None), TIMING);
    let alpha = id("alpha");
    let suspended = SandboxId::new();
    cap.reserve(&alpha, suspended)
        .await?
        .expect("admitted")
        .keep();
    let teardown = cap.teardown_snapshot(suspended).await;
    let wake = cap
        .reserve(&alpha, suspended)
        .await?
        .expect("the same sandbox joins its count");
    cap.forget(teardown).await;
    cap.precheck(&alpha, SandboxId::new())
        .await
        .expect_err("the wake's entry still counts");
    drop(wake);
    until_under_cap(&cap, &alpha, SandboxId::new()).await;
    Ok(())
}

/// Each reservation's entry has its own expiry: another attempt's renewals
/// for the same sandbox don't keep a kept entry alive, so once that attempt
/// is released the sandbox stops counting.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_kept_entry_lapses_on_its_own_while_another_owner_renews() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let short = PendingTiming {
        ttl: Duration::from_secs(1),
        grace: Duration::from_secs(60),
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, config(cap(1), None), short);
    let alpha = id("alpha");
    let sandbox = SandboxId::new();
    cap.reserve(&alpha, sandbox)
        .await?
        .expect("admitted")
        .keep();
    let renewing = cap
        .reserve(&alpha, sandbox)
        .await?
        .expect("the same sandbox joins its count");
    tokio::time::sleep(Duration::from_millis(1300)).await;
    drop(renewing);
    // Bounded well inside a fresh TTL: with one expiry shared by both
    // owners, the renewals would keep the sandbox counted past it.
    let probe = SandboxId::new();
    let freed = tokio::time::timeout(Duration::from_millis(500), async {
        while cap.precheck(&alpha, probe).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(freed.is_ok(), "the kept entry lapsed on its own TTL");
    Ok(())
}

/// The optional memory cap admits at the limit, refuses over the limit with a
/// message naming the memory cap and the same retry floor, sums mixed visible
/// and pending sizes including the incoming create's own size, and charges the
/// documented fallback when memory is omitted.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn memory_cap_sums_mixed_sizes_admits_at_limit_and_refuses_over() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let visible_large = SandboxId::new();
    let visible_unannotated = SandboxId::new();
    let seen_and_pending = SandboxId::new();
    let pods = vec![
        labeled_pod_with_memory(visible_large, "alpha", Some(2048)),
        // Unannotated pod falls back to DEFAULT_LIVE_CAP_MEMORY_MIB (1024 MiB).
        labeled_pod(visible_unannotated, "alpha"),
        // Also reserved below: must not be double-counted.
        labeled_pod_with_memory(seen_and_pending, "alpha", Some(512)),
    ];
    let cfg = ClientLiveCapConfig {
        per_client_memory_mib: cap(6144),
        ..config(None, None)
    };
    let cap = live_cap(kubernetes(pods), &url, cfg, TIMING);
    let alpha = id("alpha");

    // Visible total without `seen_and_pending`: 2048 + 1024 = 3072 MiB.
    // Reserve `seen_and_pending` (512 MiB): total = 3584 MiB <= 6144.
    let _seen = cap
        .reserve_with_memory(&alpha, seen_and_pending, Some(512))
        .await?
        .expect("visible + pending sandbox admitted");

    // Pending-only 1536 MiB: total = 3584 + 1536 = 5120 MiB <= 6144.
    let _pending = cap
        .reserve_with_memory(&alpha, SandboxId::new(), Some(1536))
        .await?
        .expect("pending mixed-size sandbox admitted");

    // Incoming 1025 MiB: 5120 + 1025 = 6145 > 6144 -> refused.
    let refusal = cap
        .reserve_with_memory(&alpha, SandboxId::new(), Some(1025))
        .await
        .expect_err("over memory cap must refuse");
    assert!(
        refusal.message.contains("memory cap") && refusal.message.contains("6144 MiB"),
        "unexpected refusal message: {}",
        refusal.message
    );
    assert!(refusal.retry_after >= Duration::from_secs(5));

    // Precheck also includes the incoming create's size.
    cap.precheck_with_memory(&alpha, SandboxId::new(), Some(1024))
        .await
        .expect("exact limit passes precheck");
    let precheck_refusal = cap
        .precheck_with_memory(&alpha, SandboxId::new(), Some(1025))
        .await
        .expect_err("over limit fails precheck");
    assert!(
        precheck_refusal.message.contains("memory cap"),
        "{}",
        precheck_refusal.message
    );

    // Incoming omitted memory charges DEFAULT_LIVE_CAP_MEMORY_MIB (1024 MiB):
    // 5120 + 1024 = 6144 == 6144 -> admitted at exact limit.
    let _at_limit = cap
        .reserve_with_memory(&alpha, SandboxId::new(), None)
        .await?
        .expect("exact limit with omitted memory must admit");

    // Any further sandbox (even 1 MiB) is now over the limit.
    cap.reserve_with_memory(&alpha, SandboxId::new(), Some(1))
        .await
        .expect_err("over limit after filling to exact cap");
    Ok(())
}

/// When the memory cap is unset, only the count cap applies regardless of
/// declared memory sizes; when both are set, whichever limit is reached first
/// refuses.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn unset_memory_cap_uses_count_only_and_combined_caps_enforce_both() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let alpha = id("alpha");

    // Memory cap unset: huge declared memory sizes still admit up to count cap.
    let count_only = live_cap(kubernetes(Vec::new()), &url, config(cap(2), None), TIMING);
    let _a = count_only
        .reserve_with_memory(&alpha, SandboxId::new(), Some(65536))
        .await?
        .expect("first admitted");
    let _b = count_only
        .reserve_with_memory(&alpha, SandboxId::new(), Some(65536))
        .await?
        .expect("second admitted");
    let count_refusal = count_only
        .reserve_with_memory(&alpha, SandboxId::new(), Some(512))
        .await
        .expect_err("third hits count cap");
    assert!(
        !count_refusal.message.contains("memory cap"),
        "expected count-cap message, got: {}",
        count_refusal.message
    );

    // Both caps set (count=4, memory=4096 MiB): two 2048 MiB sandboxes hit the
    // memory cap before the count cap.
    let both_cfg = ClientLiveCapConfig {
        per_client_memory_mib: cap(4096),
        ..config(cap(4), None)
    };
    let both = live_cap(kubernetes(Vec::new()), &url, both_cfg, TIMING);
    let _m1 = both
        .reserve_with_memory(&alpha, SandboxId::new(), Some(2048))
        .await?
        .expect("first 2048 MiB admitted");
    let _m2 = both
        .reserve_with_memory(&alpha, SandboxId::new(), Some(2048))
        .await?
        .expect("second 2048 MiB admitted at exact memory cap");
    let mem_refusal = both
        .reserve_with_memory(&alpha, SandboxId::new(), Some(512))
        .await
        .expect_err("third hits memory cap before count cap");
    assert!(
        mem_refusal.message.contains("memory cap"),
        "{}",
        mem_refusal.message
    );
    Ok(())
}

/// Swapping a planned sandbox id to an adopted warm-pool sandbox preserves its
/// declared memory weight in the pending set.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn swap_preserves_pending_memory_weight() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let cfg = ClientLiveCapConfig {
        per_client_memory_mib: cap(4096),
        ..config(None, None)
    };
    let cap = live_cap(kubernetes(Vec::new()), &url, cfg, TIMING);
    let alpha = id("alpha");
    let planned = SandboxId::new();
    let adopted = SandboxId::new();

    let mut reservation = cap
        .reserve_with_memory(&alpha, planned, Some(3072))
        .await?
        .expect("3072 MiB admitted");
    reservation.swap(adopted).await;

    // `adopted` now holds the pending reservation (so checking `adopted` itself
    // counts 0 other MiB + 3072 <= 4096; a no-op swap would still count
    // `planned`'s 3072 MiB and refuse 3072 + 3072 > 4096).
    cap.precheck_with_memory(&alpha, adopted, Some(3072))
        .await
        .expect("adopted must now hold the swapped pending reservation");
    // `planned` is no longer pending, so `adopted`'s 3072 MiB counts against it
    // (3072 + 1025 = 4097 > 4096 refuses; a no-op swap would exclude `planned`
    // as already pending, and a dropped weight would fall back to 1024 + 1025).
    cap.precheck_with_memory(&alpha, planned, Some(1025))
        .await
        .expect_err("swapped sandbox must retain its 3072 MiB weight under adopted");
    cap.precheck_with_memory(&alpha, planned, Some(1024))
        .await
        .expect("3072 + 1024 == 4096 fits");
    Ok(())
}

/// When count and memory resolve to different client buckets (for example,
/// `unknown` count cap 2 + per-client memory cap with `live_memory_mib.beta`,
/// or the reverse), `reserve_with_memory` and `precheck_with_memory` enforce
/// both scopes independently.
#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn separate_count_and_memory_scopes_enforce_both_caps() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let quotas = pplx_space_feature_flags::SPACE_API_CLIENT_CONCURRENCY_QUOTAS_FLAG.key();
    let flags = FeatureFlagClient::fixed_json([(
        quotas,
        serde_json::json!({
            "live": { "beta": 5 },
            "live_memory_mib": { "beta": 4096 },
        }),
    )]);

    // Direction 1: unknown count cap 2 + per-client memory cap (no per-client
    // count cap). `beta` has its own 4096 MiB memory cap, and still shares the
    // `unknown` count cap of 2 with `gamma`.
    let cap_count_unknown = ClientLiveCap::with_config(
        kubernetes(Vec::new()),
        ClientLiveCapConfig {
            per_client: None,
            unknown: cap(2),
            per_client_memory_mib: cap(8192),
            unknown_memory_mib: None,
            known_clients: BTreeSet::new(),
            concurrency_overrides_active: true,
            redis_url: Some(url.clone()),
        },
        flags.clone(),
    )
    .isolated(&uuid::Uuid::now_v7().simple().to_string(), TIMING);

    let beta = id("beta");
    let gamma = id("gamma");
    let _g1 = cap_count_unknown
        .reserve_with_memory(&gamma, SandboxId::new(), Some(512))
        .await?
        .expect("gamma 1 admitted (unknown count 1/2)");
    let _b1 = cap_count_unknown
        .reserve_with_memory(&beta, SandboxId::new(), Some(512))
        .await?
        .expect("beta 1 admitted (unknown count 2/2, beta mem 512/4096)");
    // Third sandbox for `beta` fits its 4096 MiB memory cap, but hits the
    // shared `unknown` count cap of 2.
    cap_count_unknown
        .precheck_with_memory(&beta, SandboxId::new(), Some(512))
        .await
        .expect_err("beta must still be held to the shared unknown count cap of 2");
    cap_count_unknown
        .reserve_with_memory(&beta, SandboxId::new(), Some(512))
        .await
        .expect_err("beta reserve must still be refused by the shared unknown count cap of 2");

    // Direction 2 (reverse): per-client count cap + unknown memory cap (no
    // per-client memory cap). `beta` has its own count cap of 5, and still
    // shares the `unknown` memory cap of 2048 MiB with `gamma`.
    let cap_mem_unknown = ClientLiveCap::with_config(
        kubernetes(Vec::new()),
        ClientLiveCapConfig {
            per_client: cap(10),
            unknown: None,
            per_client_memory_mib: None,
            unknown_memory_mib: cap(2048),
            known_clients: BTreeSet::new(),
            concurrency_overrides_active: true,
            redis_url: Some(url),
        },
        flags,
    )
    .isolated(&uuid::Uuid::now_v7().simple().to_string(), TIMING);

    let _g_mem = cap_mem_unknown
        .reserve_with_memory(&gamma, SandboxId::new(), Some(1536))
        .await?
        .expect("gamma 1536 MiB admitted (unknown mem 1536/2048)");
    // `beta` is well under its own count cap of 5, but 1536 + 1024 > 2048 MiB
    // in the shared `unknown` memory bucket.
    cap_mem_unknown
        .precheck_with_memory(&beta, SandboxId::new(), Some(1024))
        .await
        .expect_err("beta must still be held to the shared unknown memory cap of 2048 MiB");
    cap_mem_unknown
        .reserve_with_memory(&beta, SandboxId::new(), Some(1024))
        .await
        .expect_err("beta reserve must be refused by the shared unknown memory cap");
    let _b_fits = cap_mem_unknown
        .reserve_with_memory(&beta, SandboxId::new(), Some(512))
        .await?
        .expect("1536 + 512 == 2048 MiB fits");
    Ok(())
}
