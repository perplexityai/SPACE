use super::*;
use crate::template_resolver::fake::FakeTemplateResolver;

/// A cache whose owner lookups are refused, with the resolver that refuses
/// them. Tests that supply their own fetch never reach it.
fn refusing_cache() -> (TemplateNetworkPolicyCache, Arc<FakeTemplateResolver>) {
    let templates = Arc::new(FakeTemplateResolver::refusing(Status::unavailable(
        "template-manager is outside this test",
    )));
    let cache = TemplateNetworkPolicyCache::new(
        tokio_util::sync::CancellationToken::new(),
        tokio_util::task::TaskTracker::new(),
        Arc::clone(&templates) as Arc<dyn crate::template_resolver::TemplateResolver>,
    );
    (cache, templates)
}

/// A Template Manager that serves `policy` as the template's default.
fn template_manager_serving(policy: &EffectiveNetworkPolicy) -> FakeTemplateResolver {
    let served = pplx_space_template_mgr_client::proto::GetTemplateResponse {
        network_policy: Some(network_policy_to_proto(&policy.policy)),
        network_policy_generation: policy.generation,
        network_policy_authority: policy.authority.as_proto_i32(),
        ..Default::default()
    };
    FakeTemplateResolver::new(move || Ok(tonic::Response::new(served.clone())))
}

fn cache_serving(
    policy: &EffectiveNetworkPolicy,
) -> (TemplateNetworkPolicyCache, Arc<FakeTemplateResolver>) {
    cache_with(template_manager_serving(policy))
}

fn cache_with(
    templates: FakeTemplateResolver,
) -> (TemplateNetworkPolicyCache, Arc<FakeTemplateResolver>) {
    let templates = Arc::new(templates);
    let cache = TemplateNetworkPolicyCache::new(
        tokio_util::sync::CancellationToken::new(),
        tokio_util::task::TaskTracker::new(),
        Arc::clone(&templates) as Arc<dyn crate::template_resolver::TemplateResolver>,
    );
    (cache, templates)
}

#[test]
fn legacy_policy_hash_is_stable() {
    assert_eq!(
        network_policy_hash(&NetworkPolicyV1::deny_all()),
        "dd5502196868b187f6af7595127426118377be9933dc8a666d2d2cc4debe5843"
    );
}

#[test]
fn policy_write_boundary_accepts_tls_interception_on() {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = pplx_space_net_common::TlsInterception::On;

    assert_eq!(
        network_policy_from_proto(&NetworkPolicyProto::from(&policy)).unwrap(),
        policy
    );
}

#[tokio::test(start_paused = true)]
async fn template_policy_refresh_uses_current_owner_across_local_changes_and_recreation() {
    use crate::db::PolicyAuthority::{Cluster, Local};
    for (first_authority, first_generation, next_authority, next_generation) in [
        (Cluster, 9, Cluster, 10),
        (Local, 0, Local, 0),   // Old template-manager local updates reuse zero.
        (Local, 9, Cluster, 1), // Delete/recreate legitimately changes authority.
    ] {
        let cache = refusing_cache().0;
        cache
            .get_or_fetch_with("seed", move |_| async move {
                Ok(EffectiveNetworkPolicy::new(
                    NetworkPolicyV1::deny_all(),
                    first_generation,
                    first_authority,
                    true,
                ))
            })
            .await
            .unwrap();
        let cached = cache
            .get_or_fetch_with("seed", |_| async {
                panic!("fresh owner policy must not refetch")
            })
            .await
            .unwrap();
        assert_eq!(cached.policy, NetworkPolicyV1::deny_all());

        tokio::time::advance(TEMPLATE_NETWORK_POLICY_CACHE_TTL).await;
        assert_eq!(
            cache
                .get_or_fetch_with("seed", |_| async {
                    Err(Status::unavailable("owner unavailable"))
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
        let updated = cache
            .get_or_fetch_with("seed", move |_| async move {
                Ok(EffectiveNetworkPolicy::new(
                    NetworkPolicyV1::allow_all(),
                    next_generation,
                    next_authority,
                    true,
                ))
            })
            .await
            .unwrap();
        assert_eq!(updated.policy, NetworkPolicyV1::allow_all());
        assert_eq!(updated.authority, next_authority);
        assert_eq!(updated.generation, next_generation);
        cache.task_tracker.close();
        cache.task_tracker.wait().await;
    }
}

/// Each row runs against a Template Manager that answers the policy read and
/// one that predates it, whose check is answered through the cache.
#[tokio::test(start_paused = true)]
async fn template_policy_hints_are_admission_requirements_not_cache_authority() {
    use crate::db::PolicyAuthority::{Cluster, Local};
    let rows = [
        (Cluster, 4, Cluster, 5, true, Some(tonic::Code::Unavailable)),
        (
            Cluster,
            5,
            Cluster,
            5,
            false,
            Some(tonic::Code::FailedPrecondition),
        ),
        (Cluster, 5, Cluster, 5, true, None),
        (Cluster, 6, Cluster, 5, false, None),
        (Local, 0, Cluster, 50, false, None),
        (Local, 0, Local, 0, true, None),
        (
            Local,
            0,
            Local,
            0,
            false,
            Some(tonic::Code::FailedPrecondition),
        ),
        (
            Cluster,
            5,
            Local,
            0,
            true,
            Some(tonic::Code::FailedPrecondition),
        ),
    ];
    for (
        reads,
        (source_authority, generation, hint_authority, hint_generation, matching, expected),
    ) in [true, false]
        .into_iter()
        .flat_map(|reads| rows.map(|row| (reads, row)))
    {
        let source = EffectiveNetworkPolicy::new(
            NetworkPolicyV1::deny_all(),
            generation,
            source_authority,
            true,
        );
        let mut template_manager = template_manager_serving(&source);
        if !reads {
            template_manager = template_manager
                .refusing_policy_reads(Status::unimplemented("predates the policy read"));
        }
        let (cache, templates) = cache_with(template_manager);
        cache
            .get_or_fetch_with("seed", move |_| async move { Ok(source) })
            .await
            .unwrap();
        let hint = EffectiveNetworkPolicy::new(
            if matching {
                NetworkPolicyV1::deny_all()
            } else {
                NetworkPolicyV1::allow_all()
            },
            hint_generation,
            hint_authority,
            true,
        );
        let admission = cache.require_hint("seed", &hint, true).await;
        // Admission returns the owner's answer, not the caller's hint.
        if let Ok(admitted) = &admission {
            let admitted = admitted
                .as_ref()
                .expect("an inheriting caller gets the owner's policy");
            assert_eq!(
                (admitted.generation, admitted.authority),
                (generation, source_authority)
            );
        }
        let admission_error = admission.err();
        // The hint is checked against one read of the owner's policy, or the
        // cached one, never a build lookup.
        assert_eq!(
            templates
                .lookups()
                .iter()
                .map(|lookup| lookup.channel)
                .collect::<Vec<_>>(),
            [crate::template_resolver::fake::LookupChannel::PolicyRead]
        );
        assert_eq!(admission_error.as_ref().map(|error| error.code()), expected);
        if let Some(error) = &admission_error {
            assert!(pplx_space_sbx_mgr_client::is_template_policy_dependency(
                error
            ));
        }
        if expected.is_some() && !reads {
            // Failed admission invalidates the lagging cache, so the next caller
            // can observe reconciliation instead of waiting for the TTL. A
            // fresh read is already what the cache holds.
            let fresh = cache
                .get_or_fetch_with("seed", |_| async {
                    Ok(EffectiveNetworkPolicy::new(
                        NetworkPolicyV1::deny_all(),
                        100,
                        Cluster,
                        true,
                    ))
                })
                .await
                .unwrap();
            assert_eq!(fresh.generation, 100);
        } else {
            let retained = cache
                .get_or_fetch_with("seed", |_| async {
                    panic!("a hint must not install a replacement policy")
                })
                .await
                .unwrap();
            assert_eq!(retained.policy, NetworkPolicyV1::deny_all());
            assert_eq!(retained.authority, source_authority);
            assert_eq!(retained.generation, generation);
        }
        cache.task_tracker.close();
        cache.task_tracker.wait().await;
    }
}

/// The hint is checked against the default Template Manager serves now, not
/// a cached copy that trails a change whose notification hasn't arrived: a
/// replaced local default is refused, and a switch to a local default
/// answers with it.
#[tokio::test(start_paused = true)]
async fn a_hint_is_checked_against_the_default_template_manager_serves_now() {
    use crate::db::PolicyAuthority::{Cluster, Local};
    let served = EffectiveNetworkPolicy::new(NetworkPolicyV1::allow_all(), 0, Local, true);
    for (cached, expected) in [
        (
            EffectiveNetworkPolicy::new(NetworkPolicyV1::deny_all(), 0, Local, true),
            Some(tonic::Code::FailedPrecondition),
        ),
        (
            EffectiveNetworkPolicy::new(NetworkPolicyV1::deny_all(), 5, Cluster, true),
            None,
        ),
    ] {
        let (cache, _templates) = cache_serving(&served);
        let hint = cached.clone();
        cache
            .get_or_fetch_with("seed", move |_| async move { Ok(cached) })
            .await
            .unwrap();

        let admission = cache.require_hint("seed", &hint, true).await;

        match expected {
            Some(code) => {
                let error = admission.expect_err("the cached default was replaced");
                assert_eq!(error.code(), code);
                assert!(pplx_space_sbx_mgr_client::is_template_policy_dependency(
                    &error
                ));
            }
            None => {
                let admitted = admission
                    .expect("a local default takes precedence over a cluster hint")
                    .expect("an inheriting caller gets the owner's policy");
                assert_eq!(admitted.policy_hash, served.policy_hash);
                assert_eq!(admitted.authority, Local);
            }
        }
        cache.task_tracker.close();
        cache.task_tracker.wait().await;
    }
}

/// A policy read Template Manager refuses, or one that outlasts the wait,
/// refuses the check with the dependency marker. Only a Template Manager
/// without the read, or without the template's settings, is asked through
/// the cache, which here holds the hint.
#[tokio::test(start_paused = true)]
async fn a_failed_policy_read_refuses_the_hint_check_without_the_cache() {
    let hint = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    for (templates, code) in [
        (
            FakeTemplateResolver::refusing(Status::unavailable("template-manager is restarting")),
            tonic::Code::Internal,
        ),
        (
            template_manager_serving(&hint).delaying_policy_reads(
                TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT + Duration::from_secs(1),
            ),
            tonic::Code::DeadlineExceeded,
        ),
    ] {
        let (cache, _templates) = cache_with(templates);
        let cached = hint.clone();
        cache
            .get_or_fetch_with("seed", move |_| async move { Ok(cached) })
            .await
            .unwrap();

        let error = cache
            .require_hint("seed", &hint, true)
            .await
            .expect_err("the read failed");

        assert_eq!(error.code(), code);
        assert!(pplx_space_sbx_mgr_client::is_template_policy_dependency(
            &error
        ));
        cache.task_tracker.close();
        cache.task_tracker.wait().await;
    }
}

/// An update watches change notifications from before its check until it
/// holds the wake lock. Its template's notification counts, another's
/// doesn't, and a watcher that fell too far behind to tell counts it too.
#[tokio::test]
async fn a_change_watcher_counts_its_templates_notifications_and_any_it_missed() {
    let cache = refusing_cache().0;
    let mut quiet = cache.watch_changes();
    let mut notified = cache.watch_changes();
    cache.template_changed("other").await;
    assert!(!quiet.changed("seed"));

    cache.template_changed("seed").await;
    assert!(notified.changed("seed"));
    // This one never sees its template's notification, only more of another's
    // than the channel holds.
    let mut behind = cache.watch_changes();
    for _ in 0..=TEMPLATE_NETWORK_POLICY_CHANGES_CAPACITY {
        cache.template_changed("other").await;
    }

    assert!(behind.changed("seed"));
    assert!(!cache.watch_changes().changed("seed"));
}

/// A fresh read becomes the cached default. One that a change notification
/// overtook may predate the change, so the check reads again, within the
/// same wait, and answers with that.
#[tokio::test(start_paused = true)]
async fn a_fresh_read_a_notification_overtook_is_read_again() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    for overtaken in [false, true] {
        let templates =
            template_manager_serving(&served).delaying_policy_reads(Duration::from_secs(2));
        let (cache, templates) = cache_with(templates);
        let check = tokio::spawn({
            let cache = cache.clone();
            let hint = served.clone();
            async move { cache.require_hint("seed", &hint, true).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        if overtaken {
            cache.template_changed("seed").await;
        }

        check.await.unwrap().expect("the read meets the hint");
        assert_eq!(
            templates.lookups().len(),
            if overtaken { 2 } else { 1 },
            "overtaken: {overtaken}"
        );

        let cached = cache
            .inner
            .lock()
            .await
            .cached
            .get("seed")
            .and_then(|cached| cached.policy.as_ref())
            .map(|policy| policy.generation);
        assert_eq!(cached, Some(5), "overtaken: {overtaken}");
    }
}

/// The gateway's lookups read the default without the build too, so the
/// default a check accepted is there for the gateway however long the build
/// takes to resolve.
#[tokio::test(start_paused = true)]
async fn the_gateway_resolves_a_default_without_waiting_for_the_build() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let templates = template_manager_serving(&served).delayed(Duration::from_secs(150));
    let (cache, _templates) = cache_with(templates);

    let policy = cache
        .get_or_fetch("seed")
        .await
        .expect("the read answers within the wait");

    assert_eq!(policy.generation, 5);
}

/// A failed read doesn't stop the gateway's lookup: GetTemplate, which
/// answered it before the read existed, still can.
#[tokio::test(start_paused = true)]
async fn a_failed_read_leaves_the_gateway_get_template() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let templates = template_manager_serving(&served)
        .refusing_policy_reads(Status::internal("settings read failed"));
    let (cache, _templates) = cache_with(templates);

    let policy = cache
        .get_or_fetch("seed")
        .await
        .expect("GetTemplate answers");

    assert_eq!(policy.generation, 5);
}

/// A lookup that asked Template Manager before a fresh read, and answers
/// after it, neither replaces the read's default nor answers its callers:
/// nothing orders the two answers, so they ask again. That includes a caller
/// that joined the lookup after overlapping reads left nothing cached.
#[tokio::test(start_paused = true)]
async fn an_older_lookup_answering_after_a_fresh_read_is_neither_kept_nor_used() {
    let allow = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::allow_all(),
        4,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let deny = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let (cache, _templates) = cache_serving(&deny);
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let lookup = tokio::spawn({
        let cache = cache.clone();
        let answer = allow.clone();
        async move {
            cache
                .get_or_fetch_with("seed", move |_| async move {
                    released.await.unwrap();
                    Ok(answer)
                })
                .await
        }
    });
    tokio::task::yield_now().await;

    cache
        .require_hint("seed", &deny, true)
        .await
        .expect("the read meets the hint");
    // An older read that answers now with the previous default.
    assert!(!cache.inner.lock().await.publish("seed", 0, allow.clone()));
    let late = tokio::spawn({
        let cache = cache.clone();
        let deny = deny.clone();
        async move {
            cache
                .get_or_fetch_with("seed", move |_| async move { Ok(deny) })
                .await
        }
    });
    tokio::task::yield_now().await;
    release.send(()).unwrap();
    for caller in [lookup, late] {
        let error = caller
            .await
            .unwrap()
            .expect_err("the lookup can't be ordered");
        assert_eq!(error.code(), tonic::Code::Unavailable);
    }

    let next = cache
        .get_or_fetch_with("seed", move |_| async move { Ok(deny) })
        .await
        .unwrap();
    assert_eq!(next.generation, 5);
}

/// Answers to lookups that overlapped are kept and used only in an order the
/// cache can tell: an answer replaces one written before it asked, matching
/// answers stand, and differing ones leave nothing cached.
#[tokio::test(start_paused = true)]
async fn overlapping_lookups_keep_a_default_only_in_an_order_the_cache_can_tell() {
    let allow = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::allow_all(),
        4,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let deny = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let cached = |state: &TemplateNetworkPolicyCacheState| {
        state
            .cached
            .get("seed")
            .and_then(|cached| cached.policy.as_ref())
            .map(|policy| policy.generation)
    };
    for (first, second) in [(&deny, &allow), (&allow, &deny)] {
        let mut state = TemplateNetworkPolicyCacheState::default();
        let (earlier, later) = (state.writes, state.writes);
        assert!(state.publish("seed", later, first.clone()));
        assert!(!state.publish("seed", earlier, second.clone()));
        assert_eq!(
            cached(&state),
            None,
            "{} then {}",
            first.generation,
            second.generation
        );

        let after = state.writes;
        assert!(state.publish("seed", after, second.clone()));
        assert_eq!(cached(&state), Some(second.generation));
    }

    let mut state = TemplateNetworkPolicyCacheState::default();
    let (earlier, later) = (state.writes, state.writes);
    assert!(state.publish("seed", later, deny.clone()));
    assert!(state.publish("seed", earlier, deny.clone()));
    assert_eq!(cached(&state), Some(5));
}

/// The cache stays bounded when every entry is younger than the read wait,
/// and a read that asked before an evicted entry was written is still
/// ordered against it.
#[tokio::test(start_paused = true)]
async fn eviction_stays_bounded_and_still_orders_reads() {
    let allow = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::allow_all(),
        4,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let deny = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let mut state = TemplateNetworkPolicyCacheState::default();
    let asked = state.writes;
    for i in 0..TEMPLATE_NETWORK_POLICY_CACHE_CAPACITY {
        assert!(state.publish(&format!("template-{i}"), asked, deny.clone()));
    }
    assert!(state.publish("overflow", state.writes, deny.clone()));
    assert_eq!(state.cached.len(), TEMPLATE_NETWORK_POLICY_CACHE_CAPACITY);
    assert!(!state.cached.contains_key("template-0"));
    assert!(!state.publish("template-0", asked, allow));
    assert_eq!(state.cached.len(), TEMPLATE_NETWORK_POLICY_CACHE_CAPACITY);
}

/// A notification and the invalidation it causes are one step: a watcher
/// that subscribed too late to see the notification can't read the entry
/// it invalidates.
#[tokio::test(start_paused = true)]
async fn a_watcher_that_misses_a_notification_cant_read_what_it_invalidated() {
    let (cache, _templates) = refusing_cache();
    let cached = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::allow_all(),
        4,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    cache
        .get_or_fetch_with("seed", move |_| async move { Ok(cached) })
        .await
        .unwrap();
    let state = cache.inner.lock().await;
    let notify = tokio::spawn({
        let cache = cache.clone();
        async move { cache.template_changed("seed").await }
    });
    tokio::task::yield_now().await;

    let mut changes = cache.watch_changes();
    let read_old_entry = state
        .cached
        .get("seed")
        .is_some_and(|cached| cached.policy.is_some());
    drop(state);
    notify.await.unwrap();

    assert!(changes.changed("seed") || !read_old_entry);
}

/// A read that gets the cache only as its wait ends doesn't ask Template
/// Manager for an answer it couldn't use.
#[tokio::test(start_paused = true)]
async fn a_read_that_gets_the_cache_as_its_wait_ends_doesnt_ask() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let (cache, templates) = cache_serving(&served);
    let state = cache.inner.lock().await;
    let check = tokio::spawn({
        let cache = cache.clone();
        async move { cache.require_hint("seed", &served, true).await }
    });
    tokio::task::yield_now().await;

    drop(state);
    tokio::time::advance(TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT).await;

    let error = check.await.unwrap().expect_err("the wait ran out");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(templates.lookups().is_empty(), "{:?}", templates.lookups());
}

/// Reads a notification overtook leave its boundary in place, so each
/// one's retry, which asks after the notification, is kept whatever the
/// others answer meanwhile.
#[tokio::test(start_paused = true)]
async fn reads_a_notification_overtook_dont_hold_back_each_others_retries() {
    let allow = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::allow_all(),
        4,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let deny = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let mut state = TemplateNetworkPolicyCacheState::default();
    assert!(state.publish("seed", state.writes, allow));
    let asked = state.writes;
    state.invalidate("seed");

    assert!(
        !state.publish("seed", asked, deny.clone()),
        "the first read"
    );
    let retry = state.writes;
    assert!(
        !state.publish("seed", asked, deny.clone()),
        "the second read"
    );

    assert!(
        state.publish("seed", retry, deny.clone()),
        "the first retry"
    );
    let cached = state.cached["seed"].policy.as_ref().map(|p| p.generation);
    assert_eq!(cached, Some(5));
}

/// A refusal that takes most of the wait leaves GetTemplate the rest of it.
#[tokio::test(start_paused = true)]
async fn a_slow_refusal_leaves_get_template_the_rest_of_the_wait() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let templates = template_manager_serving(&served)
        .delayed(Duration::from_millis(500))
        .delaying_policy_reads(Duration::from_secs(4))
        .refusing_policy_reads(Status::not_found("no settings"));
    let (cache, templates) = cache_with(templates);

    let checked = cache
        .require_hint("seed", &served, true)
        .await
        .expect("GetTemplate answers within the wait");

    assert_eq!(checked.map(|policy| policy.generation), Some(5));
    use crate::template_resolver::fake::LookupChannel::{PolicyRead, Shared};
    let channels = templates
        .lookups()
        .iter()
        .map(|lookup| lookup.channel)
        .collect::<Vec<_>>();
    assert_eq!(channels, [PolicyRead, Shared]);
    cache.task_tracker.close();
}

/// A refusal that arrives as the wait ends leaves no time for the cache, so
/// a cached default doesn't answer after the wait.
#[tokio::test(start_paused = true)]
async fn a_refusal_as_the_wait_ends_doesnt_let_the_cache_answer() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let templates = template_manager_serving(&served)
        .delaying_policy_reads(TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT)
        .refusing_policy_reads(Status::unimplemented("no such method"));
    let (cache, _templates) = cache_with(templates);
    let cached = served.clone();
    cache
        .get_or_fetch_with("seed", move |_| async move { Ok(cached) })
        .await
        .expect("the default is cached");

    let deadline = tokio::time::Instant::now() + TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT;
    let Err(error) = cache.check_hint("seed", &served, deadline).await else {
        panic!("the wait ended with the refusal");
    };

    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    cache.task_tracker.close();
}

/// A lookup whose answer is ready only once its wait has ended, as when its
/// task resumes late, is refused like one that outlasted it.
#[tokio::test(start_paused = true)]
async fn a_lookup_answered_once_its_wait_ends_is_refused() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let (cache, _templates) = cache_with(template_manager_serving(&served));
    let cached = served.clone();
    cache
        .get_or_fetch_with("seed", move |_| async move { Ok(cached) })
        .await
        .expect("the default is cached");

    let Err(error) = cache
        .get_or_fetch_with_until(
            "seed",
            |_| async { Err(Status::internal("the cache answers")) },
            tokio::time::Instant::now(),
        )
        .await
    else {
        panic!("the wait had ended");
    };

    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    cache.task_tracker.close();
}

/// A check answered through the cache watches for changes from the lookup
/// that answered it, so a notification before that lookup asked isn't
/// reported as one the check missed.
#[tokio::test(start_paused = true)]
async fn a_cache_checked_hint_watches_changes_from_the_lookup_that_answered_it() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let templates = template_manager_serving(&served)
        .refusing_policy_reads(Status::unimplemented("no such method"));
    let (cache, _templates) = cache_with(templates);
    let mut releases = Vec::new();
    for i in 0..TEMPLATE_NETWORK_POLICY_FETCH_CAPACITY {
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        releases.push(release);
        let busy = served.clone();
        tokio::spawn({
            let cache = cache.clone();
            async move {
                cache
                    .get_or_fetch_with(&format!("busy-{i}"), move |_| async move {
                        let _ = released.await;
                        Ok(busy)
                    })
                    .await
            }
        });
    }
    tokio::task::yield_now().await;
    let check = tokio::spawn({
        let cache = cache.clone();
        let served = served.clone();
        async move {
            cache
                .check_hint(
                    "seed",
                    &served,
                    tokio::time::Instant::now() + TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT,
                )
                .await
        }
    });
    tokio::task::yield_now().await;

    // While the check waits for a fetch slot.
    cache.template_changed("seed").await;
    drop(releases);

    let (policy, mut changes) = check.await.unwrap().expect("the lookup meets the hint");
    assert_eq!(policy.generation, 5);
    assert!(!changes.changed("seed"));
    cache.task_tracker.close();
}

/// A read's wait covers waiting for the cache, too.
#[tokio::test(start_paused = true)]
async fn a_read_waiting_for_the_cache_answers_within_its_wait() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let (cache, _templates) = cache_serving(&served);
    let state = cache.inner.lock().await;
    let check = tokio::spawn({
        let cache = cache.clone();
        async move { cache.require_hint("seed", &served, true).await }
    });

    tokio::time::sleep(TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT + Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    let finished = check.is_finished();
    drop(state);

    assert!(finished, "the check still waits for the cache");
    let error = check.await.unwrap().expect_err("the wait ran out");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
}

/// A slow lookup answers a caller that joins it late however many other
/// templates' entries expired while it ran.
#[tokio::test(start_paused = true)]
async fn other_templates_expiring_dont_refuse_a_slow_lookup() {
    let deny = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let cache = refusing_cache().0;
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let answer = deny.clone();
    let first = cache
        .get_or_fetch_with("slow", move |_| async move {
            released.await.unwrap();
            Ok(answer)
        })
        .await
        .expect_err("the first caller stops waiting; the lookup runs on");
    assert_eq!(first.code(), tonic::Code::DeadlineExceeded);
    for _ in 0..2 {
        let other = deny.clone();
        cache
            .get_or_fetch_with("other", move |_| async move { Ok(other) })
            .await
            .unwrap();
        tokio::time::advance(TEMPLATE_NETWORK_POLICY_CACHE_TTL).await;
    }
    let late = tokio::spawn({
        let cache = cache.clone();
        async move {
            cache
                .get_or_fetch_with("slow", |_| std::future::pending())
                .await
        }
    });
    tokio::task::yield_now().await;

    release.send(()).unwrap();
    assert_eq!(late.await.unwrap().unwrap().generation, 5);
    let cached = cache.inner.lock().await.cached["slow"].policy.clone();
    assert_eq!(cached.map(|policy| policy.generation), Some(5));
}

/// An entry written after a slow lookup asked still orders that lookup once
/// the entry expires, so the lookup's older answer is neither kept nor used.
#[tokio::test(start_paused = true)]
async fn a_slow_lookup_is_ordered_against_a_newer_entry_that_expired() {
    let allow = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::allow_all(),
        4,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let deny = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let (cache, _templates) = cache_serving(&deny);
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let answer = allow.clone();
    let first = cache
        .get_or_fetch_with("seed", move |_| async move {
            released.await.unwrap();
            Ok(answer)
        })
        .await
        .expect_err("the first caller stops waiting; the lookup runs on");
    assert_eq!(first.code(), tonic::Code::DeadlineExceeded);
    cache
        .require_hint("seed", &deny, true)
        .await
        .expect("the read meets the hint");
    tokio::time::advance(TEMPLATE_NETWORK_POLICY_CACHE_TTL).await;
    let other = deny.clone();
    cache
        .get_or_fetch_with("other", move |_| async move { Ok(other) })
        .await
        .unwrap();
    let late = tokio::spawn({
        let cache = cache.clone();
        async move {
            cache
                .get_or_fetch_with("seed", |_| std::future::pending())
                .await
        }
    });
    tokio::task::yield_now().await;

    release.send(()).unwrap();
    let error = late
        .await
        .unwrap()
        .expect_err("the lookup predates the read");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    let next = cache
        .get_or_fetch_with("seed", move |_| async move { Ok(deny) })
        .await
        .unwrap();
    assert_eq!(next.generation, 5);
}

/// A read that answers only as its wait ends is refused like one that
/// outlasts it, and isn't kept: what was written since it asked may have
/// been evicted by then.
#[tokio::test(start_paused = true)]
async fn a_read_answering_as_its_wait_ends_is_refused_and_not_kept() {
    let deny = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let templates =
        template_manager_serving(&deny).delaying_policy_reads(TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT);
    let (cache, _templates) = cache_with(templates);

    let error = cache
        .require_hint("seed", &deny, true)
        .await
        .expect_err("the read answered as the wait ended");

    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(!cache.inner.lock().await.cached.contains_key("seed"));
}

/// A fresh read that refuses a hint doesn't end another caller's lookup of
/// the template: nothing about the template changed.
#[tokio::test(start_paused = true)]
async fn a_refused_fresh_hint_leaves_another_callers_lookup_running() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let (cache, _templates) = cache_serving(&served);
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let lookup = tokio::spawn({
        let cache = cache.clone();
        let answer = served.clone();
        async move {
            cache
                .get_or_fetch_with("seed", move |_| async move {
                    released.await.unwrap();
                    Ok(answer)
                })
                .await
        }
    });
    tokio::task::yield_now().await;
    let ahead = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        6,
        crate::db::PolicyAuthority::Cluster,
        true,
    );

    let error = cache
        .require_hint("seed", &ahead, true)
        .await
        .expect_err("Template Manager hasn't reached the hint");
    release.send(()).unwrap();

    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(lookup.await.unwrap().unwrap().generation, 5);
}

/// A check that falls back to GetTemplate shares the five-second wait the
/// policy read began; the fallback doesn't start a wait of its own.
#[tokio::test(start_paused = true)]
async fn a_fallback_to_get_template_shares_the_checks_wait() {
    let served = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    let templates = template_manager_serving(&served)
        .delayed(Duration::from_secs(6))
        .delaying_policy_reads(Duration::from_secs(4))
        .refusing_policy_reads(Status::not_found("no settings"));
    let (cache, _templates) = cache_with(templates);
    let started = tokio::time::Instant::now();

    let error = cache
        .require_hint("seed", &served, true)
        .await
        .expect_err("GetTemplate outlasts what is left of the wait");

    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(started.elapsed(), TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT);
    cache.task_tracker.close();
}

#[tokio::test(start_paused = true)]
async fn custom_policy_override_does_not_require_template_owner_progress() {
    let (cache, templates) = refusing_cache();
    let hint = EffectiveNetworkPolicy::new(
        NetworkPolicyV1::deny_all(),
        50,
        crate::db::PolicyAuthority::Cluster,
        true,
    );
    // An unavailable template source cannot block an explicit sandbox override.
    // Holding the cache also proves the override path never touches it.
    {
        let _guard = cache.inner.lock().await;
        assert!(
            cache
                .require_hint("seed", &hint, false)
                .await
                .unwrap()
                .is_none()
        );
    }
    let error = cache
        .require_hint("seed", &hint, true)
        .await
        .expect_err("the owner's policy can't be read");
    assert_eq!(error.code(), tonic::Code::Internal);
    // Only the inheriting check read the owner's policy, and it didn't fetch.
    assert_eq!(templates.lookups().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn template_policy_invalidation_fences_fetch_callers_and_successor_claims() {
    let cache = refusing_cache().0;
    let mut old = Box::pin(cache.get_or_fetch_with("seed", |_| std::future::pending()));
    assert!(futures_util::poll!(&mut old).is_pending());
    let old_claim = Arc::clone(&cache.inner.lock().await.pending_fetches["seed"].claim);
    cache.invalidate("seed").await;
    assert_eq!(old.await.unwrap_err().code(), tonic::Code::Unavailable);
    assert!(
        cache
            .inner
            .lock()
            .await
            .cached
            .values()
            .all(|cached| cached.policy.is_none())
    );

    let (release, released) = tokio::sync::oneshot::channel();
    let mut successor = Box::pin(cache.get_or_fetch_with("seed", |_| async move {
        released.await.unwrap();
        Ok(EffectiveNetworkPolicy::new(
            NetworkPolicyV1::deny_all(),
            0,
            crate::db::PolicyAuthority::Local,
            true,
        ))
    }));
    assert!(futures_util::poll!(&mut successor).is_pending());
    assert_eq!(
        cache
            .complete_fetch(
                "seed".to_string(),
                &old_claim,
                Ok(EffectiveNetworkPolicy::new(
                    NetworkPolicyV1::allow_all(),
                    100,
                    crate::db::PolicyAuthority::Cluster,
                    true
                ))
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unavailable
    );
    assert!(
        cache
            .inner
            .lock()
            .await
            .pending_fetches
            .contains_key("seed")
    );
    release.send(()).unwrap();
    assert_eq!(successor.await.unwrap().policy, NetworkPolicyV1::deny_all());
    cache.invalidate("seed").await;
    let fresh = cache
        .get_or_fetch_with("seed", |_| async {
            Ok(EffectiveNetworkPolicy::new(
                NetworkPolicyV1::allow_all(),
                1,
                crate::db::PolicyAuthority::Cluster,
                true,
            ))
        })
        .await
        .unwrap();
    assert_eq!(fresh.authority, crate::db::PolicyAuthority::Cluster);
}

#[tokio::test(start_paused = true)]
async fn template_policy_wait_deadline_includes_cache_admission() {
    for release_midway in [false, true] {
        let cache = refusing_cache().0;
        let guard = cache.inner.lock().await;
        let mut waiting = Box::pin(cache.get_or_fetch_with("seed", |_| std::future::pending()));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        let mut guard = Some(guard);
        tokio::time::advance(TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT / 2).await;
        if release_midway {
            drop(guard.take());
            assert!(futures_util::poll!(&mut waiting).is_pending());
        }
        tokio::time::advance(TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT / 2).await;
        assert!(matches!(futures_util::poll!(&mut waiting),
            std::task::Poll::Ready(Err(error)) if error.code() == tonic::Code::DeadlineExceeded));
        drop(guard);
        cache.shutdown_token.cancel();
        cache.task_tracker.close();
        cache.task_tracker.wait().await;
    }
}

#[tokio::test(start_paused = true)]
async fn template_policy_fetch_progress_survives_foreground_timeouts_and_cancellation() {
    let cache = refusing_cache().0;
    let (alive, cancelled) = tokio::sync::oneshot::channel::<()>();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let mut first = Box::pin(cache.get_or_fetch_with("seed", |_| async move {
        let _alive = alive;
        released.await.unwrap();
        Ok(EffectiveNetworkPolicy::new(
            NetworkPolicyV1::deny_all(),
            1,
            crate::db::PolicyAuthority::Cluster,
            true,
        ))
    }));
    assert!(futures_util::poll!(&mut first).is_pending());
    let mut second = Box::pin(cache.get_or_fetch_with("seed", |_| async {
        panic!("same-key caller must share the original fetch")
    }));
    assert!(futures_util::poll!(&mut second).is_pending());
    drop(first);
    tokio::time::advance(TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT).await;
    assert_eq!(
        second.await.unwrap_err().code(),
        tonic::Code::DeadlineExceeded,
    );
    let mut cancelled = cancelled;
    assert_eq!(
        cancelled.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty),
        "foreground timeouts must not cancel dependency progress",
    );

    release.send(()).unwrap();
    let policy = cache
        .get_or_fetch_with("seed", |_| async {
            panic!("later callers must reuse the surviving fetch")
        })
        .await
        .unwrap();
    assert_eq!(policy.generation, 1);
}

#[tokio::test(start_paused = true)]
async fn template_policy_fetch_capacity_and_deadline_release_claims() {
    for shutdown in [false, true] {
        let cache = refusing_cache().0;
        let names: Vec<_> = (0..TEMPLATE_NETWORK_POLICY_FETCH_CAPACITY)
            .map(|i| format!("template-{i}"))
            .collect();
        let mut pending = Vec::new();
        for name in &names {
            let mut fetch = Box::pin(cache.get_or_fetch_with(name, |_| std::future::pending()));
            assert!(futures_util::poll!(&mut fetch).is_pending());
            pending.push(fetch);
        }
        tokio::time::advance(TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT).await;
        for caller in pending {
            assert_eq!(
                caller.await.unwrap_err().code(),
                tonic::Code::DeadlineExceeded
            );
        }
        // Abandoning all foreground waiters does not free the bounded owners.
        assert_eq!(
            cache
                .get_or_fetch_with("overflow", |_| std::future::pending())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::DeadlineExceeded
        );
        assert_eq!(cache.fetch_slots.available_permits(), 0);

        if shutdown {
            cache.shutdown_token.cancel();
        } else {
            tokio::time::advance(
                TEMPLATE_NETWORK_POLICY_FETCH_TIMEOUT - TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT,
            )
            .await;
        }
        cache.task_tracker.close();
        cache.task_tracker.wait().await;
        assert!(cache.inner.lock().await.pending_fetches.is_empty());
        assert_eq!(
            cache.fetch_slots.available_permits(),
            TEMPLATE_NETWORK_POLICY_FETCH_CAPACITY,
        );

        let next = cache
            .get_or_fetch_with("overflow", |_| async {
                Ok(EffectiveNetworkPolicy::new(
                    NetworkPolicyV1::deny_all(),
                    1,
                    crate::db::PolicyAuthority::Cluster,
                    true,
                ))
            })
            .await;
        if shutdown {
            let error = next.unwrap_err();
            assert_eq!(error.code(), tonic::Code::Unavailable);
            assert!(!pplx_space_sbx_mgr_client::is_template_policy_dependency(
                &error
            ));
        } else {
            next.unwrap();
        }
    }

    // A ready Shared can be completed by its caller before its tracked owner
    // is scheduled. Those queued owner tasks still consume the same hard cap.
    let cache = refusing_cache().0;
    for i in 0..TEMPLATE_NETWORK_POLICY_FETCH_CAPACITY {
        let name = format!("ready-{i}");
        let mut caller = Box::pin(tokio::task::unconstrained(cache.get_or_fetch_with(
            &name,
            |_| async {
                Ok(EffectiveNetworkPolicy::new(
                    NetworkPolicyV1::deny_all(),
                    1,
                    crate::db::PolicyAuthority::Cluster,
                    true,
                ))
            },
        )));
        assert!(matches!(
            futures_util::poll!(&mut caller),
            std::task::Poll::Ready(Ok(_))
        ));
    }
    assert_eq!(cache.fetch_slots.available_permits(), 0);
    let mut overflow = Box::pin(tokio::task::unconstrained(
        cache.get_or_fetch_with("overflow", |_| std::future::pending()),
    ));
    assert!(futures_util::poll!(&mut overflow).is_pending());
    drop(overflow);
    cache.task_tracker.close();
    cache.task_tracker.wait().await;
    assert_eq!(
        cache.fetch_slots.available_permits(),
        TEMPLATE_NETWORK_POLICY_FETCH_CAPACITY,
    );
}

#[tokio::test(start_paused = true)]
async fn template_policy_cache_bounds_churn_without_retiring_pending_claims() {
    let cache = refusing_cache().0;
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let mut waiting = Box::pin(cache.get_or_fetch_with("pending", |_| async move {
        released.await.unwrap();
        Ok(EffectiveNetworkPolicy::new(
            NetworkPolicyV1::deny_all(),
            7,
            crate::db::PolicyAuthority::Cluster,
            true,
        ))
    }));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    let claim = Arc::clone(&cache.inner.lock().await.pending_fetches["pending"].claim);
    let mut invalidated =
        Box::pin(cache.get_or_fetch_with("invalidated", |_| std::future::pending()));
    assert!(futures_util::poll!(&mut invalidated).is_pending());
    // All within the read wait: eviction has to take entries a read may need.
    for i in 0..TEMPLATE_NETWORK_POLICY_CACHE_CAPACITY + 2 {
        cache
            .get_or_fetch_with(&format!("template-{i}"), |_| async {
                Ok(EffectiveNetworkPolicy::new(
                    NetworkPolicyV1::deny_all(),
                    1,
                    crate::db::PolicyAuthority::Local,
                    true,
                ))
            })
            .await
            .unwrap();
        tokio::task::yield_now().await;
    }
    {
        let state = cache.inner.lock().await;
        assert_eq!(state.cached.len(), TEMPLATE_NETWORK_POLICY_CACHE_CAPACITY);
        assert!(Arc::ptr_eq(&state.pending_fetches["pending"].claim, &claim));
        assert!(state.pending_fetches.contains_key("invalidated"));
        assert!(!state.cached.contains_key("template-0"));
    }
    let fresh = cache
        .get_or_fetch_with("template-0", |_| async {
            Ok(EffectiveNetworkPolicy::new(
                NetworkPolicyV1::allow_all(),
                0,
                crate::db::PolicyAuthority::Cluster,
                true,
            ))
        })
        .await
        .unwrap();
    assert_eq!(fresh.policy, NetworkPolicyV1::allow_all());
    // Evicting other templates doesn't refuse the pending lookup's answer,
    // and a change still ends the other one.
    release.send(()).unwrap();
    assert_eq!(waiting.await.unwrap().generation, 7);
    cache.invalidate("invalidated").await;
    assert_eq!(
        invalidated.await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    cache.task_tracker.close();
    cache.task_tracker.wait().await;
}

#[test]
fn network_policy_retirement_forgets_only_the_retired_obligation() {
    let queue = NetworkPolicyReconcileQueue::default();
    for id in ["retired", "retained"] {
        for _ in 0..NETWORK_POLICY_RECONCILE_MAX_ATTEMPTS {
            queue.enqueue_retry(id.into(), Duration::from_secs(1));
        }
    }
    queue.retire("retired");
    let state = queue.inner.lock().unwrap();
    assert!(!state.dead.contains("retired"));
    assert!(state.dead.contains("retained"));
    drop(state);
    queue.enqueue("retired");
    queue.retire("retired");
    assert!(queue.drain_pending().is_empty());

    queue.enqueue("retired");
    let old = queue.take_pending(&Default::default(), 1).pop().unwrap();
    queue.retire("retired");
    queue.enqueue("retired");
    let replacement = queue.take_pending(&Default::default(), 1).pop().unwrap();
    queue.finish_attempt(old, Some("late failure"), Duration::ZERO);
    assert_eq!(
        queue.retry_len(),
        0,
        "retired attempt must not resurrect retry work"
    );
    queue.finish_attempt(replacement, Some("current failure"), Duration::ZERO);
    assert_eq!(
        queue.retry_len(),
        1,
        "replacement obligation must retain its retry owner"
    );
}

#[test]
fn network_policy_reconcile_queue_dedupes_pending_ids() {
    let queue = NetworkPolicyReconcileQueue::default();

    assert!(queue.enqueue("sandbox-1"));
    assert!(!queue.enqueue("sandbox-1"));
    assert_eq!(queue.pending_len(), 1);
    assert_eq!(queue.retry_len(), 0);

    let batch = queue.drain_pending();
    assert_eq!(batch.len(), 1);
    assert!(batch.contains("sandbox-1"));
    assert_eq!(queue.pending_len(), 0);
}

#[test]
fn network_policy_reconcile_queue_retries_without_duplicates() {
    let queue = NetworkPolicyReconcileQueue::default();

    queue.enqueue("sandbox-1");
    queue.enqueue_retry("sandbox-1".to_string(), std::time::Duration::from_secs(10));
    assert_eq!(queue.pending_len(), 0);
    assert_eq!(queue.retry_len(), 1);

    queue.enqueue_retry("sandbox-1".to_string(), std::time::Duration::ZERO);
    queue.enqueue_retry("sandbox-1".to_string(), std::time::Duration::ZERO);
    assert_eq!(queue.pending_len(), 0);
    assert_eq!(queue.retry_len(), 1);

    assert_eq!(
        queue
            .promote_due_retries(tokio::time::Instant::now() + std::time::Duration::from_millis(1)),
        1
    );
    assert_eq!(queue.pending_len(), 1);
    assert_eq!(queue.retry_len(), 0);
}

/// A repeated request that says nothing new about the desired policy, such
/// as a gateway pull before the gateway confirms, keeps the failed attempts'
/// backoff, so a gateway that keeps failing to install waits longer each
/// time. It doesn't revive a dead-lettered sandbox either.
#[tokio::test(start_paused = true)]
async fn network_policy_reconcile_queue_repeated_request_keeps_backoff() {
    let queue = NetworkPolicyReconcileQueue::default();
    let base = Duration::from_secs(5);
    let fail = |queue: &NetworkPolicyReconcileQueue| {
        let attempt = queue.take_pending(&Default::default(), 1).pop().unwrap();
        queue.finish_attempt(attempt, Some("the gateway didn't install it"), base);
    };
    queue.enqueue("sandbox-1");
    fail(&queue);
    assert!(!queue.enqueue_keeping_backoff("sandbox-1"));
    assert_eq!(queue.pending_len(), 0);
    assert_eq!(
        queue.next_retry_deadline(),
        Some(tokio::time::Instant::now() + base)
    );

    tokio::time::advance(base).await;
    queue.promote_due_retries(tokio::time::Instant::now());
    fail(&queue);
    assert!(!queue.enqueue_keeping_backoff("sandbox-1"));
    assert_eq!(
        queue.next_retry_deadline(),
        Some(tokio::time::Instant::now() + base * 2)
    );

    for _ in 0..NETWORK_POLICY_RECONCILE_MAX_ATTEMPTS {
        queue.enqueue_retry("sandbox-2".to_string(), Duration::ZERO);
    }
    assert!(!queue.enqueue_keeping_backoff("sandbox-2"));
    assert_eq!(queue.dead_len(), 1);
}

#[test]
fn network_policy_reconcile_queue_direct_enqueue_clears_retry() {
    let queue = NetworkPolicyReconcileQueue::default();

    queue.enqueue_retry("sandbox-1".to_string(), std::time::Duration::from_secs(10));
    assert_eq!(queue.retry_len(), 1);

    queue.enqueue("sandbox-1");
    assert_eq!(queue.pending_len(), 1);
    assert_eq!(queue.retry_len(), 0);
    assert_eq!(queue.dead_len(), 0);
}

#[test]
fn network_policy_reconcile_queue_dead_letters_and_direct_enqueue_recovers() {
    let queue = NetworkPolicyReconcileQueue::default();

    for _ in 0..NETWORK_POLICY_RECONCILE_MAX_ATTEMPTS {
        queue.enqueue_retry("sandbox-1".to_string(), std::time::Duration::ZERO);
    }

    assert_eq!(queue.retry_len(), 0);
    assert_eq!(queue.dead_len(), 1);

    queue.enqueue("sandbox-1");

    assert_eq!(queue.pending_len(), 1);
    assert_eq!(queue.dead_len(), 0);
}

#[test]
fn network_policy_proto_rejects_unspecified_default_action() {
    let err = network_policy_from_proto(&NetworkPolicyProto {
        version: pplx_space_net_common::proto::NetworkPolicyVersion::V1.into(),
        egress_default_action: pplx_space_net_common::proto::EgressDefaultAction::Unspecified
            .into(),
        ..Default::default()
    })
    .expect_err("unspecified action must reject");

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[test]
fn set_network_policy_requires_exactly_one_source() {
    let policy = NetworkPolicyProto::from(&NetworkPolicyV1::allow_all());

    assert!(
        network_policy_override_from_set_request(true, Some(&policy)).is_err(),
        "inherit_template=true with a policy is invalid"
    );
    assert!(
        network_policy_override_from_set_request(false, None).is_err(),
        "inherit_template=false without a policy is invalid"
    );
    assert_eq!(
        network_policy_override_from_set_request(true, None).unwrap(),
        None
    );
    assert_eq!(
        network_policy_override_from_set_request(false, Some(&policy)).unwrap(),
        Some(NetworkPolicyV1::allow_all())
    );
}
#[test]
fn reconcile_queue_selects_only_unclaimed_work_up_to_capacity() {
    let queue = NetworkPolicyReconcileQueue::default();
    for id in ["active", "first", "second"] {
        queue.enqueue(id);
    }
    let first = queue.take_pending(&["active"].into_iter().collect(), 1);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].sandbox_id, "first");
    let remaining = queue.take_pending(&Default::default(), 8);
    assert_eq!(
        remaining
            .iter()
            .map(|attempt| attempt.sandbox_id.as_str())
            .collect::<Vec<_>>(),
        ["active", "second"]
    );
}

/// A valid policy with one forward rule, which this Manager refuses until
/// forwarding ships.
fn policy_with_egress_forward_rule() -> pplx_space_net_common::NetworkPolicyV1 {
    use pplx_space_net_common::{
        EgressDestinationV1, EgressForwardRuleV1, EgressForwardTargetV1,
        NetworkCredentialDestinationV1, NetworkPolicyV1, TlsInterception,
    };
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = TlsInterception::On;
    policy.egress.allow = vec![EgressDestinationV1::Domain(
        "api.example.test".parse().unwrap(),
    )];
    policy.egress.forward_rules = vec![EgressForwardRuleV1 {
        rule_id: "r1".into(),
        destination: NetworkCredentialDestinationV1::new(
            "api.example.test".parse().unwrap(),
            None,
            None,
        )
        .unwrap(),
        target: EgressForwardTargetV1::new("proxy.example.net".parse().unwrap(), None, None)
            .unwrap(),
        credential_header_bindings: Vec::new(),
    }];
    policy
}

#[test]
fn network_policy_proto_rejects_egress_forward_rules() {
    let err =
        network_policy_from_proto(&NetworkPolicyProto::from(&policy_with_egress_forward_rule()))
            .expect_err("forward rules must be refused");

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        err.message(),
        pplx_space_net_common::EGRESS_FORWARD_RULES_NOT_SUPPORTED
    );
}

/// Sandbox Manager advertises accepting policies with forward rules exactly
/// while its decoder takes them, so node-controller sends it one only then.
/// A refusal must be the forward-rule refusal, and the same policy without
/// its rules decodes, so an unrelated parse failure can't satisfy the test.
#[tokio::test]
async fn forward_rule_policy_capability_matches_what_the_decoder_accepts() {
    use tonic_health::pb::health_check_response::ServingStatus;
    use tonic_health::pb::health_server::Health;
    let mut rule_free = policy_with_egress_forward_rule();
    rule_free.egress.forward_rules.clear();
    network_policy_from_proto(&NetworkPolicyProto::from(&rule_free))
        .expect("the rule-free control decodes");
    let expected = match network_policy_from_proto(&NetworkPolicyProto::from(
        &policy_with_egress_forward_rule(),
    )) {
        Ok(_) => ServingStatus::Serving,
        Err(status) => {
            assert_eq!(
                status.message(),
                pplx_space_net_common::EGRESS_FORWARD_RULES_NOT_SUPPORTED
            );
            ServingStatus::NotServing
        }
    };
    let (reporter, _service) = pplx_space_grpc_server::grpc_health_service();
    crate::gateway_capabilities::advertise_policy_acceptance(&reporter).await;
    let status = tonic_health::server::HealthService::from_health_reporter(reporter)
        .check(tonic::Request::new(tonic_health::pb::HealthCheckRequest {
            service: pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE
                .to_owned(),
        }))
        .await
        .expect("the capability is registered")
        .into_inner()
        .status;
    assert_eq!(status, expected as i32);
}

/// Guarded policy delivery is advertised serving whether or not forward rules
/// are accepted: it says only that Create, Start and pool adoption check an
/// expected reference and answer the one they accepted.
#[tokio::test]
async fn guarded_policy_delivery_is_advertised_serving() {
    use tonic_health::pb::health_check_response::ServingStatus;
    use tonic_health::pb::health_server::Health;
    let (reporter, _service) = pplx_space_grpc_server::grpc_health_service();
    crate::gateway_capabilities::advertise_policy_acceptance(&reporter).await;
    crate::gateway_capabilities::advertise_guarded_policy_delivery(&reporter).await;
    let status = tonic_health::server::HealthService::from_health_reporter(reporter)
        .check(tonic::Request::new(tonic_health::pb::HealthCheckRequest {
            service: pplx_space_sbx_mgr_client::GUARDED_POLICY_DELIVERY_HEALTH_SERVICE.to_owned(),
        }))
        .await
        .expect("the capability is registered")
        .into_inner()
        .status;
    assert_eq!(status, ServingStatus::Serving as i32);
}

/// Both guarded lifecycle services are advertised serving: this build serves
/// GuardedCreate, GuardedStart, StopExecution and DeleteExecution, and, under
/// v2, GuardedWake and the pod UID compares.
#[tokio::test]
async fn guarded_lifecycle_is_advertised_serving() {
    use tonic_health::pb::health_check_response::ServingStatus;
    use tonic_health::pb::health_server::Health;
    let (reporter, _service) = pplx_space_grpc_server::grpc_health_service();
    crate::gateway_capabilities::advertise_guarded_lifecycle(&reporter).await;
    let health = tonic_health::server::HealthService::from_health_reporter(reporter);
    for service in [
        pplx_space_sbx_mgr_client::GUARDED_LIFECYCLE_HEALTH_SERVICE,
        pplx_space_sbx_mgr_client::GUARDED_LIFECYCLE_V2_HEALTH_SERVICE,
    ] {
        let status = health
            .check(tonic::Request::new(tonic_health::pb::HealthCheckRequest {
                service: service.to_owned(),
            }))
            .await
            .unwrap_or_else(|error| panic!("{service} is registered: {error}"))
            .into_inner()
            .status;
        assert_eq!(status, ServingStatus::Serving as i32, "{service}");
    }
}

/// A fetch that outlasted its caller's wait is cached for the same thirty
/// seconds as any other, so a template change whose notification is late is
/// served no longer than usual.
#[tokio::test(start_paused = true)]
async fn a_default_its_caller_gave_up_on_expires_like_any_other() {
    use std::time::Duration;
    let cache = refusing_cache().0;
    let started = tokio::time::Instant::now();
    let gave_up = cache
        .get_or_fetch_with("seed", |_| async move {
            tokio::time::sleep(Duration::from_secs(6)).await;
            Ok(EffectiveNetworkPolicy::new(
                NetworkPolicyV1::allow_all(),
                4,
                crate::db::PolicyAuthority::Cluster,
                true,
            ))
        })
        .await;
    assert_eq!(gave_up.unwrap_err().code(), tonic::Code::DeadlineExceeded);
    tokio::time::sleep_until(started + Duration::from_secs(7) + TEMPLATE_NETWORK_POLICY_CACHE_TTL)
        .await;

    let refetched = cache
        .get_or_fetch_with("seed", |_| async move {
            Ok(EffectiveNetworkPolicy::new(
                NetworkPolicyV1::deny_all(),
                5,
                crate::db::PolicyAuthority::Cluster,
                true,
            ))
        })
        .await
        .expect("an expired default is fetched again");

    assert_eq!(refetched.generation, 5);
    cache.task_tracker.close();
    cache.task_tracker.wait().await;
}

/// The reference Template Manager names `policy` with as `template`'s
/// default.
fn template_default_reference(template: &str, policy: &EffectiveNetworkPolicy) -> String {
    use pplx_space_net_common::{EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope};
    let scope = EffectiveNetworkPolicyRefScope::Template;
    match policy.authority {
        crate::db::PolicyAuthority::Cluster => EffectiveNetworkPolicyRef::cluster(
            scope,
            template,
            policy.generation,
            policy.policy_hash.as_str(),
        ),
        crate::db::PolicyAuthority::Local => {
            EffectiveNetworkPolicyRef::local(scope, template, policy.policy_hash.as_str())
        }
    }
    .unwrap()
    .to_string()
}

/// A Template Manager that serves `policy` as the template's default, named
/// by `reference`.
fn template_manager_serving_with_reference(
    policy: &EffectiveNetworkPolicy,
    reference: String,
) -> FakeTemplateResolver {
    let served = pplx_space_template_mgr_client::proto::GetTemplateResponse {
        network_policy: Some(network_policy_to_proto(&policy.policy)),
        network_policy_generation: policy.generation,
        network_policy_authority: policy.authority.as_proto_i32(),
        network_policy_ref: reference,
        ..Default::default()
    };
    FakeTemplateResolver::new(move || Ok(tonic::Response::new(served.clone())))
}

/// A default Template Manager serves with a reference naming another default
/// is refused, from the settings read and from GetTemplate alike, with the
/// dependency and mismatch markers, and isn't cached: the next lookup asks
/// Template Manager again.
#[tokio::test(start_paused = true)]
async fn a_served_default_that_doesnt_match_its_reference_is_refused_and_not_cached() {
    use crate::db::PolicyAuthority::Cluster;
    let served = EffectiveNetworkPolicy::new(NetworkPolicyV1::deny_all(), 5, Cluster, true);
    let named = EffectiveNetworkPolicy::new(NetworkPolicyV1::allow_all(), 5, Cluster, true);
    for (path, templates) in [
        (
            "settings read",
            template_manager_serving_with_reference(
                &served,
                template_default_reference("seed", &named),
            ),
        ),
        (
            "GetTemplate",
            template_manager_serving_with_reference(
                &served,
                template_default_reference("seed", &named),
            )
            .refusing_policy_reads(Status::unimplemented("predates the settings read")),
        ),
    ] {
        let (cache, templates) = cache_with(templates);

        let error = cache.get_or_fetch("seed").await.expect_err(path);
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{path}: {error}"
        );
        assert!(
            pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
            "{path}: {error}"
        );
        assert!(
            pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
            "{path}: {error}"
        );
        let asked = templates.lookups().len();
        cache.get_or_fetch("seed").await.expect_err(path);
        assert!(
            templates.lookups().len() > asked,
            "{path}: the refused default was cached"
        );
        cache.task_tracker.close();
        cache.task_tracker.wait().await;
    }
}

/// A default served with its own reference is used, from the settings read
/// and from GetTemplate, whatever its authority. So is one served with none,
/// as a Template Manager that predates references serves any default, and as
/// any Template Manager serves a cluster default at generation 0.
#[tokio::test(start_paused = true)]
async fn a_served_default_matching_its_reference_or_without_one_is_used() {
    use crate::db::PolicyAuthority::{Cluster, Local};
    for served in [
        EffectiveNetworkPolicy::new(NetworkPolicyV1::allow_all(), 5, Cluster, true),
        EffectiveNetworkPolicy::new(NetworkPolicyV1::allow_all(), 0, Local, true),
        EffectiveNetworkPolicy::new(NetworkPolicyV1::deny_all(), 0, Cluster, true),
    ] {
        // Template Manager names no cluster default at generation 0.
        let references = if served.authority == Cluster && served.generation == 0 {
            vec![String::new()]
        } else {
            vec![template_default_reference("seed", &served), String::new()]
        };
        for reference in references {
            for refuse_reads in [false, true] {
                let mut templates =
                    template_manager_serving_with_reference(&served, reference.clone());
                if refuse_reads {
                    templates = templates
                        .refusing_policy_reads(Status::unimplemented("predates the settings read"));
                }
                let (cache, _templates) = cache_with(templates);

                let policy = cache
                    .get_or_fetch("seed")
                    .await
                    .unwrap_or_else(|error| panic!("{reference:?} {refuse_reads}: {error}"));

                assert_eq!(policy.policy_hash, served.policy_hash);
                assert_eq!(policy.authority, served.authority);
                cache.task_tracker.close();
                cache.task_tracker.wait().await;
            }
        }
    }
}

/// A default with forward rules needs Template Manager's reference: without
/// one it is refused, so a Template Manager that predates references can't
/// hand one over unchecked. A default without rules needs none.
#[test]
fn a_template_default_with_forward_rules_needs_its_reference() {
    use crate::db::PolicyAuthority::Cluster;
    let rules = EffectiveNetworkPolicy::new(policy_with_egress_forward_rule(), 3, Cluster, true);
    let error = check_template_default_reference("seed", &rules, "")
        .expect_err("a default with forward rules has no reference");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");

    check_template_default_reference("seed", &rules, &template_default_reference("seed", &rules))
        .expect("the reference matches");
    check_template_default_reference(
        "seed",
        &EffectiveNetworkPolicy::new(NetworkPolicyV1::deny_all(), 3, Cluster, true),
        "",
    )
    .expect("a default without rules needs no reference");
    check_template_default_reference("seed", &rules, "not-a-reference")
        .expect_err("an unreadable reference names nothing");
}

/// A policy read that doesn't match Template Manager's reference answers
/// that mismatch: GetTemplate, which answers when the read can't, isn't
/// asked, so its own failure can't replace the mismatch.
#[tokio::test]
async fn a_mismatched_policy_read_answers_its_mismatch_without_get_template() {
    use crate::db::PolicyAuthority::Cluster;
    let named = EffectiveNetworkPolicy::new(NetworkPolicyV1::allow_all(), 5, Cluster, true);
    let answered = std::sync::atomic::AtomicUsize::new(0);
    let templates = FakeTemplateResolver::new(move || {
        if answered.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
            return Err(crate::template_resolver::TemplateLookupError::Rpc(
                Status::not_found("no build"),
            ));
        }
        Ok(tonic::Response::new(
            pplx_space_template_mgr_client::proto::GetTemplateResponse {
                network_policy: Some(network_policy_to_proto(&NetworkPolicyV1::deny_all())),
                network_policy_generation: 5,
                network_policy_authority: Cluster.as_proto_i32(),
                network_policy_ref: template_default_reference("seed", &named),
                ..Default::default()
            },
        ))
    });
    let (cache, templates) = cache_with(templates);

    let error = cache.get_or_fetch("seed").await.unwrap_err();

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
        "{error:?}"
    );
    assert_eq!(templates.lookups().len(), 1);
}

/// Nothing vouches that an unguarded Create's forward rules reached Sandbox
/// Manager whole, so it is refused when its override or template hint has
/// any. Decoding refuses them first while Sandbox Manager doesn't accept them.
#[test]
fn an_unguarded_request_with_forward_rules_is_refused() {
    let with_rules: NetworkPolicyV1 = serde_json::from_value(serde_json::json!({
        "version": "v1",
        "tls_interception": "on",
        "egress": {
            "default_action": "deny",
            "allow": [{"domain": "api.example.test"}],
            "forward_rules": [{
                "rule_id": "r1",
                "destination": {"exact_host": "api.example.test"},
                "target": {"host": "proxy.example.net"}
            }]
        }
    }))
    .unwrap();
    let without_rules = NetworkPolicyV1::deny_all();
    let (with_rules_proto, without_rules_proto) = (
        network_policy_to_proto(&with_rules),
        network_policy_to_proto(&without_rules),
    );
    let hint = |policy: &NetworkPolicyV1| {
        EffectiveNetworkPolicy::new(policy.clone(), 3, crate::db::PolicyAuthority::Cluster, true)
    };
    // (case, guarded, override, hint, refused)
    let cases = [
        ("override", false, Some(&with_rules_proto), None, true),
        ("hint", false, None, Some(hint(&with_rules)), true),
        (
            "guarded override",
            true,
            Some(&with_rules_proto),
            None,
            false,
        ),
        ("guarded hint", true, None, Some(hint(&with_rules)), false),
        (
            "no rules",
            false,
            Some(&without_rules_proto),
            Some(hint(&without_rules)),
            false,
        ),
        // A rule-free override doesn't mask a hint that has rules.
        (
            "override and hint",
            false,
            Some(&without_rules_proto),
            Some(hint(&with_rules)),
            true,
        ),
        ("nothing", false, None, None, false),
    ];
    for (case, guarded, policy_override, hint, refused) in cases {
        let result = refuse_unguarded_forward_rules(guarded, policy_override, hint.as_ref());

        match result {
            Err(error) => {
                assert!(refused, "{case}: {error}");
                assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{case}");
                assert!(
                    pplx_space_sbx_mgr_client::is_unguarded_forward_rules_refusal(&error),
                    "{case}: {error}"
                );
            }
            Ok(()) => assert!(!refused, "{case}"),
        }
    }
}
