use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;

use futures_util::future::{join_all, poll_fn};
use hickory_resolver::proto::rr::rdata::{A, CNAME};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

use super::*;

const UDP_ANSWER: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);
const TCP_ANSWER: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 2);
const TRUNCATED_ON_UDP: &str = "large.example.";

// Both reserved resolvers send admitted questions to the configured plain-DNS
// server. A truncated UDP answer must be asked again over TCP: the server has
// one UDP and one TCP connection config on the same port, and a dial for one
// must not reuse the other's connector.
#[tokio::test]
async fn plain_dns_upstream_answers_both_reserved_resolvers_with_tcp_fallback() {
    let upstream = PlainDnsUpstream::start().await;
    let core = plain_dns_core(&[upstream.addr]);

    tokio::time::timeout(Duration::from_secs(5), async {
        for (resolver, name) in [
            (ReservedResolver::Cloudflare, "small.example."),
            (ReservedResolver::Google, "small.example."),
            (ReservedResolver::Google, TRUNCATED_ON_UDP),
        ] {
            let expected = if name == TRUNCATED_ON_UDP {
                TCP_ANSWER
            } else {
                UDP_ANSWER
            };
            assert_eq!(
                answers(&core, resolver, name).await,
                vec![expected],
                "{resolver:?} {name}"
            );
        }
    })
    .await
    .unwrap();
    assert_eq!(*upstream.tcp_queries.lock(), vec![TRUNCATED_ON_UDP]);
}

// Servers are asked in the operator's order, and a server that does not
// answer must leave time in the pool's single attempt deadline for the next.
// Each query is one datagram: a silent server is sent no retries.
#[tokio::test]
async fn a_silent_first_server_leaves_time_for_the_next() {
    let attempt_timeout = Duration::from_millis(600);
    let silent = SilentUpstream::start().await;
    let healthy = PlainDnsUpstream::start().await;
    let core = plain_dns_core_with_timeout(&[silent.addr, healthy.addr], attempt_timeout);

    let started = Instant::now();
    for resolver in [ReservedResolver::Cloudflare, ReservedResolver::Google] {
        assert_eq!(
            answers(&core, resolver, "small.example.").await,
            vec![UDP_ANSWER],
            "{resolver:?}"
        );
    }
    assert!(started.elapsed() < 2 * attempt_timeout);
    assert_eq!(silent.names.lock().len(), 2);
}

// A server that truncates its UDP answer and then does not answer over TCP
// must leave time for the next server within the pool's single attempt
// deadline.
#[tokio::test]
async fn a_server_that_stalls_after_truncating_leaves_time_for_the_next() {
    let attempt_timeout = Duration::from_millis(600);
    let stalling = StallingTcpUpstream::start().await;
    let healthy = PlainDnsUpstream::start().await;
    let core = plain_dns_core_with_timeout(&[stalling.addr, healthy.addr], attempt_timeout);

    let started = Instant::now();
    assert_eq!(
        answers(&core, ReservedResolver::Cloudflare, TRUNCATED_ON_UDP).await,
        vec![TCP_ANSWER]
    );
    let elapsed = started.elapsed();
    assert!(elapsed < attempt_timeout, "answered after {elapsed:?}");
    assert_eq!(stalling.tcp_connections.load(Ordering::SeqCst), 1);
}

// One server's stages (UDP answer, TCP connect, and TCP answer) must share a
// single deadline so a server that is slow in each stage still leaves time
// within the pool's attempt timeout for the next server.
#[tokio::test(start_paused = true)]
async fn a_server_that_is_slow_across_all_stages_leaves_time_for_the_next() {
    let attempt_timeout = Duration::from_millis(1_000);
    let server_share = attempt_timeout / 2;

    // After server 1 truncates UDP, Hickory sets `disable_udp` for the rest of
    // the pool attempt and queries server 2 directly over TCP. Warming server
    // 2's pooled TCP connection first keeps server 1's simulated permit wait
    // from blocking server 2's TCP dial, so server 2 answers as soon as server
    // 1's connect or answer stage times out.
    //
    // Stage 1 (300ms) + stage 2 (400ms permit hold) exceed the 500ms share:
    // the dial itself must stop at 500ms so the healthy backup is queried at
    // 500ms and its 350ms answer still finishes inside the 1s attempt.
    {
        let limits = Arc::new(PlainDnsLimits::new());
        let stalling = DelayedStallingTcpUpstream::start(
            Duration::from_millis(300),
            Duration::from_millis(400),
            limits.tcp_connections.clone(),
        )
        .await;
        let healthy = PlainDnsUpstream::start_with_tcp_delay(Duration::from_millis(350)).await;
        let core = plain_dns_core_with_limits_and_timeout(
            &[stalling.addr, healthy.addr],
            limits,
            attempt_timeout,
        );

        assert_eq!(
            answers(&core, ReservedResolver::Cloudflare, "large-warm.example.").await,
            vec![TCP_ANSWER]
        );
        assert_eq!(healthy.tcp_connections.load(Ordering::SeqCst), 1);
        stalling.arm();

        let started = tokio::time::Instant::now();
        assert_eq!(
            answers(&core, ReservedResolver::Cloudflare, TRUNCATED_ON_UDP).await,
            vec![TCP_ANSWER]
        );
        let backup_queried_at = healthy
            .first_tcp_query_at(TRUNCATED_ON_UDP)
            .expect("backup must be queried over TCP")
            .saturating_duration_since(started);
        assert!(
            backup_queried_at <= server_share + Duration::from_millis(50),
            "backup first queried after {backup_queried_at:?} (share {server_share:?})"
        );
        let elapsed = started.elapsed();
        assert!(elapsed < attempt_timeout, "answered after {elapsed:?}");
        assert_eq!(stalling.truncated_replies.load(Ordering::SeqCst), 1);
        assert_eq!(
            stalling.held_permits.load(Ordering::SeqCst),
            MAX_UPSTREAM_TCP_CONNECTIONS - 1
        );
        // The shared reconnect runs on its own task and may finish once the
        // permit hold ends (700ms), after the backup was already queried at 500ms.
        if let Some(accepted_at) = stalling.first_tcp_accepted_at() {
            let accepted_after = accepted_at.saturating_duration_since(started);
            assert!(
                backup_queried_at < accepted_after,
                "backup queried at {backup_queried_at:?} must precede server 1 TCP accept at {accepted_after:?}"
            );
        }
    }

    // Stage 1 (200ms) + stage 2 (200ms) leave 100ms for the stalled TCP answer
    // so all three stages run and stop at the 500ms share, leaving time for a
    // second server that answers in 200ms within the 1s attempt.
    {
        let limits = Arc::new(PlainDnsLimits::new());
        let stalling = DelayedStallingTcpUpstream::start(
            Duration::from_millis(200),
            Duration::from_millis(200),
            limits.tcp_connections.clone(),
        )
        .await;
        let healthy = PlainDnsUpstream::start_with_tcp_delay(Duration::from_millis(200)).await;
        let core = plain_dns_core_with_limits_and_timeout(
            &[stalling.addr, healthy.addr],
            limits,
            attempt_timeout,
        );

        assert_eq!(
            answers(&core, ReservedResolver::Cloudflare, "large-warm.example.").await,
            vec![TCP_ANSWER]
        );
        assert_eq!(healthy.tcp_connections.load(Ordering::SeqCst), 1);
        stalling.arm();

        let started = tokio::time::Instant::now();
        assert_eq!(
            answers(&core, ReservedResolver::Cloudflare, TRUNCATED_ON_UDP).await,
            vec![TCP_ANSWER]
        );
        let backup_queried_at = healthy
            .first_tcp_query_at(TRUNCATED_ON_UDP)
            .expect("backup must be queried over TCP")
            .saturating_duration_since(started);
        assert!(
            backup_queried_at <= server_share + Duration::from_millis(50),
            "backup first queried after {backup_queried_at:?} (share {server_share:?})"
        );
        let elapsed = started.elapsed();
        assert!(elapsed < attempt_timeout, "answered after {elapsed:?}");
        assert_eq!(stalling.truncated_replies.load(Ordering::SeqCst), 1);
        assert_eq!(
            stalling.held_permits.load(Ordering::SeqCst),
            MAX_UPSTREAM_TCP_CONNECTIONS - 1
        );
        assert_eq!(stalling.tcp_connections.load(Ordering::SeqCst), 1);
    }
}

// Two lookups that converge on the same CNAME target share one in-flight wire
// query inside Hickory's pool. If waiter A starts that shared query on server
// 1, server 1 times out, and waiter B polls the failover to server 2, waiter
// A must not retain server 1's expired deadline and reject healthy server 1 on
// the next CNAME hop.
#[tokio::test(start_paused = true)]
async fn shared_cname_query_timeout_does_not_poison_later_hop_for_other_waiter() {
    let attempt_timeout = Duration::from_millis(1_000);
    let server_share = attempt_timeout / 2;
    let server1_answer = Ipv4Addr::new(198, 51, 100, 10);
    let server2_answer = Ipv4Addr::new(198, 51, 100, 20);
    let server1 = CnameScriptedUpstream::start(move |name| match name {
        "a.example." | "b.example." => Some(ScriptedReply::Cname("mid.example.", 60)),
        "mid.example." => None,
        "final.example." => Some(ScriptedReply::A(server1_answer, 0)),
        other => panic!("unexpected query to server 1: {other}"),
    })
    .await;
    let server2 = CnameScriptedUpstream::start(move |name| match name {
        "mid.example." => Some(ScriptedReply::Cname("final.example.", 60)),
        "final.example." => Some(ScriptedReply::A(server2_answer, 0)),
        other => panic!("unexpected query to server 2: {other}"),
    })
    .await;
    let resolver = plain_dns_resolver_with_timeout(
        &[server1.addr, server2.addr],
        Arc::new(PlainDnsLimits::new()),
        attempt_timeout,
    );

    let mut waiter_a = Box::pin(resolver_a_answers(&resolver, "a.example."));
    let mut waiter_b = Box::pin(resolver_a_answers(&resolver, "b.example."));

    // Waiter A resolves a.example. -> mid.example. and starts the shared
    // mid.example. query on server 1, recording server 1's deadline.
    poll_until(&mut waiter_a, || server1.query_count("mid.example.") == 1).await;

    // Waiter B resolves b.example. -> mid.example. and joins the same shared
    // mid.example. query without sending a second UDP datagram for it.
    poll_until(&mut waiter_b, || server1.query_count("b.example.") == 1).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
        assert!(poll_once(&mut waiter_b).await.is_none());
    }
    assert_eq!(server1.query_count("mid.example."), 1);

    // Advance past server 1's share and drive only waiter B to completion so B
    // polls server 1's timeout and server 2's CNAME reply while A waits.
    tokio::time::advance(server_share + Duration::from_millis(10)).await;
    assert_eq!(waiter_b.await, vec![server1_answer]);
    assert_eq!(server2.query_count("mid.example."), 1);
    assert_eq!(server2.query_count("final.example."), 0);

    // Waiter A now wakes with `CNAME final.example.` (TTL 0, not cached) and
    // must query healthy server 1 directly instead of rejecting it as timed out.
    assert_eq!(waiter_a.await, vec![server1_answer]);
    assert_eq!(server1.query_count("final.example."), 2);
    assert_eq!(server2.query_count("final.example."), 0);
}

// Two lookups sharing one in-flight CNAME wire query must still enforce one
// server deadline across stages when waiter A starts UDP and waiter B polls
// the TCP connect or TCP send stages.
#[tokio::test(start_paused = true)]
async fn shared_cname_query_keeps_one_server_deadline_across_waiters() {
    let attempt_timeout = Duration::from_millis(1_000);
    let server_share = attempt_timeout / 2;

    async fn check_handoff(
        attempt_timeout: Duration,
        server_share: Duration,
        udp_delay: Duration,
        connect_delay: Duration,
        waiter_a_starts_connect: bool,
    ) {
        let limits = Arc::new(PlainDnsLimits::new());
        let server1 = SharedTruncatingCnameUpstream::start(
            udp_delay,
            connect_delay,
            limits.tcp_connections.clone(),
        )
        .await;
        let server2 = PlainDnsUpstream::start_with_tcp_delay(Duration::from_millis(200)).await;
        let resolver =
            plain_dns_resolver_with_timeout(&[server1.addr, server2.addr], limits, attempt_timeout);

        assert_eq!(
            resolver_a_answers(&resolver, "large-warm.example.").await,
            vec![TCP_ANSWER]
        );
        assert_eq!(server2.tcp_connections.load(Ordering::SeqCst), 1);
        server1.arm();

        let mut waiter_a = Box::pin(resolver_a_answers(&resolver, "a.example."));
        let mut waiter_b = Box::pin(resolver_a_answers(&resolver, "b.example."));

        poll_until(&mut waiter_a, || {
            server1.udp_mid_queries.load(Ordering::SeqCst) == 1
        })
        .await;
        poll_until(&mut waiter_b, || {
            server1.udp_b_queries.load(Ordering::SeqCst) == 1
        })
        .await;
        for _ in 0..8 {
            tokio::task::yield_now().await;
            assert!(poll_once(&mut waiter_b).await.is_none());
        }
        assert_eq!(server1.udp_mid_queries.load(Ordering::SeqCst), 1);

        let shared_started = tokio::time::Instant::now();
        tokio::time::advance(udp_delay).await;
        if waiter_a_starts_connect {
            poll_until(&mut waiter_a, || {
                server1.truncated_replies.load(Ordering::SeqCst) == 1
            })
            .await;
            for _ in 0..8 {
                tokio::task::yield_now().await;
                assert!(poll_once(&mut waiter_a).await.is_none());
            }
            tokio::time::advance(connect_delay).await;
        }

        // Drive ONLY waiter B from the handoff point onward.
        assert_eq!(waiter_b.await, vec![TCP_ANSWER]);
        assert_eq!(waiter_a.await, vec![TCP_ANSWER]);
        let backup_queried_at = server2
            .first_tcp_query_at("large-mid.example.")
            .expect("backup must be queried over TCP")
            .saturating_duration_since(shared_started);
        assert!(
            backup_queried_at >= server_share - Duration::from_millis(10)
                && backup_queried_at <= server_share + Duration::from_millis(50),
            "backup first queried after {backup_queried_at:?} (share {server_share:?})"
        );
        assert_eq!(server1.truncated_replies.load(Ordering::SeqCst), 1);
        if waiter_a_starts_connect {
            assert_eq!(server1.tcp_connections.load(Ordering::SeqCst), 1);
            assert_eq!(server1.tcp_queries.load(Ordering::SeqCst), 1);
        }
    }

    // Waiter A sends UDP (300ms); waiter B polls UDP truncation and TCP
    // connect (400ms permit hold). Connect must stop at the 500ms share.
    check_handoff(
        attempt_timeout,
        server_share,
        Duration::from_millis(300),
        Duration::from_millis(400),
        false,
    )
    .await;

    // Waiter A polls UDP truncation (200ms) and starts TCP connect (200ms);
    // waiter B polls TCP connect completion and stalled TCP send (100ms left).
    check_handoff(
        attempt_timeout,
        server_share,
        Duration::from_millis(200),
        Duration::from_millis(200),
        true,
    )
    .await;
}

// When waiter A starts a shared CNAME query's TCP connect on server 1 and
// waiter B polls that connect's timeout, failover to a cold backup server's TCP
// connect must still carry the active query so the cold backup shares one
// server deadline across its TCP connect and TCP answer stages.
#[tokio::test(start_paused = true)]
async fn shared_cname_query_connect_failure_keeps_cold_backup_within_one_share() {
    let attempt_timeout = Duration::from_millis(1_000);
    let udp_delay = Duration::from_millis(200);
    // Hold TCP permits from t=200ms to t=800ms: server 1's connect times out at
    // t=500ms, then cold server 2 waits 300ms (t=500..800ms) for a permit.
    let permit_hold = Duration::from_millis(600);
    // Server 2 answers TCP after 350ms: fits in a fresh 500ms share on its own,
    // but exceeds server 2's 500ms share once the 300ms connect wait is counted.
    let backup_tcp_delay = Duration::from_millis(350);

    let limits = Arc::new(PlainDnsLimits::new());
    let server1 = SharedTruncatingCnameUpstream::start(
        udp_delay,
        permit_hold,
        limits.tcp_connections.clone(),
    )
    .await;
    let server2 = PlainDnsUpstream::start_with_tcp_delay(backup_tcp_delay).await;
    let resolver =
        plain_dns_resolver_with_timeout(&[server1.addr, server2.addr], limits, attempt_timeout);
    // Leave server 2 cold so failover dials TCP via `new_connection`.
    server1.arm();

    let query_a = Query::query(Name::from_ascii("a.example.").unwrap(), RecordType::A);
    let query_b = Query::query(Name::from_ascii("b.example.").unwrap(), RecordType::A);
    let mut waiter_a = Box::pin(resolver.lookup(ReservedResolver::Cloudflare, &query_a));
    let mut waiter_b = Box::pin(resolver.lookup(ReservedResolver::Cloudflare, &query_b));

    poll_until(&mut waiter_a, || {
        server1.udp_mid_queries.load(Ordering::SeqCst) == 1
    })
    .await;
    poll_until(&mut waiter_b, || {
        server1.udp_b_queries.load(Ordering::SeqCst) == 1
    })
    .await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
        assert!(poll_once(&mut waiter_b).await.is_none());
    }

    let shared_started = tokio::time::Instant::now();
    tokio::time::advance(udp_delay).await;
    poll_until(&mut waiter_a, || {
        server1.truncated_replies.load(Ordering::SeqCst) == 1
    })
    .await;
    // Let waiter A start server 1's TCP connect while permits are held.
    for _ in 0..8 {
        tokio::task::yield_now().await;
        assert!(poll_once(&mut waiter_a).await.is_none());
    }

    // Drive only waiter B from here: it polls server 1's TCP connect timeout at
    // t=500ms, dials cold server 2 (300ms permit wait), then sends TCP (350ms
    // server delay). With one shared deadline for server 2, it must time out at
    // t=1000ms instead of getting a second 500ms budget and answering at 1150ms.
    let result_b = waiter_b.await;
    let elapsed = tokio::time::Instant::now().saturating_duration_since(shared_started);
    assert!(
        result_b.is_err(),
        "cold backup must time out within one server share, got {result_b:?} after {elapsed:?}"
    );
    waiter_a.await.unwrap_err();
    assert_eq!(server2.tcp_connections.load(Ordering::SeqCst), 1);
    assert!(
        elapsed >= attempt_timeout - Duration::from_millis(10)
            && elapsed <= attempt_timeout + Duration::from_millis(50),
        "cold backup must time out at its single share boundary, got {elapsed:?}"
    );
}

// Sharing one deadline across stages must not shrink a single stage below the
// server's full share of the attempt timeout.
#[tokio::test]
async fn a_slow_single_stage_answer_gets_the_servers_full_share() {
    let attempt_timeout = Duration::from_millis(800);
    let slow_udp = DelayedUdpUpstream::start(Duration::from_millis(250)).await;
    let backup = PlainDnsUpstream::start().await;
    let core = plain_dns_core_with_timeout(&[slow_udp.addr, backup.addr], attempt_timeout);

    assert_eq!(
        answers(&core, ReservedResolver::Cloudflare, "small.example.").await,
        vec![UDP_ANSWER]
    );
    assert_eq!(backup.udp_queries.load(Ordering::SeqCst), 0);
}

// A lookup that fails on a closed upstream connection (or Busy / case mismatch)
// keeps its server deadline while Hickory may still retry within that lookup,
// but must release it once the lookup ends so a later lookup for the same query
// neither fails immediately with Timeout nor receives a shortened server share.
#[tokio::test(start_paused = true)]
async fn failed_connection_closed_lookup_releases_server_deadline_for_later_retries() {
    let server_share = Duration::from_millis(500);
    let upstream = ClosingThenAnsweringTcpUpstream::start().await;
    let resolver = plain_dns_resolver_with_timeout(
        &[upstream.addr],
        Arc::new(PlainDnsLimits::new()),
        server_share,
    );

    // Case 1: retry after the failed lookup's server deadline has expired (but
    // before the 2 * server_share prune horizon) must still query the server.
    upstream.set_mode(ClosingTcpMode::Close);
    let expired_query = Query::query(
        Name::from_ascii("closed-expired.example.").unwrap(),
        RecordType::A,
    );
    let _ = resolver
        .lookup(ReservedResolver::Cloudflare, &expired_query)
        .await
        .expect_err("first lookup must fail when fresh TCP closes");
    assert_eq!(upstream.udp_queries.load(Ordering::SeqCst), 1);
    assert_eq!(upstream.tcp_queries.load(Ordering::SeqCst), 1);

    // Advance past server_share (500ms) while staying before the 2 * server_share
    // (1000ms) prune horizon.
    tokio::time::advance(Duration::from_millis(600)).await;
    upstream.set_mode(ClosingTcpMode::AnswerAfter(Duration::ZERO));
    assert_eq!(
        resolver_a_answers(&resolver, "closed-expired.example.").await,
        vec![TCP_ANSWER]
    );
    assert_eq!(upstream.udp_queries.load(Ordering::SeqCst), 2);
    assert_eq!(upstream.tcp_queries.load(Ordering::SeqCst), 2);

    // Case 2: retry before the failed lookup's server deadline expires must get
    // a full server share rather than only the remaining fraction.
    upstream.set_mode(ClosingTcpMode::Close);
    let shortened_query = Query::query(
        Name::from_ascii("closed-shortened.example.").unwrap(),
        RecordType::A,
    );
    let _ = resolver
        .lookup(ReservedResolver::Cloudflare, &shortened_query)
        .await
        .expect_err("lookup must fail when fresh TCP closes");
    assert_eq!(upstream.udp_queries.load(Ordering::SeqCst), 3);
    // Hickory retries a closed reused TCP connection once on a fresh socket
    // before failing the lookup (1 reused + 1 fresh = 2 TCP sends here).
    assert_eq!(upstream.tcp_queries.load(Ordering::SeqCst), 4);

    // Advance 300ms (< 500ms share), leaving only 200ms if the old deadline were
    // retained, then answer after 350ms (> 200ms remaining, < 500ms full share).
    tokio::time::advance(Duration::from_millis(300)).await;
    upstream.set_mode(ClosingTcpMode::AnswerAfter(Duration::from_millis(350)));
    assert_eq!(
        resolver_a_answers(&resolver, "closed-shortened.example.").await,
        vec![TCP_ANSWER]
    );
}

// A cold burst of truncated lookups leaves Hickory holding one pooled handle
// per lookup, all sharing one TCP exchange. When a later lookup times out on
// that exchange while the server keeps the connection open, the failed socket
// and its permit must close even though unused handles still reference it.
#[tokio::test]
async fn failed_shared_tcp_connection_closes_despite_unused_cold_burst_handles() {
    let limits = Arc::new(PlainDnsLimits::new());
    let upstream = ToggleableTcpUpstream::start().await;
    let core = plain_dns_core_with_limits_and_timeout(
        &[upstream.addr],
        limits.clone(),
        Duration::from_millis(400),
    );

    let burst = join_all((0..8).map(|index| {
        let core = &core;
        async move {
            let name = format!("large-burst-{index}.example.");
            answers(core, ReservedResolver::Cloudflare, &name).await
        }
    }))
    .await;
    for ips in burst {
        assert_eq!(ips, vec![TCP_ANSWER]);
    }
    assert_eq!(upstream.accepted(), 1);
    assert_eq!(
        limits.tcp_connections.available_permits(),
        MAX_UPSTREAM_TCP_CONNECTIONS - 1
    );

    upstream.set_stall(true);
    assert_eq!(
        response_code(
            &core,
            ReservedResolver::Cloudflare,
            "large-stall.example.".to_owned()
        )
        .await,
        ResponseCode::ServFail
    );

    tokio::time::timeout(Duration::from_secs(2), upstream.until_closed(1))
        .await
        .expect("failed shared TCP connection must close even while unused handles remain");
    assert_eq!(
        limits.tcp_connections.available_permits(),
        MAX_UPSTREAM_TCP_CONNECTIONS
    );

    upstream.set_stall(false);
    assert_eq!(
        answers(&core, ReservedResolver::Cloudflare, "large-after.example.").await,
        vec![TCP_ANSWER]
    );
    assert_eq!(upstream.accepted(), 2);
}

// A guest that keeps every lookup slot busy on a silent upstream must not
// open more upstream sockets than the gateway's file-descriptor budget counts.
// Each socket must come back when its query times out, and a silent server
// gets one datagram for each query.
#[tokio::test]
async fn upstream_udp_sockets_stay_within_their_budget() {
    let limits = Arc::new(PlainDnsLimits::new());
    let silent = SilentUpstream::start().await;
    let core = plain_dns_core_with_limits_and_timeout(
        &[silent.addr],
        limits.clone(),
        Duration::from_millis(400),
    );

    let lookups = (0..MAX_CONCURRENT_LOOKUPS).flat_map(|index| {
        [ReservedResolver::Cloudflare, ReservedResolver::Google]
            .map(|resolver| response_code(&core, resolver, format!("host-{index}.example.")))
    });
    let (codes, (ports, available_permits)) = tokio::join!(join_all(lookups), async {
        silent.until_received(MAX_UPSTREAM_UDP_SOCKETS).await;
        (
            silent.ports.lock().len(),
            limits.udp_sockets.available_permits(),
        )
    });
    assert_eq!(ports, MAX_UPSTREAM_UDP_SOCKETS);
    assert_eq!(available_permits, 0);
    assert!(codes.iter().all(|code| *code == ResponseCode::ServFail));
    assert_eq!(
        limits.udp_sockets.available_permits(),
        MAX_UPSTREAM_UDP_SOCKETS
    );

    limits.queries.refill_for_test();
    let lookups = (0..MAX_UPSTREAM_UDP_SOCKETS).map(|index| {
        let resolver = if index % 2 == 0 {
            ReservedResolver::Cloudflare
        } else {
            ReservedResolver::Google
        };
        response_code(&core, resolver, format!("again-{index}.example."))
    });
    join_all(lookups).await;
    let mut again: Vec<_> = silent
        .names
        .lock()
        .iter()
        .filter(|name| name.starts_with("again-"))
        .cloned()
        .collect();
    let sent = again.len();
    again.sort();
    again.dedup();
    // Every query was sent, so every socket came back, and none twice.
    assert_eq!(
        (sent, again.len()),
        (MAX_UPSTREAM_UDP_SOCKETS, MAX_UPSTREAM_UDP_SOCKETS)
    );
}

// One sandbox must not send a shared resolver more than its query rate, over
// UDP or TCP. After a rate refusal fails a UDP connection, Hickory sends the
// next queries on the TCP connection that a truncated answer opened. A query
// over the rate fails instead of moving to the next server, which may not
// know the first server's private zones.
#[tokio::test]
async fn plain_dns_queries_stay_within_the_query_rate() {
    let first = PlainDnsUpstream::start().await;
    let second = PlainDnsUpstream::start().await;
    let core = plain_dns_core(&[first.addr, second.addr]);

    let started = Instant::now();
    for resolver in [ReservedResolver::Cloudflare, ReservedResolver::Google] {
        assert_eq!(
            answers(&core, resolver, TRUNCATED_ON_UDP).await,
            vec![TCP_ANSWER]
        );
    }
    // Each batch fits in the lookup slots, so only the rate can refuse it.
    let mut codes = Vec::new();
    for batch in 0..16 {
        codes.extend(
            join_all((0..2 * MAX_CONCURRENT_LOOKUPS).map(|index| {
                let resolver = if index % 2 == 0 {
                    ReservedResolver::Cloudflare
                } else {
                    ReservedResolver::Google
                };
                response_code(&core, resolver, format!("host-{batch}-{index}.example."))
            }))
            .await,
        );
    }
    let elapsed = started.elapsed().as_secs_f64();

    let queries = first.udp_queries.load(Ordering::SeqCst) + first.tcp_queries.lock().len();
    let allowed = f64::from(PLAIN_DNS_QUERIES_PER_SECOND) * (1.0 + elapsed);
    assert!(
        queries as f64 <= allowed,
        "{queries} queries in {elapsed} s"
    );
    assert_eq!(second.udp_queries.load(Ordering::SeqCst), 0);
    assert!(second.tcp_queries.lock().is_empty());
    // Each truncated lookup sent two queries; each answered batch lookup one.
    assert_eq!(
        codes
            .iter()
            .filter(|code| **code == ResponseCode::NoError)
            .count()
            + 4,
        queries
    );
    assert!(codes.contains(&ResponseCode::ServFail));
}

// Hickory dials TCP for each truncated lookup that finds no pooled
// connection, so a cold burst dials many at once, and a rate refusal makes
// Hickory give up its connection. Neither may leave the upstream TCP
// connections held while the server keeps them open, or TCP fallback stays
// broken for the whole gateway.
#[tokio::test]
async fn truncated_bursts_with_rate_refusals_keep_tcp_fallback_working() {
    let limits = Arc::new(PlainDnsLimits::new());
    let upstream = PlainDnsUpstream::start().await;
    let core = plain_dns_core_with_limits(&[upstream.addr], limits.clone());
    let burst = |wave: &'static str, lookups: usize| {
        join_all((0..lookups).map(|index| {
            let resolver = if index % 2 == 0 {
                ReservedResolver::Cloudflare
            } else {
                ReservedResolver::Google
            };
            response_code(&core, resolver, format!("large-{wave}-{index}.example."))
        }))
    };

    let codes = burst("cold", 2 * MAX_CONCURRENT_LOOKUPS).await;
    assert!(codes.contains(&ResponseCode::ServFail));

    // Each lookup costs two queries; refill the bucket deterministically instead
    // of sleeping on wall-clock refill.
    limits.queries.refill_for_test();
    let codes = burst("warm", 32).await;
    assert!(
        codes.iter().all(|code| *code == ResponseCode::NoError),
        "{codes:?}"
    );
    // One connection for each reserved resolver.
    assert_eq!(upstream.tcp_connections.load(Ordering::SeqCst), 2);
}

// A query refused by the plain-DNS query rate fails as RateLimited and returns
// SERVFAIL without reaching the upstream server.
#[tokio::test]
async fn rate_refused_lookup_fails_as_rate_limited_without_querying_upstream() {
    let limits = Arc::new(PlainDnsLimits {
        queries: QueryRate::new(0, Instant::now()),
        ..PlainDnsLimits::new()
    });
    let upstream = PlainDnsUpstream::start().await;
    let resolver_set = Arc::new(
        HickoryResolverSet::new(
            &ResolverSlots::new(MAX_CONCURRENT_LOOKUPS),
            |_| plain_dns_servers([upstream.addr].into_iter()),
            |lookup_slots| GatewayRuntimeProvider {
                handle: TokioHandle::default(),
                outbound_mark: None,
                lookup_slots,
                plain_dns: Some(limits.clone()),
            },
            ATTEMPT_TIMEOUT,
        )
        .unwrap(),
    );
    let question = Query::query(
        Name::from_ascii("rate-limited.example.").unwrap(),
        RecordType::A,
    );
    let failure = resolver_set
        .lookup(ReservedResolver::Cloudflare, question)
        .await;
    assert!(
        matches!(failure, Err(ResolverFailure::RateLimited)),
        "expected ResolverFailure::RateLimited, got {:?}",
        failure.err()
    );

    let core = ReservedDnsCore::with_resolver(resolver_set, MAX_CONCURRENT_LOOKUPS, |_, _| true);
    let code = response_code(
        &core,
        ReservedResolver::Cloudflare,
        "rate-limited.example.".to_owned(),
    )
    .await;

    assert_eq!(code, ResponseCode::ServFail);
    assert_eq!(upstream.udp_queries.load(Ordering::SeqCst), 0);
    assert!(upstream.tcp_queries.lock().is_empty());
}

#[test]
fn the_query_rate_refills_at_its_rate_up_to_its_burst() {
    let start = Instant::now();
    let rate = QueryRate::new(4, start);
    let acquired = |at| (0..8).filter(|_| rate.try_acquire_at(at)).count();

    assert_eq!(acquired(start), 4);
    assert_eq!(acquired(start + Duration::from_millis(500)), 2);
    assert_eq!(acquired(start + Duration::from_secs(60)), 4);
}

// Callers read the clock before they take the bucket's lock, so a caller can
// bring an earlier time than the last refill. It must not credit again.
#[test]
fn the_query_rate_does_not_credit_a_time_twice() {
    let start = Instant::now();
    let rate = QueryRate::new(4, start);
    let acquired = |at| (0..8).filter(|_| rate.try_acquire_at(at)).count();
    let later = start + Duration::from_millis(500);

    assert_eq!(acquired(start), 4);
    assert_eq!(acquired(later), 2);
    assert_eq!(acquired(start), 0);
    assert_eq!(acquired(later), 0);
}

// SERVFAIL says one server could not answer, which the next may still do;
// Hickory's pool would return it as final. REFUSED is the server's policy and
// stays final, so the next server is not asked. Repeated questions also check
// that a SERVFAIL does not leave a UDP connection the pool keeps reusing.
#[tokio::test]
async fn servfail_goes_to_the_next_server_and_refused_does_not() {
    for (code, expected) in [
        (ResponseCode::ServFail, ResponseCode::NoError),
        (ResponseCode::Refused, ResponseCode::ServFail),
    ] {
        let failing = ResponseCodeUpstream::start(code).await;
        let healthy = PlainDnsUpstream::start().await;
        let core = plain_dns_core(&[failing.addr, healthy.addr]);
        tokio::time::timeout(Duration::from_secs(5), async {
            for query in 0..3 {
                let name = format!("q{query}.example.");
                assert_eq!(
                    response_code(&core, ReservedResolver::Cloudflare, name).await,
                    expected,
                    "{code:?} query {query}"
                );
            }
        })
        .await
        .unwrap();
        assert_eq!(failing.queries.load(Ordering::SeqCst), 3, "{code:?}");
        let healthy_queries = healthy.udp_queries.load(Ordering::SeqCst);
        if code == ResponseCode::ServFail {
            assert_eq!(healthy_queries, 3);
        } else {
            assert_eq!(healthy_queries, 0, "REFUSED must stay final");
        }
    }
}

// When every server answers SERVFAIL, the guest and the upstream response-code
// metric see the servers' SERVFAIL, not a transport failure.
#[tokio::test]
async fn servfail_from_every_server_is_reported_as_the_upstream_answer() {
    let first = ResponseCodeUpstream::start(ResponseCode::ServFail).await;
    let second = ResponseCodeUpstream::start(ResponseCode::ServFail).await;
    let core = plain_dns_core(&[first.addr, second.addr]);
    let lookup = tokio::time::timeout(
        Duration::from_secs(5),
        core.resolver.lookup(
            ReservedResolver::Cloudflare,
            Query::query(Name::from_ascii("both.example.").unwrap(), RecordType::A),
        ),
    )
    .await
    .unwrap();
    match lookup {
        Err(ResolverFailure::Upstream(ResponseCode::ServFail)) => {}
        Err(failure) => panic!("unexpected failure {failure:?}"),
        Ok(_) => panic!("unexpected answer"),
    }
    assert_eq!(second.queries.load(Ordering::SeqCst), 1);
}

// A UDP SERVFAIL with TC=1 must still retry over TCP rather than short-circuit
// as an immediate error inside Hickory's response-code conversion.
#[tokio::test]
async fn truncated_udp_servfail_retries_over_tcp() {
    let upstream = TruncatingTcpCodeUpstream::start(ResponseCode::ServFail, None).await;
    let core = plain_dns_core(&[upstream.addr]);

    let lookup = tokio::time::timeout(
        Duration::from_secs(5),
        core.resolver.lookup(
            ReservedResolver::Cloudflare,
            Query::query(
                Name::from_ascii("tc-servfail.example.").unwrap(),
                RecordType::A,
            ),
        ),
    )
    .await
    .unwrap()
    .expect("TCP retry after truncated UDP SERVFAIL must succeed");

    assert_eq!(lookup.code, ResponseCode::NoError);
    assert_eq!(
        lookup
            .answers
            .iter()
            .filter_map(|record| match record.data {
                RData::A(A(ip)) => Some(ip),
                _ => None,
            })
            .collect::<Vec<_>>(),
        vec![TCP_ANSWER]
    );
    assert_eq!(upstream.udp_queries.load(Ordering::SeqCst), 1);
    assert_eq!(upstream.tcp_queries.load(Ordering::SeqCst), 1);
}

// After UDP truncation switches the pool to TCP, a full TCP SERVFAIL must fail
// over to the next server and, if every server answers SERVFAIL, report
// Upstream(ServFail) rather than Transport(Truncated).
#[tokio::test]
async fn tcp_servfail_after_udp_truncation_fails_over_and_reports_upstream_servfail() {
    let first =
        TruncatingTcpCodeUpstream::start(ResponseCode::ServFail, Some(ResponseCode::ServFail))
            .await;
    let healthy = PlainDnsUpstream::start().await;
    let core = plain_dns_core(&[first.addr, healthy.addr]);

    let lookup = tokio::time::timeout(
        Duration::from_secs(5),
        core.resolver.lookup(
            ReservedResolver::Cloudflare,
            Query::query(
                Name::from_ascii("tcp-failover.example.").unwrap(),
                RecordType::A,
            ),
        ),
    )
    .await
    .unwrap()
    .expect("TCP SERVFAIL on server 1 must fail over to server 2");
    assert_eq!(lookup.code, ResponseCode::NoError);
    assert_eq!(first.udp_queries.load(Ordering::SeqCst), 1);
    assert_eq!(first.tcp_queries.load(Ordering::SeqCst), 1);
    assert_eq!(healthy.tcp_queries.lock().len(), 1);

    let first_all_fail =
        TruncatingTcpCodeUpstream::start(ResponseCode::NoError, Some(ResponseCode::ServFail)).await;
    let second_all_fail =
        TruncatingTcpCodeUpstream::start(ResponseCode::NoError, Some(ResponseCode::ServFail)).await;
    let core = plain_dns_core(&[first_all_fail.addr, second_all_fail.addr]);

    let failure = tokio::time::timeout(
        Duration::from_secs(5),
        core.resolver.lookup(
            ReservedResolver::Cloudflare,
            Query::query(
                Name::from_ascii("tcp-all-servfail.example.").unwrap(),
                RecordType::A,
            ),
        ),
    )
    .await
    .unwrap();
    match failure {
        Err(ResolverFailure::Upstream(ResponseCode::ServFail)) => {}
        Err(other) => panic!("expected Upstream(ServFail), got {other:?}"),
        Ok(_) => panic!("unexpected answer"),
    }
    assert_eq!(first_all_fail.tcp_queries.load(Ordering::SeqCst), 1);
    assert_eq!(second_all_fail.tcp_queries.load(Ordering::SeqCst), 1);
}

// Two lookups converging on the same CNAME target share Hickory's in-flight
// wire query. If every upstream answers SERVFAIL while only one waiter polls
// the shared query to completion, both waiters must report Upstream(ServFail)
// rather than Transport(NoConnections).
#[tokio::test]
async fn shared_cname_followers_both_see_upstream_servfail() {
    let release_servfail = Arc::new(tokio::sync::Notify::new());
    let server1_shared_received = Arc::new(tokio::sync::Notify::new());
    let server1 = SharedCnameServFailUpstream::start(
        true,
        Some(Arc::clone(&server1_shared_received)),
        Some(Arc::clone(&release_servfail)),
    )
    .await;
    let server2 = SharedCnameServFailUpstream::start(false, None, None).await;
    let resolvers = plain_dns_resolver_set(&[server1.addr, server2.addr]);

    let shared_query = Query::query(Name::from_ascii("shared.example.").unwrap(), RecordType::A);
    let mut waiter_a = Box::pin(resolvers.lookup(
        ReservedResolver::Cloudflare,
        Query::query(Name::from_ascii("a.example.").unwrap(), RecordType::A),
    ));
    let mut waiter_b = Box::pin(resolvers.lookup(
        ReservedResolver::Cloudflare,
        Query::query(Name::from_ascii("b.example.").unwrap(), RecordType::A),
    ));

    // Waiter A resolves a.example. -> shared.example. and parks on server 1.
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = server1_shared_received.notified() => {}
            _ = &mut waiter_a => panic!("waiter A finished before server 1 received shared query"),
        }
    })
    .await
    .unwrap();
    assert_eq!(server1.shared_queries.load(Ordering::SeqCst), 1);

    // Waiter B resolves b.example. -> shared.example. and attaches to A's
    // in-flight shared query without sending a second datagram.
    tokio::time::timeout(
        Duration::from_secs(5),
        drive_until(&mut waiter_b, || {
            resolvers
                .get(ReservedResolver::Cloudflare)
                .plain_dns_waiter_count(&shared_query)
                == 2
        }),
    )
    .await
    .unwrap();
    assert_eq!(server1.b_queries.load(Ordering::SeqCst), 1);
    assert_eq!(server1.shared_queries.load(Ordering::SeqCst), 1);

    // An unrelated query hitting a transport I/O error (UDP truncation into a
    // closed TCP connection) must not poison the shared CNAME query's SERVFAIL
    // classification for waiter B.
    let unrelated_io = tokio::time::timeout(
        Duration::from_secs(5),
        resolvers.lookup(
            ReservedResolver::Cloudflare,
            Query::query(Name::from_ascii("io-fail.example.").unwrap(), RecordType::A),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(unrelated_io, Err(ResolverFailure::Transport(_))));

    // Release server 1's SERVFAIL and drive only waiter A to completion; waiter B
    // never polls the failing wire stages on its own task.
    release_servfail.notify_one();
    let result_a = tokio::time::timeout(Duration::from_secs(5), waiter_a)
        .await
        .unwrap();
    let result_b = tokio::time::timeout(Duration::from_secs(5), waiter_b)
        .await
        .unwrap();

    match result_a {
        Err(ResolverFailure::Upstream(ResponseCode::ServFail)) => {}
        Err(other) => panic!("waiter A expected Upstream(ServFail), got {other:?}"),
        Ok(_) => panic!("waiter A got unexpected answer"),
    }
    match result_b {
        Err(ResolverFailure::Upstream(ResponseCode::ServFail)) => {}
        Err(other) => panic!("waiter B expected Upstream(ServFail), got {other:?}"),
        Ok(_) => panic!("waiter B got unexpected answer"),
    }
    assert!(!resolvers.get(ReservedResolver::Cloudflare).was_replaced());
    assert_eq!(server2.shared_queries.load(Ordering::SeqCst), 1);
}

// With `preserve_intermediates` enabled, Hickory still queries a CNAME target
// even when an intermediate hop bundles an address for that target, because the
// earlier hop populated `preserved_records`. Followers joining the shared
// intermediate lookup must still see Upstream(ServFail) without triggering a
// resolver rebuild.
#[tokio::test]
async fn bundled_cname_target_follow_up_preserves_upstream_servfail() {
    let release_servfail = Arc::new(tokio::sync::Notify::new());
    let server1_target_received = Arc::new(tokio::sync::Notify::new());
    let server1 = BundledCnameTargetServFailUpstream::start(
        true,
        Some(Arc::clone(&server1_target_received)),
        Some(Arc::clone(&release_servfail)),
    )
    .await;
    let server2 = BundledCnameTargetServFailUpstream::start(false, None, None).await;
    let resolvers = plain_dns_resolver_set(&[server1.addr, server2.addr]);

    let mid_query = Query::query(Name::from_ascii("mid.example.").unwrap(), RecordType::A);
    let mut waiter_a = Box::pin(resolvers.lookup(
        ReservedResolver::Cloudflare,
        Query::query(Name::from_ascii("a.example.").unwrap(), RecordType::A),
    ));
    let mut waiter_b = Box::pin(resolvers.lookup(
        ReservedResolver::Cloudflare,
        Query::query(Name::from_ascii("b.example.").unwrap(), RecordType::A),
    ));

    // Waiter A resolves a.example. -> mid.example. (CNAME-only), then
    // mid.example. -> CNAME target.example. + A(target.example.), then parks on
    // server 1's withheld SERVFAIL for target.example.
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = server1_target_received.notified() => {}
            _ = &mut waiter_a => panic!("waiter A finished before server 1 received target query"),
        }
    })
    .await
    .unwrap();
    assert_eq!(server1.target_queries.load(Ordering::SeqCst), 1);

    // Waiter B resolves b.example. -> mid.example., receives the bundled
    // CNAME target.example. + A(target.example.) reply, and attaches to waiter
    // A's in-flight shared target.example. lookup without sending a second
    // target query.
    tokio::time::timeout(
        Duration::from_secs(5),
        drive_until(&mut waiter_b, || {
            server1.mid_queries.load(Ordering::SeqCst) == 2
                && resolvers
                    .get(ReservedResolver::Cloudflare)
                    .plain_dns_active_stages(&mid_query)
                    == 0
        }),
    )
    .await
    .unwrap();
    assert_eq!(server1.mid_queries.load(Ordering::SeqCst), 2);
    assert_eq!(server1.target_queries.load(Ordering::SeqCst), 1);

    release_servfail.notify_one();
    let result_a = tokio::time::timeout(Duration::from_secs(5), waiter_a)
        .await
        .unwrap();
    let result_b = tokio::time::timeout(Duration::from_secs(5), waiter_b)
        .await
        .unwrap();

    match result_a {
        Err(ResolverFailure::Upstream(ResponseCode::ServFail)) => {}
        Err(other) => panic!("waiter A expected Upstream(ServFail), got {other:?}"),
        Ok(_) => panic!("waiter A got unexpected answer"),
    }
    match result_b {
        Err(ResolverFailure::Upstream(ResponseCode::ServFail)) => {}
        Err(other) => panic!("waiter B expected Upstream(ServFail), got {other:?}"),
        Ok(_) => panic!("waiter B got unexpected answer"),
    }
    assert!(!resolvers.get(ReservedResolver::Cloudflare).was_replaced());
    assert_eq!(server1.target_queries.load(Ordering::SeqCst), 1);
    assert_eq!(server2.target_queries.load(Ordering::SeqCst), 1);
}

// A real Busy -> NoConnections wedge on one query must still trigger
// RecoveringResolver rebuild even when unrelated queries concurrently receive
// SERVFAIL from upstream.
#[tokio::test]
async fn wedged_resolver_rebuilds_while_unrelated_names_servfail() {
    let other_received = Arc::new(tokio::sync::Notify::new());
    let release_other = Arc::new(tokio::sync::Notify::new());
    let blocker1_received = Arc::new(tokio::sync::Notify::new());
    let blocker2_received = Arc::new(tokio::sync::Notify::new());
    let release_blockers = Arc::new(tokio::sync::Notify::new());
    let cached_queries = Arc::new(AtomicUsize::new(0));

    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = tcp.local_addr().unwrap();
    {
        let other_received = Arc::clone(&other_received);
        let release_other = Arc::clone(&release_other);
        let blocker1_received = Arc::clone(&blocker1_received);
        let blocker2_received = Arc::clone(&blocker2_received);
        let release_blockers = Arc::clone(&release_blockers);
        let cached_queries = Arc::clone(&cached_queries);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = tcp.accept().await else {
                    break;
                };
                let (mut reader, writer) = stream.into_split();
                let writer = Arc::new(tokio::sync::Mutex::new(writer));
                let other_received = Arc::clone(&other_received);
                let release_other = Arc::clone(&release_other);
                let blocker1_received = Arc::clone(&blocker1_received);
                let blocker2_received = Arc::clone(&blocker2_received);
                let release_blockers = Arc::clone(&release_blockers);
                let cached_queries = Arc::clone(&cached_queries);
                tokio::spawn(async move {
                    while let Ok(length) = reader.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        if reader.read_exact(&mut wire).await.is_err() {
                            break;
                        }
                        let writer = Arc::clone(&writer);
                        let other_received = Arc::clone(&other_received);
                        let release_other = Arc::clone(&release_other);
                        let blocker1_received = Arc::clone(&blocker1_received);
                        let blocker2_received = Arc::clone(&blocker2_received);
                        let release_blockers = Arc::clone(&release_blockers);
                        let cached_queries = Arc::clone(&cached_queries);
                        tokio::spawn(async move {
                            let request = Message::from_vec(&wire).unwrap();
                            let name = request.queries[0].name.to_string();
                            let mut response = request.into_response();
                            match name.as_str() {
                                "cached.example." => {
                                    cached_queries.fetch_add(1, Ordering::SeqCst);
                                    answer(&mut response, TCP_ANSWER);
                                }
                                "other.example." => {
                                    other_received.notify_one();
                                    release_other.notified().await;
                                    response.metadata.response_code = ResponseCode::ServFail;
                                }
                                "blocker1.example." => {
                                    blocker1_received.notify_one();
                                    release_blockers.notified().await;
                                    answer(&mut response, TCP_ANSWER);
                                }
                                "blocker2.example." => {
                                    blocker2_received.notify_one();
                                    release_blockers.notified().await;
                                    answer(&mut response, TCP_ANSWER);
                                }
                                _ => {
                                    answer(&mut response, TCP_ANSWER);
                                }
                            }
                            let wire = response.to_vec().unwrap();
                            let mut frame =
                                u16::try_from(wire.len()).unwrap().to_be_bytes().to_vec();
                            frame.extend_from_slice(&wire);
                            let _ = writer.lock().await.write_all(&frame).await;
                        });
                    }
                });
            }
        });
    }

    let limits = Arc::new(PlainDnsLimits::new());
    let mut tcp_config = ConnectionConfig::tcp();
    tcp_config.port = addr.port();
    let servers = vec![NameServerConfig::new(addr.ip(), true, vec![tcp_config])];
    let mut options = ResolverOpts::default();
    options.timeout = Duration::from_secs(2);
    options.attempts = 0;
    options.cache_size = CACHE_ENTRIES_PER_RESOLVER;
    options.use_hosts_file = ResolveHosts::Never;
    options.num_concurrent_reqs = 1;
    // Cap the pooled TCP multiplexer to two active requests so two held queries
    // force a third concurrent lookup into Busy -> NoConnections.
    options.max_active_requests = 2;
    options.preserve_intermediates = true;
    options.server_ordering_strategy = ServerOrderingStrategy::UserProvidedOrder;
    let resolver = RecoveringResolver::new(
        ResolverConfig::from_parts(None, Vec::new(), servers),
        options,
        GatewayRuntimeProvider {
            handle: TokioHandle::default(),
            outbound_mark: None,
            lookup_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_LOOKUPS)),
            plain_dns: Some(limits),
        },
        ReservedResolver::Cloudflare,
    )
    .unwrap();

    // 1. Warm the resolver cache so a rebuild is observable via cache eviction.
    let cached_query = Query::query(Name::from_ascii("cached.example.").unwrap(), RecordType::A);
    resolver
        .lookup(ReservedResolver::Cloudflare, &cached_query)
        .await
        .unwrap();
    assert_eq!(cached_queries.load(Ordering::SeqCst), 1);

    // 2. Fill both active-request slots on the pooled TCP connection with an
    // unrelated query that will return SERVFAIL and a held blocker query.
    let other_query = Query::query(Name::from_ascii("other.example.").unwrap(), RecordType::A);
    let mut other_fut = Box::pin(resolver.lookup(ReservedResolver::Cloudflare, &other_query));
    let other_seen = other_received.notified();
    tokio::pin!(other_seen);
    loop {
        assert!(poll_once(&mut other_fut).await.is_none());
        tokio::select! {
            _ = &mut other_seen => break,
            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }

    let blocker1_query = Query::query(
        Name::from_ascii("blocker1.example.").unwrap(),
        RecordType::A,
    );
    let mut blocker1_fut = Box::pin(resolver.lookup(ReservedResolver::Cloudflare, &blocker1_query));
    let blocker1_seen = blocker1_received.notified();
    tokio::pin!(blocker1_seen);
    loop {
        assert!(poll_once(&mut blocker1_fut).await.is_none());
        tokio::select! {
            _ = &mut blocker1_seen => break,
            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }

    // 3. Start wedged.example.: both TCP slots are full, so it hits Busy and
    // enters Hickory's backoff loop.
    let wedged_query = Query::query(Name::from_ascii("wedged.example.").unwrap(), RecordType::A);
    let mut wedged_fut = Box::pin(resolver.lookup(ReservedResolver::Cloudflare, &wedged_query));
    assert!(poll_once(&mut wedged_fut).await.is_none());

    // 4. Release other.example.'s SERVFAIL while wedged.example. is in flight,
    // then immediately refill the freed slot with blocker2.example. so every
    // Busy retry of wedged.example. still hits Busy -> NoConnections.
    release_other.notify_one();
    let other_res = tokio::time::timeout(Duration::from_secs(2), other_fut)
        .await
        .unwrap();
    assert!(matches!(
        other_res,
        Err(NetError::Dns(DnsError::ResponseCode(
            ResponseCode::ServFail
        )))
    ));

    let blocker2_query = Query::query(
        Name::from_ascii("blocker2.example.").unwrap(),
        RecordType::A,
    );
    let mut blocker2_fut = Box::pin(resolver.lookup(ReservedResolver::Cloudflare, &blocker2_query));
    let blocker2_seen = blocker2_received.notified();
    tokio::pin!(blocker2_seen);
    loop {
        assert!(poll_once(&mut blocker2_fut).await.is_none());
        tokio::select! {
            _ = &mut blocker2_seen => break,
            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }

    let wedged_res = tokio::time::timeout(Duration::from_secs(5), wedged_fut)
        .await
        .unwrap();
    assert!(
        matches!(wedged_res, Err(NetError::NoConnections)),
        "expected wedged lookup to surface NoConnections rather than unrelated ServFail, got {wedged_res:?}"
    );

    release_blockers.notify_waiters();
    blocker1_fut.await.unwrap();
    blocker2_fut.await.unwrap();

    // Rebuilding the resolver dropped its cache, so cached.example. hits
    // upstream a second time.
    resolver
        .lookup(ReservedResolver::Cloudflare, &cached_query)
        .await
        .unwrap();
    assert_eq!(
        cached_queries.load(Ordering::SeqCst),
        2,
        "RecoveringResolver must rebuild on NoConnections even after an unrelated SERVFAIL"
    );
}

// When an earlier server times out and the final server answers SERVFAIL,
// Hickory's pool keeps Timeout over the synthetic SERVFAIL I/O error; report
// Upstream(ServFail) instead, while still reporting Timeout when the final
// server times out after an earlier SERVFAIL.
#[tokio::test]
async fn timeout_then_terminal_servfail_reports_upstream_servfail() {
    let silent = SilentUpstream::start().await;
    let servfail = ResponseCodeUpstream::start(ResponseCode::ServFail).await;

    let timeout_then_servfail =
        plain_dns_core_with_timeout(&[silent.addr, servfail.addr], Duration::from_millis(400));
    let failure = tokio::time::timeout(
        Duration::from_secs(5),
        timeout_then_servfail.resolver.lookup(
            ReservedResolver::Cloudflare,
            Query::query(
                Name::from_ascii("timeout-then-servfail.example.").unwrap(),
                RecordType::A,
            ),
        ),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            failure,
            Err(ResolverFailure::Upstream(ResponseCode::ServFail))
        ),
        "expected Upstream(ServFail), got {:?}",
        failure.err()
    );
    assert_eq!(servfail.queries.load(Ordering::SeqCst), 1);

    let servfail_then_timeout =
        plain_dns_core_with_timeout(&[servfail.addr, silent.addr], Duration::from_millis(400));
    let failure = tokio::time::timeout(
        Duration::from_secs(5),
        servfail_then_timeout.resolver.lookup(
            ReservedResolver::Cloudflare,
            Query::query(
                Name::from_ascii("servfail-then-timeout.example.").unwrap(),
                RecordType::A,
            ),
        ),
    )
    .await
    .unwrap();
    assert!(
        matches!(failure, Err(ResolverFailure::Timeout)),
        "expected Timeout when final server timed out, got {:?}",
        failure.err()
    );
    assert_eq!(servfail.queries.load(Ordering::SeqCst), 2);
}

fn plain_dns_resolver_set(servers: &[SocketAddr]) -> Arc<HickoryResolverSet> {
    let limits = Arc::new(PlainDnsLimits::new());
    Arc::new(
        HickoryResolverSet::new(
            &ResolverSlots::new(MAX_CONCURRENT_LOOKUPS),
            |_| plain_dns_servers(servers.iter().copied()),
            |lookup_slots| GatewayRuntimeProvider {
                handle: TokioHandle::default(),
                outbound_mark: None,
                lookup_slots,
                plain_dns: Some(limits.clone()),
            },
            ATTEMPT_TIMEOUT,
        )
        .unwrap(),
    )
}

/// A core whose two reserved resolvers ask `servers` over plain DNS, built as
/// [`ReservedDnsCore::new`] builds it except for the outbound mark.
fn plain_dns_core(servers: &[SocketAddr]) -> ReservedDnsCore {
    plain_dns_core_with_limits(servers, Arc::new(PlainDnsLimits::new()))
}

fn plain_dns_core_with_timeout(
    servers: &[SocketAddr],
    attempt_timeout: Duration,
) -> ReservedDnsCore {
    plain_dns_core_with_limits_and_timeout(
        servers,
        Arc::new(PlainDnsLimits::new()),
        attempt_timeout,
    )
}

fn plain_dns_core_with_limits(
    servers: &[SocketAddr],
    limits: Arc<PlainDnsLimits>,
) -> ReservedDnsCore {
    plain_dns_core_with_limits_and_timeout(servers, limits, ATTEMPT_TIMEOUT)
}

fn plain_dns_core_with_limits_and_timeout(
    servers: &[SocketAddr],
    limits: Arc<PlainDnsLimits>,
    attempt_timeout: Duration,
) -> ReservedDnsCore {
    ReservedDnsCore::with_resolver(
        Arc::new(
            HickoryResolverSet::new(
                &ResolverSlots::new(MAX_CONCURRENT_LOOKUPS),
                |_| plain_dns_servers(servers.iter().copied()),
                |lookup_slots| GatewayRuntimeProvider {
                    handle: TokioHandle::default(),
                    outbound_mark: None,
                    lookup_slots,
                    plain_dns: Some(limits.clone()),
                },
                attempt_timeout,
            )
            .unwrap(),
        ),
        MAX_CONCURRENT_LOOKUPS,
        |_, _| true,
    )
}

fn plain_dns_resolver_with_timeout(
    servers: &[SocketAddr],
    limits: Arc<PlainDnsLimits>,
    attempt_timeout: Duration,
) -> RecoveringResolver {
    build_hickory_resolver(
        ReservedResolver::Cloudflare,
        plain_dns_servers(servers.iter().copied()),
        GatewayRuntimeProvider {
            handle: TokioHandle::default(),
            outbound_mark: None,
            lookup_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_LOOKUPS)),
            plain_dns: Some(limits),
        },
        attempt_timeout,
    )
    .unwrap()
}

async fn resolver_a_answers(resolver: &RecoveringResolver, name: &str) -> Vec<Ipv4Addr> {
    let query = Query::query(Name::from_ascii(name).unwrap(), RecordType::A);
    let lookup = resolver
        .lookup(ReservedResolver::Cloudflare, &query)
        .await
        .unwrap();
    lookup
        .answers()
        .iter()
        .filter_map(|record| match record.data {
            RData::A(A(ip)) => Some(ip),
            _ => None,
        })
        .collect()
}

async fn answers(core: &ReservedDnsCore, resolver: ReservedResolver, name: &str) -> Vec<Ipv4Addr> {
    let reply = reply(core, resolver, name).await;
    assert_eq!(reply.metadata.response_code, ResponseCode::NoError);
    reply
        .answers
        .iter()
        .filter_map(|record| match record.data {
            RData::A(A(ip)) => Some(ip),
            _ => None,
        })
        .collect()
}

async fn response_code(
    core: &ReservedDnsCore,
    resolver: ReservedResolver,
    name: String,
) -> ResponseCode {
    reply(core, resolver, &name).await.metadata.response_code
}

async fn reply(core: &ReservedDnsCore, resolver: ReservedResolver, name: &str) -> Message {
    let mut message = Message::new(0x1234, MessageType::Query, OpCode::Query);
    message.metadata.recursion_desired = true;
    message
        .queries
        .push(Query::query(Name::from_ascii(name).unwrap(), RecordType::A));
    let ResolveOutcome::Reply(reply) = core
        .resolve(
            "test",
            resolver,
            &message.to_vec().unwrap(),
            &NetworkPolicyV1::allow_all(),
            &CancellationToken::new(),
        )
        .await
    else {
        panic!("resolution unexpectedly cancelled");
    };
    Message::from_vec(&reply).unwrap()
}

/// A UDP resolver that never answers, and records what it receives.
struct SilentUpstream {
    addr: SocketAddr,
    /// The question name of each datagram, in arrival order.
    names: Arc<parking_lot::Mutex<Vec<String>>>,
    /// The distinct source ports, one for each gateway socket.
    ports: Arc<parking_lot::Mutex<HashSet<u16>>>,
    received: watch::Sender<usize>,
}

impl SilentUpstream {
    async fn start() -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let names: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
        let ports: Arc<parking_lot::Mutex<HashSet<u16>>> = Arc::default();
        let (received, _) = watch::channel(0usize);
        let (recorded, seen, count) = (names.clone(), ports.clone(), received.clone());
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let query = Message::from_vec(&buffer[..length]).unwrap();
                recorded.lock().push(query.queries[0].name.to_ascii());
                seen.lock().insert(peer.port());
                count.send_modify(|received| *received += 1);
            }
        });
        Self {
            addr,
            names,
            ports,
            received,
        }
    }

    async fn until_received(&self, expected: usize) {
        self.received
            .subscribe()
            .wait_for(|received| *received >= expected)
            .await
            .unwrap();
    }
}

/// A UDP resolver that answers every question with `code` and no records.
struct ResponseCodeUpstream {
    addr: SocketAddr,
    queries: Arc<AtomicUsize>,
}

impl ResponseCodeUpstream {
    async fn start(code: ResponseCode) -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let queries = Arc::<AtomicUsize>::default();
        let count = queries.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                count.fetch_add(1, Ordering::SeqCst);
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.response_code = code;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        Self { addr, queries }
    }
}

/// A resolver that answers UDP with `udp_code` and `TC=1`, and answers TCP
/// either with `tcp_code` (when `Some`) or with `TCP_ANSWER`.
struct TruncatingTcpCodeUpstream {
    addr: SocketAddr,
    udp_queries: Arc<AtomicUsize>,
    tcp_queries: Arc<AtomicUsize>,
}

impl TruncatingTcpCodeUpstream {
    async fn start(udp_code: ResponseCode, tcp_code: Option<ResponseCode>) -> Self {
        let (udp, tcp, addr) = bind_udp_and_tcp().await;
        let udp_queries = Arc::<AtomicUsize>::default();
        let udp_count = udp_queries.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                udp_count.fetch_add(1, Ordering::SeqCst);
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.response_code = udp_code;
                response.metadata.truncation = true;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let tcp_queries = Arc::<AtomicUsize>::default();
        let tcp_count = tcp_queries.clone();
        tokio::spawn(async move {
            loop {
                let mut stream = tcp.accept().await.unwrap().0;
                let count = tcp_count.clone();
                tokio::spawn(async move {
                    while let Ok(length) = stream.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        if stream.read_exact(&mut wire).await.is_err() {
                            break;
                        }
                        count.fetch_add(1, Ordering::SeqCst);
                        let mut response = Message::from_vec(&wire).unwrap().into_response();
                        if let Some(code) = tcp_code {
                            response.metadata.response_code = code;
                        } else {
                            answer(&mut response, TCP_ANSWER);
                        }
                        let wire = response.to_vec().unwrap();
                        let mut frame = u16::try_from(wire.len()).unwrap().to_be_bytes().to_vec();
                        frame.extend_from_slice(&wire);
                        if stream.write_all(&frame).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Self {
            addr,
            udp_queries,
            tcp_queries,
        }
    }
}

/// Answers `a.example.` and `b.example.` with `CNAME shared.example.`, and
/// answers `shared.example.` with `SERVFAIL` (optionally waiting on `release`).
struct SharedCnameServFailUpstream {
    addr: SocketAddr,
    b_queries: Arc<AtomicUsize>,
    shared_queries: Arc<AtomicUsize>,
}

impl SharedCnameServFailUpstream {
    async fn start(
        answer_cnames: bool,
        on_shared: Option<Arc<tokio::sync::Notify>>,
        release: Option<Arc<tokio::sync::Notify>>,
    ) -> Self {
        let (udp, tcp, addr) = bind_udp_and_tcp().await;
        let udp = Arc::new(udp);
        // Own the matching TCP port so truncated-UDP fallback fails cleanly
        // against this fixture instead of dialing an unrelated port.
        tokio::spawn(async move {
            while let Ok((stream, _)) = tcp.accept().await {
                drop(stream);
            }
        });
        let b_queries = Arc::<AtomicUsize>::default();
        let shared_queries = Arc::<AtomicUsize>::default();
        let b_count = b_queries.clone();
        let shared_count = shared_queries.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                let name = response.queries[0].name.clone();
                match name.to_ascii().as_str() {
                    "a.example." | "b.example." if answer_cnames => {
                        if name.to_ascii() == "b.example." {
                            b_count.fetch_add(1, Ordering::SeqCst);
                        }
                        response.answers.push(Record::from_rdata(
                            name,
                            60,
                            RData::CNAME(CNAME(Name::from_ascii("shared.example.").unwrap())),
                        ));
                        udp.send_to(&response.to_vec().unwrap(), peer)
                            .await
                            .unwrap();
                    }
                    "shared.example." => {
                        shared_count.fetch_add(1, Ordering::SeqCst);
                        if let Some(notify) = &on_shared {
                            notify.notify_one();
                        }
                        let udp = Arc::clone(&udp);
                        let release = release.clone();
                        tokio::spawn(async move {
                            if let Some(release) = release {
                                release.notified().await;
                            }
                            response.metadata.response_code = ResponseCode::ServFail;
                            udp.send_to(&response.to_vec().unwrap(), peer)
                                .await
                                .unwrap();
                        });
                    }
                    "io-fail.example." => {
                        response.metadata.truncation = true;
                        udp.send_to(&response.to_vec().unwrap(), peer)
                            .await
                            .unwrap();
                    }
                    other => panic!("unexpected query: {other}"),
                }
            }
        });
        Self {
            addr,
            b_queries,
            shared_queries,
        }
    }
}

/// Answers `a.example.` and `b.example.` with `CNAME mid.example.`, answers
/// `mid.example.` with both `CNAME target.example.` and `A target.example.`,
/// and answers `target.example.` with `SERVFAIL` (optionally waiting on
/// `release`).
struct BundledCnameTargetServFailUpstream {
    addr: SocketAddr,
    mid_queries: Arc<AtomicUsize>,
    target_queries: Arc<AtomicUsize>,
}

impl BundledCnameTargetServFailUpstream {
    async fn start(
        answer_cnames: bool,
        on_target: Option<Arc<tokio::sync::Notify>>,
        release: Option<Arc<tokio::sync::Notify>>,
    ) -> Self {
        let udp = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        let addr = udp.local_addr().unwrap();
        let mid_queries = Arc::<AtomicUsize>::default();
        let target_queries = Arc::<AtomicUsize>::default();
        let mid_count = mid_queries.clone();
        let target_count = target_queries.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                let name = response.queries[0].name.clone();
                match name.to_ascii().as_str() {
                    "a.example." | "b.example." if answer_cnames => {
                        response.answers.push(Record::from_rdata(
                            name,
                            60,
                            RData::CNAME(CNAME(Name::from_ascii("mid.example.").unwrap())),
                        ));
                        udp.send_to(&response.to_vec().unwrap(), peer)
                            .await
                            .unwrap();
                    }
                    "mid.example." if answer_cnames => {
                        mid_count.fetch_add(1, Ordering::SeqCst);
                        let target = Name::from_ascii("target.example.").unwrap();
                        response.answers.push(Record::from_rdata(
                            name,
                            60,
                            RData::CNAME(CNAME(target.clone())),
                        ));
                        response.answers.push(Record::from_rdata(
                            target,
                            60,
                            RData::A(A(Ipv4Addr::new(198, 51, 100, 7))),
                        ));
                        udp.send_to(&response.to_vec().unwrap(), peer)
                            .await
                            .unwrap();
                    }
                    "target.example." => {
                        target_count.fetch_add(1, Ordering::SeqCst);
                        if let Some(notify) = &on_target {
                            notify.notify_one();
                        }
                        let udp = Arc::clone(&udp);
                        let release = release.clone();
                        tokio::spawn(async move {
                            if let Some(release) = release {
                                release.notified().await;
                            }
                            response.metadata.response_code = ResponseCode::ServFail;
                            udp.send_to(&response.to_vec().unwrap(), peer)
                                .await
                                .unwrap();
                        });
                    }
                    other => panic!("unexpected query: {other}"),
                }
            }
        });
        Self {
            addr,
            mid_queries,
            target_queries,
        }
    }
}

/// Bind a UDP socket and TCP listener on the same localhost port, retrying if
/// another parallel test already holds the matching TCP port.
async fn bind_udp_and_tcp() -> (UdpSocket, TcpListener, SocketAddr) {
    for _ in 0..32 {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        match TcpListener::bind(addr).await {
            Ok(tcp) => return (udp, tcp, addr),
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => continue,
            Err(error) => panic!("failed to bind test TCP listener on {addr}: {error}"),
        }
    }
    panic!("failed to bind matching localhost UDP and TCP ports after 32 attempts");
}

/// A resolver that truncates every UDP answer, and accepts TCP connections
/// but never answers on them.
struct StallingTcpUpstream {
    addr: SocketAddr,
    tcp_connections: Arc<AtomicUsize>,
}

impl StallingTcpUpstream {
    async fn start() -> Self {
        let (udp, tcp, addr) = bind_udp_and_tcp().await;
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.truncation = true;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let tcp_connections = Arc::<AtomicUsize>::default();
        let count = tcp_connections.clone();
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(tcp.accept().await.unwrap().0);
                count.fetch_add(1, Ordering::SeqCst);
            }
        });
        Self {
            addr,
            tcp_connections,
        }
    }
}

/// A resolver that ignores UDP until armed, then waits `udp_delay` before
/// sending a truncated UDP answer, holds the remaining upstream TCP permits for
/// `connect_delay` so the TCP connect waits, and accepts TCP connections
/// without answering.
struct DelayedStallingTcpUpstream {
    addr: SocketAddr,
    armed: Arc<AtomicBool>,
    truncated_replies: Arc<AtomicUsize>,
    held_permits: Arc<AtomicUsize>,
    tcp_connections: Arc<AtomicUsize>,
    first_tcp_accepted_at: Arc<parking_lot::Mutex<Option<tokio::time::Instant>>>,
}

impl DelayedStallingTcpUpstream {
    async fn start(
        udp_delay: Duration,
        connect_delay: Duration,
        tcp_permits: Arc<Semaphore>,
    ) -> Self {
        let (udp, tcp, addr) = bind_udp_and_tcp().await;
        let armed = Arc::new(AtomicBool::new(false));
        let udp_armed = armed.clone();
        let truncated_replies = Arc::<AtomicUsize>::default();
        let replies = truncated_replies.clone();
        let held_permits = Arc::<AtomicUsize>::default();
        let permits_held = held_permits.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                if !udp_armed.load(Ordering::Acquire) {
                    continue;
                }
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.truncation = true;
                tokio::time::sleep(udp_delay).await;
                let available = tcp_permits.available_permits();
                let permits = tcp_permits
                    .clone()
                    .acquire_many_owned(u32::try_from(available).unwrap())
                    .await
                    .unwrap();
                permits_held.store(available, Ordering::SeqCst);
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
                replies.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    tokio::time::sleep(connect_delay).await;
                    drop(permits);
                });
            }
        });
        let tcp_connections = Arc::<AtomicUsize>::default();
        let count = tcp_connections.clone();
        let first_tcp_accepted_at: Arc<parking_lot::Mutex<Option<tokio::time::Instant>>> =
            Arc::default();
        let accepted_at = Arc::clone(&first_tcp_accepted_at);
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(tcp.accept().await.unwrap().0);
                accepted_at
                    .lock()
                    .get_or_insert_with(tokio::time::Instant::now);
                count.fetch_add(1, Ordering::SeqCst);
            }
        });
        Self {
            addr,
            armed,
            truncated_replies,
            held_permits,
            tcp_connections,
            first_tcp_accepted_at,
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::Release);
    }

    fn first_tcp_accepted_at(&self) -> Option<tokio::time::Instant> {
        *self.first_tcp_accepted_at.lock()
    }
}

/// A UDP resolver that waits `delay` before answering.
struct DelayedUdpUpstream {
    addr: SocketAddr,
}

impl DelayedUdpUpstream {
    async fn start(delay: Duration) -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                answer(&mut response, UDP_ANSWER);
                tokio::time::sleep(delay).await;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        Self { addr }
    }
}

/// A resolver that truncates every UDP query, never closes a TCP connection
/// from the server side, and can be switched between answering and stalling on
/// TCP while reporting accepted and client-closed TCP connections.
struct ToggleableTcpUpstream {
    addr: SocketAddr,
    stall: Arc<AtomicBool>,
    connections: watch::Sender<(usize, usize)>,
}

impl ToggleableTcpUpstream {
    async fn start() -> Self {
        let (udp, tcp, addr) = bind_udp_and_tcp().await;
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.truncation = true;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let stall = Arc::new(AtomicBool::new(false));
        let (connections, _) = watch::channel((0usize, 0usize));
        let tcp_stall = stall.clone();
        let tcp_connections = connections.clone();
        tokio::spawn(async move {
            loop {
                let mut stream = tcp.accept().await.unwrap().0;
                tcp_connections.send_modify(|(accepted, _)| *accepted += 1);
                let stall = tcp_stall.clone();
                let connections = tcp_connections.clone();
                tokio::spawn(async move {
                    while let Ok(length) = stream.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        if stream.read_exact(&mut wire).await.is_err() {
                            break;
                        }
                        if stall.load(Ordering::Acquire) {
                            continue;
                        }
                        let mut response = Message::from_vec(&wire).unwrap().into_response();
                        answer(&mut response, TCP_ANSWER);
                        let wire = response.to_vec().unwrap();
                        let mut frame = u16::try_from(wire.len()).unwrap().to_be_bytes().to_vec();
                        frame.extend_from_slice(&wire);
                        if stream.write_all(&frame).await.is_err() {
                            break;
                        }
                    }
                    connections.send_modify(|(_, closed)| *closed += 1);
                });
            }
        });
        Self {
            addr,
            stall,
            connections,
        }
    }

    fn set_stall(&self, stall: bool) {
        self.stall.store(stall, Ordering::Release);
    }

    fn accepted(&self) -> usize {
        self.connections.borrow().0
    }

    async fn until_closed(&self, expected: usize) {
        self.connections
            .subscribe()
            .wait_for(|(_, closed)| *closed >= expected)
            .await
            .unwrap();
    }
}

/// A resolver on one loopback port that answers over UDP, except that it
/// truncates [`TRUNCATED_ON_UDP`] and other names that start with `large`,
/// and answers every question over TCP. It never closes a TCP connection.
struct PlainDnsUpstream {
    addr: SocketAddr,
    udp_queries: Arc<AtomicUsize>,
    tcp_queries: Arc<parking_lot::Mutex<Vec<String>>>,
    tcp_query_times: Arc<parking_lot::Mutex<Vec<(String, tokio::time::Instant)>>>,
    tcp_connections: Arc<AtomicUsize>,
}

impl PlainDnsUpstream {
    async fn start() -> Self {
        Self::start_with_tcp_delay(Duration::ZERO).await
    }

    async fn start_with_tcp_delay(tcp_delay: Duration) -> Self {
        let (udp, tcp, addr) = bind_udp_and_tcp().await;
        let tcp_queries: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
        let tcp_query_times: Arc<parking_lot::Mutex<Vec<(String, tokio::time::Instant)>>> =
            Arc::default();
        let udp_queries = Arc::<AtomicUsize>::default();
        let count = udp_queries.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                count.fetch_add(1, Ordering::SeqCst);
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                if response.queries[0].name.to_ascii().starts_with("large") {
                    response.metadata.truncation = true;
                } else {
                    answer(&mut response, UDP_ANSWER);
                }
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let queries = Arc::clone(&tcp_queries);
        let query_times = Arc::clone(&tcp_query_times);
        let tcp_connections = Arc::<AtomicUsize>::default();
        let accepted = tcp_connections.clone();
        tokio::spawn(async move {
            loop {
                let mut stream = tcp.accept().await.unwrap().0;
                accepted.fetch_add(1, Ordering::SeqCst);
                let queries = Arc::clone(&queries);
                let query_times = Arc::clone(&query_times);
                tokio::spawn(async move {
                    while let Ok(length) = stream.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        stream.read_exact(&mut wire).await.unwrap();
                        let received_at = tokio::time::Instant::now();
                        let mut response = Message::from_vec(&wire).unwrap().into_response();
                        let name = response.queries[0].name.to_ascii();
                        query_times.lock().push((name.clone(), received_at));
                        if !tcp_delay.is_zero() {
                            tokio::time::sleep(tcp_delay).await;
                        }
                        queries.lock().push(name);
                        answer(&mut response, TCP_ANSWER);
                        let wire = response.to_vec().unwrap();
                        let mut frame = u16::try_from(wire.len()).unwrap().to_be_bytes().to_vec();
                        frame.extend_from_slice(&wire);
                        stream.write_all(&frame).await.unwrap();
                    }
                });
            }
        });
        Self {
            addr,
            udp_queries,
            tcp_queries,
            tcp_query_times,
            tcp_connections,
        }
    }

    fn first_tcp_query_at(&self, name: &str) -> Option<tokio::time::Instant> {
        self.tcp_query_times
            .lock()
            .iter()
            .find_map(|(queried, at)| (queried == name).then_some(*at))
    }
}

fn answer(response: &mut Message, ip: Ipv4Addr) {
    let name = response.queries[0].name.clone();
    response
        .answers
        .push(Record::from_rdata(name, 60, RData::A(A(ip))));
}

async fn poll_once<F: Future>(future: &mut Pin<Box<F>>) -> Option<F::Output> {
    poll_fn(|cx| match future.as_mut().poll(cx) {
        Poll::Ready(output) => Poll::Ready(Some(output)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

/// Polls `future` whenever its waker fires until `done()` returns true,
/// failing if `future` completes early.
async fn drive_until<F: Future>(future: &mut Pin<Box<F>>, mut done: impl FnMut() -> bool) {
    poll_fn(|cx| {
        if done() {
            return Poll::Ready(());
        }
        assert!(
            future.as_mut().poll(cx).is_pending(),
            "future finished before expected state"
        );
        if done() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

async fn poll_until<F: Future>(future: &mut Pin<Box<F>>, condition: impl Fn() -> bool) {
    for _ in 0..256 {
        if condition() {
            return;
        }
        assert!(
            poll_once(future).await.is_none(),
            "future finished before expected state"
        );
        tokio::task::yield_now().await;
    }
    assert!(condition(), "timed out waiting for expected state");
}

enum ScriptedReply {
    Cname(&'static str, u32),
    A(Ipv4Addr, u32),
}

struct CnameScriptedUpstream {
    addr: SocketAddr,
    queries: Arc<parking_lot::Mutex<Vec<String>>>,
}

impl CnameScriptedUpstream {
    async fn start(script: impl Fn(&str) -> Option<ScriptedReply> + Send + 'static) -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let queries: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
        let recorded = Arc::clone(&queries);
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                let name = response.queries[0].name.clone();
                let ascii = name.to_ascii();
                recorded.lock().push(ascii.clone());
                let Some(reply) = script(&ascii) else {
                    continue;
                };
                let record = match reply {
                    ScriptedReply::Cname(target, ttl) => Record::from_rdata(
                        name,
                        ttl,
                        RData::CNAME(CNAME(Name::from_ascii(target).unwrap())),
                    ),
                    ScriptedReply::A(ip, ttl) => Record::from_rdata(name, ttl, RData::A(A(ip))),
                };
                response.answers.push(record);
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        Self { addr, queries }
    }

    fn query_count(&self, name: &str) -> usize {
        self.queries
            .lock()
            .iter()
            .filter(|queried| queried.as_str() == name)
            .count()
    }
}

/// Answers `a.example.` and `b.example.` with `CNAME large-mid.example.`, then
/// truncates `large-mid.example.` after `udp_delay` while holding the remaining
/// TCP permits for `connect_delay` and stalling TCP answers.
struct SharedTruncatingCnameUpstream {
    addr: SocketAddr,
    armed: Arc<AtomicBool>,
    udp_b_queries: Arc<AtomicUsize>,
    udp_mid_queries: Arc<AtomicUsize>,
    truncated_replies: Arc<AtomicUsize>,
    tcp_connections: Arc<AtomicUsize>,
    tcp_queries: Arc<AtomicUsize>,
}

impl SharedTruncatingCnameUpstream {
    async fn start(
        udp_delay: Duration,
        connect_delay: Duration,
        tcp_permits: Arc<Semaphore>,
    ) -> Self {
        let (udp, tcp, addr) = bind_udp_and_tcp().await;
        let udp = Arc::new(udp);
        let armed = Arc::new(AtomicBool::new(false));
        let udp_armed = armed.clone();
        let udp_b_queries = Arc::<AtomicUsize>::default();
        let b_queries = udp_b_queries.clone();
        let udp_mid_queries = Arc::<AtomicUsize>::default();
        let mid_queries = udp_mid_queries.clone();
        let truncated_replies = Arc::<AtomicUsize>::default();
        let replies = truncated_replies.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                if !udp_armed.load(Ordering::Acquire) {
                    continue;
                }
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                let name = response.queries[0].name.clone();
                let ascii = name.to_ascii();
                match ascii.as_str() {
                    "a.example." | "b.example." => {
                        if ascii == "b.example." {
                            b_queries.fetch_add(1, Ordering::SeqCst);
                        }
                        response.answers.push(Record::from_rdata(
                            name,
                            60,
                            RData::CNAME(CNAME(Name::from_ascii("large-mid.example.").unwrap())),
                        ));
                        udp.send_to(&response.to_vec().unwrap(), peer)
                            .await
                            .unwrap();
                    }
                    "large-mid.example." => {
                        mid_queries.fetch_add(1, Ordering::SeqCst);
                        response.metadata.truncation = true;
                        let reply_bytes = response.to_vec().unwrap();
                        let reply_udp = Arc::clone(&udp);
                        let tcp_permits = tcp_permits.clone();
                        let replies = replies.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(udp_delay).await;
                            let available = tcp_permits.available_permits();
                            let permits = tcp_permits
                                .acquire_many_owned(u32::try_from(available).unwrap())
                                .await
                                .unwrap();
                            reply_udp.send_to(&reply_bytes, peer).await.unwrap();
                            replies.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(connect_delay).await;
                            drop(permits);
                        });
                    }
                    other => panic!("unexpected query to shared truncating upstream: {other}"),
                }
            }
        });
        let tcp_connections = Arc::<AtomicUsize>::default();
        let count = tcp_connections.clone();
        let tcp_queries = Arc::<AtomicUsize>::default();
        let query_count = tcp_queries.clone();
        tokio::spawn(async move {
            loop {
                let mut stream = tcp.accept().await.unwrap().0;
                count.fetch_add(1, Ordering::SeqCst);
                let query_count = query_count.clone();
                tokio::spawn(async move {
                    if let Ok(length) = stream.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        if stream.read_exact(&mut wire).await.is_ok() {
                            query_count.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    // Keep the socket open so the client times out instead of
                    // observing an immediate EOF.
                    std::future::pending::<()>().await;
                });
            }
        });
        Self {
            addr,
            armed,
            udp_b_queries,
            udp_mid_queries,
            truncated_replies,
            tcp_connections,
            tcp_queries,
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::Release);
    }
}

#[derive(Clone, Copy)]
enum ClosingTcpMode {
    Close,
    AnswerAfter(Duration),
}

/// A resolver that truncates every UDP query and either closes each TCP
/// connection right after reading the query or answers after a configured delay.
struct ClosingThenAnsweringTcpUpstream {
    addr: SocketAddr,
    mode: Arc<parking_lot::Mutex<ClosingTcpMode>>,
    udp_queries: Arc<AtomicUsize>,
    tcp_queries: Arc<AtomicUsize>,
}

impl ClosingThenAnsweringTcpUpstream {
    async fn start() -> Self {
        let (udp, tcp, addr) = bind_udp_and_tcp().await;
        let udp_queries = Arc::<AtomicUsize>::default();
        let udp_count = udp_queries.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                udp_count.fetch_add(1, Ordering::SeqCst);
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.truncation = true;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let mode = Arc::new(parking_lot::Mutex::new(ClosingTcpMode::Close));
        let tcp_mode = mode.clone();
        let tcp_queries = Arc::<AtomicUsize>::default();
        let tcp_count = tcp_queries.clone();
        tokio::spawn(async move {
            loop {
                let mut stream = tcp.accept().await.unwrap().0;
                let mode = tcp_mode.clone();
                let count = tcp_count.clone();
                tokio::spawn(async move {
                    while let Ok(length) = stream.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        if stream.read_exact(&mut wire).await.is_err() {
                            break;
                        }
                        count.fetch_add(1, Ordering::SeqCst);
                        let current_mode = *mode.lock();
                        match current_mode {
                            ClosingTcpMode::Close => break,
                            ClosingTcpMode::AnswerAfter(delay) => {
                                if !delay.is_zero() {
                                    tokio::time::sleep(delay).await;
                                }
                                let mut response =
                                    Message::from_vec(&wire).unwrap().into_response();
                                answer(&mut response, TCP_ANSWER);
                                let wire = response.to_vec().unwrap();
                                let mut frame =
                                    u16::try_from(wire.len()).unwrap().to_be_bytes().to_vec();
                                frame.extend_from_slice(&wire);
                                if stream.write_all(&frame).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        Self {
            addr,
            mode,
            udp_queries,
            tcp_queries,
        }
    }

    fn set_mode(&self, mode: ClosingTcpMode) {
        *self.mode.lock() = mode;
    }
}
