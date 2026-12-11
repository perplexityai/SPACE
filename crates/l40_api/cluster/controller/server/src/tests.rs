use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::leader_election::{
    CampaignAction, ControllerElectionMetrics, DEFAULT_LEASE_FAILURE_GRACE, DEFAULT_LEASE_TTL,
    LeaderElectionConfig, LeaseError, LeaseStore, ReconcilerAuthority, campaign,
};

/// One lease, held by whoever took it first until it's handed over.
#[derive(Default)]
struct Lease(Mutex<Option<String>>);

impl LeaseStore for Lease {
    async fn acquire_or_renew(
        &self,
        _lease_name: &str,
        identity: &str,
        _ttl: Duration,
    ) -> Result<bool, LeaseError> {
        let mut holder = self.0.lock().expect("lease");
        Ok(holder.get_or_insert_with(|| identity.to_owned()) == identity)
    }

    async fn release(&self, _lease_name: &str, identity: &str) -> Result<(), LeaseError> {
        let mut holder = self.0.lock().expect("lease");
        if holder.as_deref() == Some(identity) {
            *holder = None;
        }
        Ok(())
    }
}

/// A pool whose every connection attempt lands in the returned listener's
/// queue: an attempt is a tick.
fn probe() -> std::io::Result<(TcpListener, PgPool)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let options = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(listener.local_addr()?.port());
    Ok((listener, PgPoolOptions::new().connect_lazy_with(options)))
}

fn ticked(listener: &TcpListener) -> bool {
    listener.accept().is_ok()
}

/// Advance the paused clock until `done`, for at most ten minutes.
async fn until(mut done: impl FnMut() -> bool) -> bool {
    for _ in 0..600 {
        if done() {
            return true;
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
    }
    done()
}

/// Contend on `lease` as `identity` and, once elected, run the firewall rules
/// loop as `run` runs the reconcilers.
fn replica(
    lease: &Arc<Lease>,
    identity: &str,
    pool: PgPool,
    config: firewall_rules_rollout::Config,
    shutdown: &CancellationToken,
) -> tokio::task::JoinHandle<Result<(), RunClusterControllerError>> {
    let election = LeaderElectionConfig::new(
        "cluster-controller".to_owned(),
        identity.to_owned(),
        true,
        DEFAULT_LEASE_TTL,
        DEFAULT_LEASE_FAILURE_GRACE,
        None,
    );
    let (lease, shutdown) = (lease.clone(), shutdown.clone());
    tokio::spawn(async move {
        let observer = Arc::new(ControllerElectionMetrics);
        let CampaignAction::Lead(leadership) =
            campaign(lease, election, observer, shutdown.clone())
                .await
                .resolve()
        else {
            panic!("the campaign ended without electing");
        };
        run_under(
            ReconcilerAuthority::Leader(leadership),
            &shutdown,
            |token| async move {
                firewall_rules_rollout::run(Some(config), pool, || None, token).await;
                Ok(reconcilers::ShutdownOutcome::Drained)
            },
        )
        .await
    })
}

/// Catches a deposed leader that keeps running the firewall rules loop, as one
/// driven off the process token rather than the lease's would, and a lost
/// lease not reported as lost.
#[tokio::test(flavor = "current_thread")]
async fn only_the_leader_runs_the_firewall_rules_loop() -> pplx_space_test_env::TestResult {
    let mut env = pplx_space_test_env::TestEnv::default();
    env.set(firewall_rules_rollout::settings::ENABLED_ENV, "on");
    let config = firewall_rules_rollout::Config::from_environment(&env)?.expect("enabled");
    let (first_db, first_pool) = probe()?;
    let (second_db, second_pool) = probe()?;
    let lease = Arc::new(Lease::default());
    let shutdown = CancellationToken::new();
    tokio::time::pause();

    let first = replica(&lease, "first", first_pool, config, &shutdown);
    assert!(until(|| ticked(&first_db)).await, "the leader never ticked");
    let second = replica(&lease, "second", second_pool, config, &shutdown);
    assert!(
        !until(|| ticked(&second_db)).await,
        "the standby ticked while the first replica held the lease"
    );

    *lease.0.lock().expect("lease") = Some("second".to_owned());
    assert!(
        until(|| first.is_finished()).await,
        "the deposed leader kept running the loop"
    );
    assert!(matches!(
        first.await?,
        Err(RunClusterControllerError::LeadershipLost)
    ));
    assert!(
        until(|| ticked(&second_db)).await,
        "the new leader never ticked"
    );

    shutdown.cancel();
    assert!(until(|| second.is_finished()).await);
    second.await??;
    Ok(())
}
