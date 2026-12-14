//! Shared Postgres testcontainer fixture for migrator tests.
//!
//! Starts a throwaway Postgres via Docker. When no container runtime is
//! reachable it fails the test, or returns `Ok(None)` for the test to skip
//! when the run opted out, by the same rule as the shared fixtures
//! (`pplx_space_db_test_fixtures::report_unavailable_dependency`).
//!
//! [`bare_postgres_server`] instead returns the bare server nextest's
//! `bare-postgres` setup script starts for the run, when it published one. A
//! published server that cannot be reached fails the test rather than
//! skipping it: the run asked for that server.

use std::str::FromStr as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, PgConnection, PgPool};
use testcontainers::{ContainerAsync, ImageExt, core::Mount, runners::AsyncRunner};
use testcontainers_modules::postgres::Postgres as PostgresImage;

pub(crate) use pplx_space_test_env::TestResult;

/// The bare server `ci/scripts/setup-nextest-postgres.sh --bare` starts for a
/// nextest run: nothing applied, and no other suite's tests on it.
const BARE_POSTGRES_ADMIN_URL_ENV: &str = "SPACE_TEST_BARE_POSTGRES_ADMIN_URL";

pub(crate) struct PostgresFixture {
    pub(crate) pool: PgPool,
    /// `host:port`.
    server: String,
    database: String,
    _container: Option<Arc<TimedContainer>>,
}

impl PostgresFixture {
    /// Connection URL for `user`. The fixture's server trusts all host
    /// connections, so any LOGIN role connects without a password.
    pub(crate) fn database_url(&self, user: &str) -> String {
        format!(
            "postgres://{user}@{}/{}?sslmode=disable",
            self.server, self.database
        )
    }

    pub(crate) async fn connect_as(&self, user: &str) -> TestResult<PgConnection> {
        Ok(PgConnection::connect(&self.database_url(user)).await?)
    }
}

/// A test's container, which testcontainers removes when it drops, blocking
/// until Docker has. Prints how long the removal took, once the last fixture
/// sharing the container drops.
struct TimedContainer(Option<ContainerAsync<PostgresImage>>);

impl TimedContainer {
    fn container(&self) -> &ContainerAsync<PostgresImage> {
        self.0.as_ref().expect("taken only on drop")
    }
}

impl Drop for TimedContainer {
    fn drop(&mut self) {
        let removal_started = Instant::now();
        drop(self.0.take());
        eprintln!(
            "pg_test_support: removal {:.2}s",
            removal_started.elapsed().as_secs_f64()
        );
    }
}

/// A server to create databases on, and the container running it when this
/// test started one.
pub(crate) struct PostgresServer {
    /// `host:port`.
    server: String,
    _container: Option<Arc<TimedContainer>>,
}

impl PostgresServer {
    /// A superuser connection to the server's `postgres` database.
    pub(crate) async fn connect_admin(&self) -> TestResult<PgConnection> {
        Ok(PgConnection::connect(&self.database_url("postgres")).await?)
    }

    /// A fixture on this server's `database`, which keeps the container
    /// running.
    pub(crate) async fn database(&self, database: &str) -> TestResult<PostgresFixture> {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&self.database_url(database))
            .await?;
        Ok(PostgresFixture {
            pool,
            server: self.server.clone(),
            database: database.to_owned(),
            _container: self._container.clone(),
        })
    }

    fn database_url(&self, database: &str) -> String {
        format!(
            "postgres://postgres@{}/{database}?sslmode=disable",
            self.server
        )
    }
}

/// The run's bare server when nextest's setup script published one, else a
/// container of this test's own. Cluster-global state such as roles is shared
/// with every other test given the bare server.
pub(crate) async fn bare_postgres_server() -> TestResult<Option<PostgresServer>> {
    let admin_url = match std::env::var(BARE_POSTGRES_ADMIN_URL_ENV) {
        Ok(admin_url) => admin_url,
        Err(std::env::VarError::NotPresent) => {
            let Some(fixture) = postgres_fixture().await? else {
                return Ok(None);
            };
            fixture.pool.close().await;
            return Ok(Some(PostgresServer {
                server: fixture.server,
                _container: fixture._container,
            }));
        }
        Err(std::env::VarError::NotUnicode(value)) => {
            return Err(
                format!("{BARE_POSTGRES_ADMIN_URL_ENV}={value:?} is not valid UTF-8").into(),
            );
        }
    };
    let options = PgConnectOptions::from_str(&admin_url)?;
    Ok(Some(PostgresServer {
        server: format!("{}:{}", options.get_host(), options.get_port()),
        _container: None,
    }))
}

pub(crate) async fn postgres_fixture() -> TestResult<Option<PostgresFixture>> {
    let setup_started = Instant::now();
    let (image_name, image_tag) = pplx_space_db_test_fixtures::test_image_ref(
        "TESTCONTAINERS_POSTGRES_IMAGE",
        pplx_space_db_test_fixtures::DEFAULT_POSTGRES_IMAGE,
    )?;
    // Durability settings as the shared server's (`space_start_test_postgres`
    // in ci/scripts/lib/test-deps.sh): a throwaway server needs none, and
    // each test here starts its own, initdb included.
    let container = match PostgresImage::default()
        .with_host_auth()
        .with_name(image_name)
        .with_tag(image_tag)
        .with_env_var("POSTGRES_INITDB_ARGS", "--no-sync")
        .with_env_var("PGDATA", "/var/lib/postgresql/data")
        .with_mount(Mount::tmpfs_mount("/var/lib/postgresql/data"))
        .with_cmd([
            "-c",
            "fsync=off",
            "-c",
            "synchronous_commit=off",
            "-c",
            "full_page_writes=off",
        ])
        .start()
        .await
    {
        Ok(container) => container,
        Err(error) => {
            pplx_space_db_test_fixtures::report_unavailable_dependency("postgres", &error)?;
            return Ok(None);
        }
    };
    let container = Arc::new(TimedContainer(Some(container)));
    let container_elapsed = setup_started.elapsed();
    let port_started = Instant::now();
    let server = async {
        let host = container.container().get_host().await?;
        let port = container.container().get_host_port_ipv4(5432).await?;
        TestResult::Ok(format!("{host}:{port}"))
    }
    .await;
    let port_elapsed = port_started.elapsed();
    let connect_started = Instant::now();
    // Calls to `connect`, each of which itself retries a refused or
    // starting-up connection until sqlx's `acquire_timeout`, 30 s by default,
    // runs out.
    let mut pool_connects = 0_u32;
    let connected = match server {
        Ok(server) => {
            let url = format!("postgres://postgres@{server}/postgres?sslmode=disable");
            // The image's readiness line also comes from the entrypoint's
            // temporary initdb server, which listens on no TCP port, so a
            // connection can land in the moment before the real server starts
            // and be reset.
            let deadline = connect_started + Duration::from_secs(10);
            loop {
                pool_connects += 1;
                match PgPoolOptions::new().max_connections(2).connect(&url).await {
                    Err(sqlx::Error::Io(_)) if Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    connected => break connected.map(|pool| (pool, server)).map_err(Into::into),
                }
            }
        }
        Err(error) => Err(error),
    };
    // One line per fixture, printed before any setup error returns, which
    // .config/nextest.toml shows for passing tests too: when a test runs
    // slow, it says whether the container's start and readiness wait, the
    // port lookup or the connect loop took the time. The removal line follows
    // when the test ends, so the test's duration less `setup` and `removal`
    // is its body plus the harness's overhead.
    eprintln!(
        "pg_test_support: container {:.2}s, port {:.2}s, connect {:.2}s ({pool_connects} pool connect{}), setup {:.2}s",
        container_elapsed.as_secs_f64(),
        port_elapsed.as_secs_f64(),
        connect_started.elapsed().as_secs_f64(),
        if pool_connects == 1 { "" } else { "s" },
        setup_started.elapsed().as_secs_f64(),
    );
    let (pool, server) = connected?;
    Ok(Some(PostgresFixture {
        pool,
        server,
        database: "postgres".to_owned(),
        _container: Some(container),
    }))
}
