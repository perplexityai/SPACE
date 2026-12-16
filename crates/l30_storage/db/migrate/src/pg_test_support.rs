//! Shared throwaway Postgres fixture for migrator tests.
//!
//! Starts a throwaway Postgres via Docker. When no container runtime is
//! reachable it fails the test, or returns `Ok(None)` for the test to skip
//! when the run opted out, by the same rule as the shared fixtures
//! (`pplx_space_db_test_fixtures::report_unavailable_dependency`).
//!
//! Under Bazel the test target declares the Postgres launcher and binaries
//! as runfiles and names them in [`POSTGRES_LAUNCHER_ENV`] and its two
//! siblings. The fixture then starts a server of its own from those, with no
//! container runtime and no image pull.
//!
//! [`bare_postgres_server`] instead returns the bare server nextest's
//! `bare-postgres` setup script starts for the run, when it published one. A
//! published server that cannot be reached fails the test rather than
//! skipping it: the run asked for that server.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::str::FromStr as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use pplx_space_sql_locator::sql;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, PgConnection, PgPool};
use testcontainers::{ContainerAsync, ImageExt, core::Mount, runners::AsyncRunner};
use testcontainers_modules::postgres::Postgres as PostgresImage;

pub(crate) use pplx_space_test_env::TestResult;

/// The bare server `ci/scripts/setup-nextest-postgres.sh --bare` starts for a
/// nextest run: nothing applied, and no other suite's tests on it.
const BARE_POSTGRES_ADMIN_URL_ENV: &str = "SPACE_TEST_BARE_POSTGRES_ADMIN_URL";
/// `//bazel/itest:postgres_launcher` and the `initdb` and `postgres` binaries
/// it runs, which `bazel/itest/service_test_wrapper.sh` resolves from the
/// test's runfiles.
const POSTGRES_LAUNCHER_ENV: &str = "SPACE_TEST_POSTGRES_LAUNCHER";
const POSTGRES_INITDB_ENV: &str = "SPACE_TEST_POSTGRES_INITDB";
const POSTGRES_BIN_ENV: &str = "SPACE_TEST_POSTGRES_BIN";

/// How many times a fixture starts a local server before it fails. The port
/// is chosen by binding and releasing one, so another process can take it
/// before the server binds it.
const LOCAL_POSTGRES_ATTEMPTS: u32 = 3;

/// How long a fixture waits for its local server's launcher to exit before it
/// kills the launcher. The launcher allows the server 10 seconds to stop.
const LOCAL_POSTGRES_STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// Numbers this process's local servers, for their `cluster_name`.
static LOCAL_POSTGRES_SEQUENCE: AtomicU32 = AtomicU32::new(0);

pub(crate) struct PostgresFixture {
    pub(crate) pool: PgPool,
    /// `host:port`.
    server: String,
    database: String,
    _owner: Option<Arc<OwnedPostgres>>,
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

/// What keeps a fixture's own server running, held only to drop.
enum OwnedPostgres {
    Container { _container: Box<TimedContainer> },
    Process { _process: LocalPostgresProcess },
}

/// The launcher of a local server. Dropping it sends the launcher `SIGTERM`,
/// which stops the server and removes its data directory, and waits for it.
struct LocalPostgresProcess(Child);

impl Drop for LocalPostgresProcess {
    fn drop(&mut self) {
        let removal_started = Instant::now();
        let pid = self.0.id().to_string();
        let signaled = Command::new("kill")
            .args(["-TERM", &pid])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        if !signaled {
            let _ = self.0.kill();
        }
        // The launcher stops the server within its own bound. Should the
        // launcher itself not exit, kill it: a test must not hang in teardown.
        let deadline = removal_started + LOCAL_POSTGRES_STOP_TIMEOUT;
        loop {
            match self.0.try_wait() {
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(None) => {
                    let _ = self.0.kill();
                    let _ = self.0.wait();
                    break;
                }
                Ok(Some(_)) | Err(_) => break,
            }
        }
        eprintln!(
            "pg_test_support: local postgres removal {:.2}s",
            removal_started.elapsed().as_secs_f64()
        );
    }
}

/// A server to create databases on, and the container or local process running
/// it when this test started one.
pub(crate) struct PostgresServer {
    /// `host:port`.
    server: String,
    _owner: Option<Arc<OwnedPostgres>>,
}

impl PostgresServer {
    /// A superuser connection to the server's `postgres` database.
    pub(crate) async fn connect_admin(&self) -> TestResult<PgConnection> {
        Ok(PgConnection::connect(&self.database_url("postgres")).await?)
    }

    /// A fixture on this server's `database`, which keeps the backing server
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
            _owner: self._owner.clone(),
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
/// throwaway server of this test's own. Cluster-global state such as roles is
/// shared with every other test given the bare server.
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
                _owner: fixture._owner,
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
        _owner: None,
    }))
}

/// A server of this test's own, started from the test's runfiles.
async fn local_postgres_fixture(launcher: &str) -> TestResult<PostgresFixture> {
    let initdb = std::env::var(POSTGRES_INITDB_ENV).map_err(|err| {
        format!("{POSTGRES_INITDB_ENV} must be set with {POSTGRES_LAUNCHER_ENV}: {err}")
    })?;
    let postgres = std::env::var(POSTGRES_BIN_ENV).map_err(|err| {
        format!("{POSTGRES_BIN_ENV} must be set with {POSTGRES_LAUNCHER_ENV}: {err}")
    })?;

    let setup_started = Instant::now();
    let mut attempt = 1_u32;
    loop {
        match start_local_postgres(launcher, &initdb, &postgres).await? {
            Ok(fixture) => {
                eprintln!(
                    "pg_test_support: local postgres setup {:.2}s ({attempt} attempt{})",
                    setup_started.elapsed().as_secs_f64(),
                    if attempt == 1 { "" } else { "s" },
                );
                return Ok(fixture);
            }
            Err(reason) if attempt < LOCAL_POSTGRES_ATTEMPTS => {
                eprintln!("pg_test_support: local postgres attempt {attempt} failed: {reason}");
                attempt += 1;
            }
            Err(reason) => {
                return Err(format!(
                    "local postgres did not start in {LOCAL_POSTGRES_ATTEMPTS} attempts: {reason}"
                )
                .into());
            }
        }
    }
}

/// One attempt at a local server. The inner error is one a new port can fix:
/// the launcher exited before it accepted a connection, or the port answers
/// for another server.
async fn start_local_postgres(
    launcher: &str,
    initdb: &str,
    postgres: &str,
) -> TestResult<Result<PostgresFixture, String>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    // Names the server so that a connection proves it reached this one: a
    // server already on the port would accept the connection while this
    // launcher is still running `initdb`.
    let cluster_name = format!(
        "space-migrate-{}-{}",
        std::process::id(),
        LOCAL_POSTGRES_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    );

    // The server's log goes to the test's stderr, as the shared servers' does.
    let child = Command::new(launcher)
        .args([
            "--port",
            &port.to_string(),
            "--initdb",
            initdb,
            "--postgres",
            postgres,
            "--cluster-name",
            &cluster_name,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()?;
    let mut process = LocalPostgresProcess(child);

    let server = format!("127.0.0.1:{port}");
    let url = format!("postgres://postgres@{server}/postgres?sslmode=disable");
    let deadline = Instant::now() + Duration::from_secs(30);
    let pool = loop {
        match PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(2))
            .connect(&url)
            .await
        {
            Ok(pool) => break pool,
            Err(err) => {
                if let Some(status) = process.0.try_wait()? {
                    return Ok(Err(format!(
                        "the launcher exited ({status}) before port {port} accepted a connection: {err}"
                    )));
                }
                if Instant::now() >= deadline {
                    return Err(err.into());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    let served: String = sqlx::query_scalar(sql!("SELECT current_setting('cluster_name')"))
        .fetch_one(&pool)
        .await?;
    if served != cluster_name {
        pool.close().await;
        return Ok(Err(format!(
            "port {port} answers for cluster {served:?}, not {cluster_name:?}"
        )));
    }
    Ok(Ok(PostgresFixture {
        pool,
        server,
        database: "postgres".to_owned(),
        _owner: Some(Arc::new(OwnedPostgres::Process { _process: process })),
    }))
}

pub(crate) async fn postgres_fixture() -> TestResult<Option<PostgresFixture>> {
    match std::env::var(POSTGRES_LAUNCHER_ENV) {
        Ok(launcher) if !launcher.is_empty() => {
            return local_postgres_fixture(&launcher).await.map(Some);
        }
        Ok(_) | Err(std::env::VarError::NotPresent) => {}
        Err(std::env::VarError::NotUnicode(value)) => {
            return Err(format!("{POSTGRES_LAUNCHER_ENV}={value:?} is not valid UTF-8").into());
        }
    }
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
    let container = TimedContainer(Some(container));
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
        _owner: Some(Arc::new(OwnedPostgres::Container {
            _container: Box::new(container),
        })),
    }))
}
