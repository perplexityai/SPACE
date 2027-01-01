use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_env_vars::{Environment, ProcessEnvironment};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};

use std::collections::BTreeSet;
use std::error::Error;
use std::fmt::Display;
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, Weak};
use std::thread;
use std::time::{Duration, Instant};

use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner};
use testcontainers_modules::postgres::Postgres as PostgresImage;
use testcontainers_modules::redis::Redis;
use tokio::sync::{Mutex, OnceCell};
use uuid::Uuid;

pub mod plan;

/// Default Postgres test image, pinned to an immutable multi-arch OCI index
/// digest so container-backed tests are reproducible and Bazel-cache-safe.
pub const DEFAULT_POSTGRES_IMAGE: &str = "public.ecr.aws/docker/library/postgres:16-alpine@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6";
/// Default Redis test image. Mirrored on AWS's public ECR for the same reason
/// as Postgres above: anonymous Docker Hub pulls are rate-limited per source
/// IP, so a shared CI agent exhausts the quota and every container-backed test
/// on the whole pipeline starts failing at once, whatever the change under
/// test. Public ECR needs no credentials and imposes no such limit.
const DEFAULT_REDIS_IMAGE: &str = "public.ecr.aws/docker/library/redis:5.0";
const SHARED_POSTGRES_ADMIN_URL_ENV: &str = "SPACE_TEST_POSTGRES_ADMIN_URL";
const TEMPLATE_DATABASE: &str = "space_template";

/// The `root@local` user row seeded by the PostgreSQL migrations into
/// every migrated test database, in org [`SEED_ORG_ID`] with role
/// `organization_admin`.
pub const SEED_USER_ID: Uuid = Uuid::from_u128(0x0000_0000_0000_0000_0000_0000_0000_0010);

/// The `Local` org row seeded by the PostgreSQL migrations into every
/// migrated test database.
pub const SEED_ORG_ID: Uuid = Uuid::from_u128(0x0000_0000_0000_0000_0000_0000_0000_0001);

static POSTGRES_MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("../../../../../db/postgres");
static SHARED_POSTGRES: OnceCell<Mutex<Weak<SharedPostgres>>> = OnceCell::const_new();

pub type TestDbResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

/// Fail when the migration files in `directory` differ from the ones this build
/// embedded. Cargo rebuilds this library after a migration edit, but builds the
/// nextest setup binary only when this package is selected, so a stale binary
/// would migrate the template from old SQL and let tests pass against it.
pub async fn check_postgres_migrations_current(directory: &Path) -> TestDbResult<()> {
    check_migrations_current(&POSTGRES_MIGRATOR, directory).await
}

async fn check_migrations_current(
    built: &sqlx::migrate::Migrator,
    directory: &Path,
) -> TestDbResult<()> {
    let current = sqlx::migrate::Migrator::new(directory).await?;
    let (built, current) = (migration_hashes(built), migration_hashes(&current));
    let changed: BTreeSet<i64> = built
        .symmetric_difference(&current)
        .map(|(version, ..)| *version)
        .collect();
    if changed.is_empty() {
        return Ok(());
    }
    Err(FixtureError::boxed(format!(
        "stale nextest setup binary: migration versions {changed:?} in {} differ from the ones \
         it was built with; run `cargo build -p pplx-space-db-test-fixtures --bin \
         space-nextest-postgres-setup`, then run the tests again",
        directory.display()
    )))
}

/// Version, direction, description and content checksum of each migration.
fn migration_hashes(migrator: &sqlx::migrate::Migrator) -> BTreeSet<(i64, bool, String, Vec<u8>)> {
    migrator
        .iter()
        .map(|migration| {
            (
                migration.version,
                migration.migration_type.is_down_migration(),
                migration.description.to_string(),
                migration.checksum.to_vec(),
            )
        })
        .collect()
}

/// Names the [`SchemaVariant`] the migrated template takes on. Unset or empty
/// leaves the template exactly as the migrations make it.
pub const SCHEMA_VARIANT_ENV: &str = "SPACE_TEST_POSTGRES_SCHEMA_VARIANT";

/// A candidate schema change the migrated template takes on after the
/// migrations, so the existing suites can run against it before it is written
/// as a migration. Each variant's SQL lives in this crate's `schema-variants/`
/// directory and is never applied to a real database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaVariant {
    /// `sandbox_k8s_executions` and `node_k8s` renamed to
    /// `sandbox_execution_records` and `node_identities`, with compatibility
    /// views under the old names.
    ExecutionRecordViews,
}

impl SchemaVariant {
    pub const ALL: &[Self] = &[Self::ExecutionRecordViews];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExecutionRecordViews => "execution-record-views",
        }
    }

    /// The statements that turn a migrated database into this variant.
    pub const fn sql(self) -> &'static str {
        match self {
            Self::ExecutionRecordViews => {
                include_str!("../schema-variants/execution_record_views.sql")
            }
        }
    }

    /// The physical table behind `relation` in this variant: the renamed
    /// table where `relation` is now a compatibility view, `relation` itself
    /// otherwise. For test DDL that only a table accepts, such as a row
    /// trigger.
    pub fn physical_table(self, relation: &'static str) -> &'static str {
        match (self, relation) {
            (Self::ExecutionRecordViews, "sandbox_k8s_executions") => "sandbox_execution_records",
            (Self::ExecutionRecordViews, "node_k8s") => "node_identities",
            (Self::ExecutionRecordViews, _) => relation,
        }
    }

    /// The variant this run selected with [`SCHEMA_VARIANT_ENV`]. An unknown
    /// name or a value that is not UTF-8 is an error rather than the default
    /// schema, so a misspelled variant cannot pass as a run against it.
    pub fn from_env() -> TestDbResult<Option<Self>> {
        Self::from_environment(&ProcessEnvironment)
    }

    fn from_environment(env: &dyn Environment) -> TestDbResult<Option<Self>> {
        match env.var(SCHEMA_VARIANT_ENV) {
            Ok(value) => Self::parse(Some(&value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(value)) => Err(FixtureError::boxed(format!(
                "{SCHEMA_VARIANT_ENV}={value:?} is not valid UTF-8, so it names no schema variant"
            ))),
        }
    }

    fn parse(value: Option<&str>) -> TestDbResult<Option<Self>> {
        match value {
            None | Some("") => Ok(None),
            Some(value) => value.parse().map(Some),
        }
    }
}

impl Display for SchemaVariant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for SchemaVariant {
    type Err = Box<dyn Error + Send + Sync>;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .iter()
            .copied()
            .find(|variant| variant.as_str() == value)
            .ok_or_else(|| {
                let known: Vec<&str> = Self::ALL.iter().map(|variant| variant.as_str()).collect();
                FixtureError::boxed(format!(
                    "{SCHEMA_VARIANT_ENV}={value:?} names no schema variant; known: {}",
                    known.join(", ")
                ))
            })
    }
}

/// The physical table behind `relation` in this run's schema variant, or
/// `relation` itself when the run selected none. See
/// [`SchemaVariant::physical_table`].
pub fn physical_table(relation: &'static str) -> TestDbResult<&'static str> {
    Ok(SchemaVariant::from_env()?.map_or(relation, |variant| variant.physical_table(relation)))
}

/// Split an image reference into the `(name, tag)` pair
/// [`testcontainers::ImageExt`] wants, taking `env_var` as an override of
/// `default`.
///
/// Both defaults point at AWS's public ECR mirrors of the official images
/// rather than Docker Hub, so container-backed tests do not depend on an
/// anonymous Docker Hub quota shared across every job on a CI agent.
pub fn test_image_ref(env_var: &str, default: &str) -> TestDbResult<(String, String)> {
    let image = std::env::var(env_var).unwrap_or_else(|_| default.to_string());
    parse_image_ref(env_var, &image)
}

fn parse_image_ref(env_var: &str, image: &str) -> TestDbResult<(String, String)> {
    let (before_digest, digest) = match image.split_once('@') {
        Some((before, digest)) => (before, Some(digest)),
        None => (image, None),
    };
    let last_slash = before_digest.rfind('/');
    let tag_split = before_digest
        .rsplit_once(':')
        .filter(|(prefix, _)| last_slash.is_none_or(|slash| prefix.len() > slash));

    match (tag_split, digest) {
        (Some((name, tag)), Some(digest)) if !tag.is_empty() && !digest.is_empty() => {
            Ok((name.to_string(), format!("{tag}@{digest}")))
        }
        (Some((name, tag)), None) if !tag.is_empty() => Ok((name.to_string(), tag.to_string())),
        (None, Some(digest)) => {
            let (algorithm, hex) = digest
                .split_once(':')
                .filter(|(alg, hex)| !alg.is_empty() && !hex.is_empty())
                .ok_or_else(|| format!("{env_var} must include a tag or digest: {image}"))?;
            // `testcontainers` formats `(name, tag)` as `{name}:{tag}`, so
            // splitting `image@sha256:hex` on the digest colon preserves the
            // exact digest-only reference.
            Ok((format!("{before_digest}@{algorithm}"), hex.to_string()))
        }
        _ => Err(format!("{env_var} must include a tag or digest: {image}").into()),
    }
}

/// The Redis image container-backed tests should start, honoring
/// `TESTCONTAINERS_REDIS_IMAGE`.
pub fn redis_image_ref() -> TestDbResult<(String, String)> {
    test_image_ref("TESTCONTAINERS_REDIS_IMAGE", DEFAULT_REDIS_IMAGE)
}

/// A Redis URL for a test, plus an optional container handle that must be kept
/// alive for as long as the URL is used.
///
/// Prefers `SPACE_TEST_REDIS_URL` (e.g. a locally running `redis-server`) so
/// Redis-backed tests run without Docker; otherwise starts a throwaway Redis
/// container from [`redis_image_ref`]. Returns `None` (skips the test) only
/// when neither is available and the run opted out of required test
/// dependencies (see [`report_unavailable_dependency`]).
pub async fn try_redis_url() -> TestDbResult<Option<(Option<ContainerAsync<Redis>>, String)>> {
    if let Ok(url) = std::env::var("SPACE_TEST_REDIS_URL")
        && !url.trim().is_empty()
    {
        return Ok(Some((None, url.trim().to_string())));
    }
    // Start from the mirrored image: the default `redis:5.0` would be an
    // anonymous Docker Hub pull, whose per-IP quota is shared by every job on
    // a CI agent.
    let (image_name, image_tag) = redis_image_ref()?;
    let node = match Redis::default()
        .with_name(image_name)
        .with_tag(image_tag)
        .start()
        .await
    {
        Ok(node) => node,
        Err(error) => {
            report_unavailable_dependency("redis", &error)?;
            return Ok(None);
        }
    };
    let port = node.get_host_port_ipv4(6379).await?;
    Ok(Some((Some(node), format!("redis://127.0.0.1:{port}"))))
}

/// The image [`try_redis_cluster_url`] starts: Redis 7, because setting the
/// announced port at runtime, which the published host port needs, arrived
/// after the 5.0 that [`redis_image_ref`] defaults to.
const DEFAULT_REDIS_CLUSTER_IMAGE: &str = "public.ecr.aws/docker/library/redis:7.4";

/// A cluster-mode Redis URL for a test, plus an optional container handle
/// that must be kept alive for as long as the URL is used.
///
/// Prefers `SPACE_TEST_REDIS_CLUSTER_URL`, which the nextest `redis` setup
/// script publishes when CI runs a cluster beside the job; otherwise starts a
/// one-node cluster that owns every slot, from
/// `TESTCONTAINERS_REDIS_CLUSTER_IMAGE` or Redis 7. A cluster client follows
/// the slot map to the node's announced address, so the node announces the
/// published host port. Returns `None` only when neither is available and the
/// run opted out of required test dependencies (see
/// [`report_unavailable_dependency`]).
pub async fn try_redis_cluster_url() -> TestDbResult<Option<(Option<ContainerAsync<Redis>>, String)>>
{
    if let Ok(url) = std::env::var("SPACE_TEST_REDIS_CLUSTER_URL")
        && !url.trim().is_empty()
    {
        return Ok(Some((None, url.trim().to_string())));
    }
    let (image_name, image_tag) = test_image_ref(
        "TESTCONTAINERS_REDIS_CLUSTER_IMAGE",
        DEFAULT_REDIS_CLUSTER_IMAGE,
    )?;
    let node = match Redis::default()
        .with_name(image_name)
        .with_tag(image_tag)
        .with_cmd([
            "redis-server",
            "--cluster-enabled",
            "yes",
            "--save",
            "",
            "--appendonly",
            "no",
        ])
        .start()
        .await
    {
        Ok(node) => node,
        Err(error) => {
            report_unavailable_dependency("redis cluster", &error)?;
            return Ok(None);
        }
    };
    let port = node.get_host_port_ipv4(6379).await?;
    let host = match node.get_host().await?.to_string().as_str() {
        "localhost" => "127.0.0.1".to_string(),
        host => host.to_string(),
    };
    let setup = format!(
        "redis-cli config set cluster-announce-ip {host} >/dev/null \\
         && redis-cli config set cluster-announce-port {port} >/dev/null \\
         && redis-cli cluster addslotsrange 0 16383 >/dev/null"
    );
    node.exec(testcontainers::core::ExecCommand::new(["sh", "-c", &setup]))
        .await?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut info = node
            .exec(testcontainers::core::ExecCommand::new([
                "redis-cli",
                "cluster",
                "info",
            ]))
            .await?;
        let info = String::from_utf8_lossy(&info.stdout_to_vec().await?).into_owned();
        if info.contains("cluster_state:ok") {
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!("the one-node Redis cluster did not come up: {info}").into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(Some((Some(node), format!("redis://{host}:{port}"))))
}

pub struct TestDb {
    pub pool: PgPool,
    pub database_url: String,
    _cleanup: DatabaseCleanup,
    _shared_postgres: Arc<SharedPostgres>,
}

struct DatabaseCleanup {
    database_name: String,
    admin_database_url: String,
}

impl Drop for DatabaseCleanup {
    fn drop(&mut self) {
        let database_name = self.database_name.clone();
        let admin_database_url = self.admin_database_url.clone();

        let cleanup = thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| {
                    FixtureError::new(format!("failed to build cleanup runtime: {error}"))
                })?;

            runtime.block_on(async move {
                // No warnings: ending a connection that has just exited on
                // its own warns that it is not a backend.
                let admin_options = admin_database_url
                    .parse::<PgConnectOptions>()?
                    .options([("client_min_messages", "error")]);
                let admin_pool = PgPoolOptions::new()
                    .max_connections(1)
                    .connect_with(admin_options)
                    .await?;
                // Only for speed: the drop below ends whatever this leaves,
                // so it runs whatever this returns.
                if let Err(error) =
                    end_connections(&admin_pool, &database_name, CONNECTION_EXIT_TIMEOUT).await
                {
                    eprintln!(
                        "failed to end the connections to postgres test database \
                         {database_name} before dropping it: {error}"
                    );
                }
                let drop_database = format!(
                    "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                    quote_ident(&database_name)
                );
                sqlx::query(sqlx::AssertSqlSafe(drop_database.as_str()))
                    .execute(&admin_pool)
                    .await?;
                admin_pool.close().await;
                Ok::<(), Box<dyn Error + Send + Sync>>(())
            })
        });

        match cleanup.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => eprintln!("failed to clean up postgres test database: {error}"),
            Err(_) => {
                eprintln!("failed to clean up postgres test database: cleanup thread panicked")
            }
        }
    }
}

/// How long a test database's cleanup polls for its connections to exit
/// before dropping it. They take a millisecond or two. One still there is
/// left to the drop, which waits for it as it always has. A polling budget of
/// about one of the drop's own 100 ms polls, not a hard limit: it starts after
/// the `ALTER DATABASE`, whose lock wait has its own 100 ms bound, and it is
/// checked only between queries, so a query in flight at the deadline can run
/// past it.
const CONNECTION_EXIT_TIMEOUT: Duration = Duration::from_millis(100);

/// End every connection to `database_name` and wait up to about `timeout` for
/// them to exit, so the `DROP DATABASE ... WITH (FORCE)` that follows finds
/// none. The drop ends them itself, but then checks for them only every
/// 100 ms, and the test's own pool is often still connected when it runs.
/// Returns whether none was left.
async fn end_connections(
    admin_pool: &PgPool,
    database_name: &str,
    timeout: Duration,
) -> TestDbResult<bool> {
    // First refuse new connections, so a pool the test still holds cannot
    // reconnect between the ones ended here and the drop. It runs before any
    // connection is ended, so a session still in a transaction that changed
    // the database's `pg_database` row (a `GRANT CONNECT`, `OWNER TO` or
    // `CONNECTION LIMIT`) would make it wait for as long as that session
    // stays; the drop would have ended it. So its lock wait is bounded, in a
    // transaction to leave the drop's unbounded, and on a timeout the drop
    // ends that session as before.
    let mut transaction = admin_pool.begin().await?;
    let refuse_connections = async {
        sqlx::query("SET LOCAL lock_timeout = '100ms'")
            .execute(&mut *transaction)
            .await?;
        let refuse_connections = format!(
            "ALTER DATABASE {} WITH ALLOW_CONNECTIONS false",
            quote_ident(database_name)
        );
        sqlx::query(sqlx::AssertSqlSafe(refuse_connections.as_str()))
            .execute(&mut *transaction)
            .await
    }
    .await;
    match refuse_connections {
        Ok(_) => transaction.commit().await?,
        // Already gone: `DROP DATABASE IF EXISTS` skips it, as it always has.
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("3D000") => {
            transaction.rollback().await?;
            return Ok(true);
        }
        Err(error) => {
            transaction.rollback().await?;
            return Err(error.into());
        }
    }

    let deadline = Instant::now() + timeout;
    loop {
        // Ends any connection still there, again for those already ended,
        // and counts them. Each check's round trip is long enough for most
        // of them to exit; a sleep, which tokio rounds up to whole
        // milliseconds, made the cleanup slower. The activity function rather
        // than the pg_stat_activity view, which a new connection takes about
        // a millisecond longer to plan.
        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_get_activity(NULL)
             WHERE datid = (SELECT oid FROM pg_database WHERE datname = $1)
               AND pid <> pg_backend_pid()",
        )
        .bind(database_name)
        .fetch_one(admin_pool)
        .await?;
        if remaining == 0 {
            return Ok(true);
        }
        if Instant::now() >= deadline {
            return Ok(false);
        }
    }
}

/// A real `sqlx::Error` carrying `sqlstate`.
///
/// `PgDatabaseError` cannot be constructed outside `sqlx`, so a test that wants
/// to exercise SQLSTATE classification has to get the error from the server.
/// `RAISE EXCEPTION USING ERRCODE` produces the same error shape a genuinely
/// contended or rejected statement produces, down to the `code()` those
/// classifiers read — which a hand-rolled stand-in would not.
///
/// Shared because the alternative is this exact `DO $$ ... $$` block copied per
/// suite; a change to the injection shape should not need synchronized edits
/// across crates.
///
/// Panics if the statement unexpectedly succeeds — that means the injection
/// itself broke, and every assertion downstream of it would be meaningless.
pub async fn raise_sqlstate(pool: &PgPool, sqlstate: &str) -> sqlx::Error {
    // Interpolated into a SQL literal, and this is `pub` in a shared crate, so
    // constrain the input to the shape a SQLSTATE actually has rather than
    // trusting every future caller. A `'` would otherwise close the literal.
    assert!(
        sqlstate.len() == 5 && sqlstate.bytes().all(|byte| byte.is_ascii_alphanumeric()),
        "a SQLSTATE is five alphanumeric characters, got {sqlstate:?}"
    );
    // No `sql!` locator: this crate has `pplx-space-sql-locator` only as a
    // dev-dependency, which is also why its other runtime-built statements go
    // unwrapped. The locator exists to attribute production SQL in
    // `pg_stat_activity`; nothing here runs outside a test.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = '{sqlstate}', \
         MESSAGE = 'injected {sqlstate} for test'; END $$"
    )))
    .execute(pool)
    .await
    .expect_err("RAISE EXCEPTION must fail the statement")
}

/// Insert a `ready`, `k8s`-managed worker node row at `127.0.0.1` with the
/// given id, and no `node_k8s` row: a shape no writer produces. It stays for
/// store crates' tests, some of which can't depend on
/// `pplx-space-node-test-fixtures` without a dependency cycle, and for a test
/// that needs a Kubernetes worker without a `node_k8s` row on purpose; other
/// tests use `pplx_space_node_test_fixtures::insert_ready_worker_node`, which
/// registers the node through `register_k8s_node`.
///
/// This is the fixed shape re-declared verbatim across several suites that
/// only need a node row to satisfy a foreign key or placement lookup; suites
/// that vary the address, role, or state still build their own `INSERT`.
pub async fn insert_ready_worker_node(pool: &PgPool, node_id: NodeId) -> TestDbResult<()> {
    sqlx::query(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '127.0.0.1', 'worker', 'k8s', 'ready')",
    )
    .bind(node_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Pin `local_artifact_id` as the sandbox's current local artifact with kind
/// `disk` / origin `stop`, and register a `ready` `disk` snapshot for that
/// exact identity with a usable storage location at `storage_uri`.
///
/// This is the catalog state a stopped sandbox's evacuated rootfs leaves
/// behind: `BeginArtifactBackup(Disk)` + a `READY` `FinalizeArtifactBackup`
/// register the remote copy. The pin is written here directly:
/// `publish_stopped_artifact` mints it only in the node's own SQLite store,
/// and no Postgres writer sets a `stop` pin yet. Suites that need to vary the snapshot state, timestamp, or
/// artifact identity independently of the pin build their own `INSERT`s;
/// this covers the "the artifact is durable" shape they all otherwise repeat.
pub async fn publish_ready_disk_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    storage_uri: &str,
) -> TestDbResult<()> {
    sqlx::query(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop'
          WHERE id = $1",
    )
    .bind(sandbox_id)
    .bind(local_artifact_id)
    .execute(pool)
    .await?;
    let snapshot_id = SnapshotId::new();
    sqlx::query(
        "INSERT INTO snapshots
             (id, sandbox_id, type, state, timestamp, org_id,
              local_artifact_id, artifact_kind, artifact_origin)
         VALUES ($1, $2, 'disk', 'ready', NOW(), $3, $4, 'disk', 'stop')",
    )
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(SEED_ORG_ID)
    .bind(local_artifact_id)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO snapshot_storage_locations
             (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3)",
    )
    .bind(snapshot_id)
    .bind(storage_uri)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(())
}

/// Insert a `suspended`, `space`-managed sandbox owned by `user_id`, with no
/// runtime behind it: the state a suspend leaves while its snapshot uploads.
pub async fn insert_suspended_sandbox(
    pool: &PgPool,
    org_id: OrgId,
    user_id: UserId,
) -> TestDbResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    sqlx::query(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement,
             network_policy_generation
         )
         VALUES ($1, $2, $3, 'space', 'suspended', 'on_node', 1)",
    )
    .bind(sandbox_id)
    .bind(user_id)
    .bind(org_id)
    .execute(pool)
    .await?;
    Ok(sandbox_id)
}

/// Insert a `full` snapshot in `creating` for `sandbox_id`: a backup upload in
/// flight. The row was created `created_secs_ago`, and its upload worker last
/// started an attempt `last_attempt_secs_ago`, if it has heartbeated at all.
pub async fn insert_uploading_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    created_secs_ago: u64,
    last_attempt_secs_ago: Option<u64>,
) -> TestDbResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    sqlx::query(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, last_attempt_at)
         VALUES (
             $1, $2, 'full', 'creating',
             NOW() - make_interval(secs => $3::BIGINT),
             NOW() - make_interval(secs => $4::BIGINT)
         )",
    )
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(i64::try_from(created_secs_ago)?)
    .bind(last_attempt_secs_ago.map(i64::try_from).transpose()?)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

/// Insert a warm-pool slot receipt in the given state (`bound`, `claimed`,
/// `cleanup_pending`, ...) reserving `reserved_sandbox_id`, seeding the
/// template, template-release, and pool-config rows its foreign keys need.
/// Every seeded identifier derives from the reserved sandbox id, so multiple
/// receipts coexist in one database. `claimed_at` is backdated ten minutes so
/// grace-guarded reapers treat the receipt as settled.
///
/// This is the fixture for suites asserting that lifecycle transitions retire
/// (or preserve) the receipt; suites exercising the pool state machine itself
/// build slots through `WarmPoolStore`.
pub async fn insert_pool_slot_receipt(
    pool: &PgPool,
    reserved_sandbox_id: SandboxId,
    state: &str,
) -> TestDbResult<()> {
    let tag = reserved_sandbox_id.as_uuid().simple().to_string();
    let template_name = format!("pool-receipt-{tag}");
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO templates (id, name, org_id)
         VALUES ($1, $2, '00000000-0000-0000-0000-000000000001')",
    )
    .bind(Uuid::now_v7())
    .bind(&template_name)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO template_releases (id, template_name, type, hash)
         VALUES ($1, $2, 'fc', $3)",
    )
    .bind(template_release_id)
    .bind(&template_name)
    .bind(format!("sha256:{tag}"))
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO kubernetes_pool_configs (
             id, template_release_id, vcpu, memory_mib, target_ready_slots,
             refill_per_tick, max_warming_slots, namespace
         )
         VALUES ($1, $2, 2, 1024, 0, 0, 0, 'sandboxes')",
    )
    .bind(config_id)
    .bind(template_release_id)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO kubernetes_pool_slots (
             id, config_id, template_release_id, reserved_sandbox_id,
             template_name, content_hash, vcpu, memory_mib,
             pod_name, pod_namespace, state, claim_id, claimed_at
         )
         VALUES ($1, $2, $3, $4, $5, $6, 2, 1024,
                 $7, 'sandboxes', $8, $9, NOW() - INTERVAL '10 minutes')",
    )
    .bind(Uuid::now_v7())
    .bind(config_id)
    .bind(template_release_id)
    .bind(reserved_sandbox_id)
    .bind(&template_name)
    .bind(format!("sha256:{tag}"))
    .bind(format!("space-sbx-receipt-{tag}"))
    .bind(state)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    Ok(())
}

/// `SELECT state FROM kubernetes_pool_slots` for the given reservation:
/// `None` means the receipt is gone. Companion probe for
/// [`insert_pool_slot_receipt`].
pub async fn pool_slot_receipt_state(
    pool: &PgPool,
    reserved_sandbox_id: SandboxId,
) -> TestDbResult<Option<String>> {
    Ok(
        sqlx::query_scalar(
            "SELECT state FROM kubernetes_pool_slots WHERE reserved_sandbox_id = $1",
        )
        .bind(reserved_sandbox_id)
        .fetch_optional(pool)
        .await?,
    )
}

/// Return a migrated Postgres database cloned from the shared template.
///
/// This is the hard-fail API: Docker/container startup, template creation, and
/// per-test cloning errors are returned so tests can fail with `?`.
pub async fn pg_test_db() -> TestDbResult<TestDb> {
    pg_test_db_with_max_connections(2).await
}

/// Return a migrated Postgres database cloned from the process-local template,
/// using the requested pool size for the per-test database connection pool.
pub async fn pg_test_db_with_max_connections(max_connections: u32) -> TestDbResult<TestDb> {
    let Some(shared) = shared_postgres(false).await? else {
        return Err(FixtureError::boxed("postgres testcontainer is unavailable"));
    };

    shared.cloned_database(max_connections).await
}

/// Return a migrated Postgres database cloned from the shared template.
///
/// This is the graceful API for suites that return early when Docker is
/// unavailable. A container startup failure fails the test like
/// [`pg_test_db`] unless the run opted out with `SPACE_TEST_DEPS_OPTIONAL`
/// (see [`report_unavailable_dependency`]); only then does it map to
/// `Ok(None)`. Migration and cloning failures always fail the test because
/// they indicate broken setup.
pub async fn try_pg_test_db() -> TestDbResult<Option<TestDb>> {
    try_pg_test_db_with_max_connections(2).await
}

/// Return a migrated Postgres database cloned from the process-local template,
/// with the same container-unavailable semantics and using the requested
/// pool size for the per-test database connection pool.
pub async fn try_pg_test_db_with_max_connections(
    max_connections: u32,
) -> TestDbResult<Option<TestDb>> {
    let Some(shared) = shared_postgres(true).await? else {
        return Ok(None);
    };

    shared.cloned_database(max_connections).await.map(Some)
}

/// Return a **raw, unmigrated** database on the shared run-scoped Postgres.
///
/// Unlike [`pg_test_db`], the returned database is not cloned from the
/// migrated [`TEMPLATE_DATABASE`] template — it is Postgres's own blank
/// default template, with no schema and no `_sqlx_migrations` history. Use
/// this for tests that engineer a specific migration-table state by hand (or
/// run the migrator themselves) and would otherwise collide with a database
/// that already has every migration applied.
///
/// This is the hard-fail API: Docker/container startup and per-test creation
/// errors are returned so tests can fail with `?`.
pub async fn raw_pg_test_db() -> TestDbResult<TestDb> {
    raw_pg_test_db_with_max_connections(2).await
}

/// Like [`raw_pg_test_db`], with the requested pool size for the per-test
/// connection pool.
pub async fn raw_pg_test_db_with_max_connections(max_connections: u32) -> TestDbResult<TestDb> {
    let Some(shared) = shared_postgres(false).await? else {
        return Err(FixtureError::boxed("postgres testcontainer is unavailable"));
    };

    shared.cloned_raw_database(max_connections).await
}

/// Return a raw, unmigrated database on the shared run-scoped Postgres.
///
/// This is the graceful API for suites that return early when Docker is
/// unavailable. A container startup failure maps to `Ok(None)` only when the
/// run opted out with `SPACE_TEST_DEPS_OPTIONAL` (see
/// [`report_unavailable_dependency`]); database creation failures always fail
/// the test because they indicate broken setup.
pub async fn try_raw_pg_test_db() -> TestDbResult<Option<TestDb>> {
    try_raw_pg_test_db_with_max_connections(2).await
}

/// Like [`try_raw_pg_test_db`], with the requested pool size for the per-test
/// connection pool.
pub async fn try_raw_pg_test_db_with_max_connections(
    max_connections: u32,
) -> TestDbResult<Option<TestDb>> {
    let Some(shared) = shared_postgres(true).await? else {
        return Ok(None);
    };

    shared.cloned_raw_database(max_connections).await.map(Some)
}

/// Opts a run out of [`require_test_deps`]: present, non-empty and not `0`
/// turns an unavailable service dependency into a counted skip.
const TEST_DEPS_OPTIONAL_ENV: &str = "SPACE_TEST_DEPS_OPTIONAL";
/// The variable CI set before dependencies were required by default. Set to
/// anything but empty or `0` it still requires them, whatever
/// [`TEST_DEPS_OPTIONAL_ENV`] says; set to empty or `0` it keeps its older
/// meaning, optional.
const REQUIRE_TEST_DEPS_ENV: &str = "SPACE_CI_REQUIRE_TEST_DEPS";

/// What a test does when a service dependency it needs (Postgres, Redis, or
/// the container runtime that starts them) is unavailable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TestDepsPolicy {
    /// Fail the test. The default, when `required_by` is `None`; otherwise it
    /// names the setting that requires dependencies whatever the opt-out says,
    /// so the failure does not offer an opt-out that cannot work.
    Required { required_by: Option<&'static str> },
    /// Skip the test with a `SPACE-TEST-DEP-SKIP:` marker. Carries which
    /// setting opted out, so every marker says why the run allowed it.
    Optional { opted_out_by: &'static str },
}

impl TestDepsPolicy {
    fn from_env(env: &dyn Environment) -> Self {
        Self::from_values(
            env.var(REQUIRE_TEST_DEPS_ENV).ok().as_deref(),
            env.var(TEST_DEPS_OPTIONAL_ENV).ok().as_deref(),
        )
    }

    fn from_values(require: Option<&str>, optional: Option<&str>) -> Self {
        let on = |value: Option<&str>| value.is_some_and(|value| !value.is_empty() && value != "0");
        if on(require) {
            Self::Required {
                required_by: Some("SPACE_CI_REQUIRE_TEST_DEPS is set"),
            }
        } else if on(optional) {
            Self::Optional {
                opted_out_by: "SPACE_TEST_DEPS_OPTIONAL is set",
            }
        } else if require.is_some() {
            Self::Optional {
                opted_out_by: "SPACE_CI_REQUIRE_TEST_DEPS is empty or 0",
            }
        } else {
            Self::Required { required_by: None }
        }
    }
}

/// True unless the run opted out of failing on an unavailable test
/// dependency (Postgres/Redis testcontainer) with `SPACE_TEST_DEPS_OPTIONAL`.
///
/// Runtime environment check rather than a compile-time cfg so a run can opt
/// out without changing compile flags (which would invalidate every sccache
/// key). Callers that start their own container should prefer
/// [`report_unavailable_dependency`], which also says how to fix the failure.
pub fn require_test_deps() -> bool {
    matches!(
        TestDepsPolicy::from_env(&ProcessEnvironment),
        TestDepsPolicy::Required { .. }
    )
}

/// Decide what a test does about a service `dependency` it could not start or
/// reach, with `detail` saying why.
///
/// Returns the error the test should fail with unless the run opted out with
/// `SPACE_TEST_DEPS_OPTIONAL`. Under the opt-out it records the skip with
/// [`report_dependency_skip`] and returns `Ok(())`, and the caller returns
/// early without testing anything.
pub fn report_unavailable_dependency(dependency: &str, detail: &dyn Display) -> TestDbResult<()> {
    let log = std::env::var("SPACE_TEST_DEP_SKIP_LOG").ok();
    unavailable_dependency_outcome(
        TestDepsPolicy::from_env(&ProcessEnvironment),
        dependency,
        detail,
        log.as_deref().map(Path::new),
    )
}

fn unavailable_dependency_outcome(
    policy: TestDepsPolicy,
    dependency: &str,
    detail: &dyn Display,
    log: Option<&Path>,
) -> TestDbResult<()> {
    match policy {
        TestDepsPolicy::Required { required_by: None } => Err(unavailable_dependency_error(
            dependency,
            detail,
            &format!(
                "Test dependencies are required by default. To skip tests that need it \
                 instead, set {TEST_DEPS_OPTIONAL_ENV}=1; each skip prints a \
                 SPACE-TEST-DEP-SKIP: marker."
            ),
        )),
        TestDepsPolicy::Required {
            required_by: Some(setting),
        } => Err(unavailable_dependency_error(
            dependency,
            detail,
            &format!(
                "Test dependencies are required because {setting}, which overrides \
                 {TEST_DEPS_OPTIONAL_ENV}."
            ),
        )),
        TestDepsPolicy::Optional { opted_out_by } => {
            report_dependency_skip_to(
                &format!("{dependency} unavailable ({opted_out_by}): {detail}"),
                log,
            )?;
            Ok(())
        }
    }
}

/// `requirement` says why the test may not skip, and whether the run can opt
/// out. One line, so a test that returns the error prints it readably through
/// the derived `Debug`.
fn unavailable_dependency_error(
    dependency: &str,
    detail: &dyn Display,
    requirement: &str,
) -> Box<dyn Error + Send + Sync> {
    FixtureError::boxed(format!(
        "test dependency {dependency} is unavailable: {detail}. Make a Docker daemon \
         reachable: the fixtures start {dependency} in it, and `cargo nextest run` \
         starts the shared Postgres and Redis through its setup scripts \
         (ci/scripts/setup-nextest-postgres.sh, ci/scripts/setup-nextest-redis.sh). \
         {requirement} See CONTRIBUTING.md#run-the-tests."
    ))
}

/// Record that a test skipped because a dependency was unavailable.
///
/// Emits a grep-able `SPACE-TEST-DEP-SKIP:` marker on stderr and, when
/// `SPACE_TEST_DEP_SKIP_LOG` names an absolute file, appends the same line
/// there so CI can count skips across a build even though nextest hides the
/// captured output of passing tests. A configured log is part of the
/// measurement contract: invalid paths and write failures are returned rather
/// than silently producing incomplete soak data.
pub fn report_dependency_skip(message: &str) -> io::Result<()> {
    let path = std::env::var("SPACE_TEST_DEP_SKIP_LOG").ok();
    report_dependency_skip_to(message, path.as_deref().map(Path::new))
}

fn report_dependency_skip_to(message: &str, path: Option<&Path>) -> io::Result<()> {
    // Keep the append-only measurement format one physical line per skip even
    // when a container runtime returns a multi-line diagnostic.
    let message = message
        .split(['\r', '\n'])
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let record = format!("SPACE-TEST-DEP-SKIP: {message}\n");
    eprint!("{record}");
    if let Some(path) = path {
        if !path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SPACE_TEST_DEP_SKIP_LOG must be an absolute path",
            ));
        }
        append_skip_record(path, record.as_bytes()).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "failed to append SPACE_TEST_DEP_SKIP_LOG at {}: {error}",
                    path.display()
                ),
            )
        })?;
    }
    Ok(())
}

fn append_skip_record(path: &Path, record: &[u8]) -> io::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    file.write_all(record)
}

async fn shared_postgres(graceful: bool) -> TestDbResult<Option<Arc<SharedPostgres>>> {
    let shared_cell = SHARED_POSTGRES
        .get_or_init(|| async { Mutex::new(Weak::new()) })
        .await;
    let mut shared_guard = shared_cell.lock().await;

    if let Some(shared) = shared_guard.upgrade() {
        return Ok(Some(shared));
    }

    match SharedPostgres::start().await {
        Ok(shared) => {
            let shared = Arc::new(shared);
            *shared_guard = Arc::downgrade(&shared);
            Ok(Some(shared))
        }
        Err(InitError::Unavailable(message)) if graceful => {
            report_unavailable_dependency("postgres", &message)?;
            Ok(None)
        }
        Err(InitError::Unavailable(message)) => Err(unavailable_dependency_error(
            "postgres",
            &message,
            &format!("This fixture never skips, whatever {TEST_DEPS_OPTIONAL_ENV} says."),
        )),
        Err(InitError::Failed(message)) => Err(FixtureError::boxed(message)),
    }
}

struct SharedPostgres {
    _container: Option<ContainerAsync<PostgresImage>>,
    admin_database_url: String,
    clone_lock: Mutex<()>,
}

impl SharedPostgres {
    async fn start() -> Result<Self, InitError> {
        if let Ok(admin_database_url) = std::env::var(SHARED_POSTGRES_ADMIN_URL_ENV) {
            database_url_from_admin(&admin_database_url, TEMPLATE_DATABASE)
                .map_err(|error| InitError::failed(error.to_string()))?;
            return Ok(Self {
                _container: None,
                admin_database_url,
                clone_lock: Mutex::new(()),
            });
        }

        let (image_name, image_tag) =
            test_image_ref("TESTCONTAINERS_POSTGRES_IMAGE", DEFAULT_POSTGRES_IMAGE)
                .map_err(|error| InitError::failed(error.to_string()))?;

        let container = PostgresImage::default()
            .with_host_auth()
            .with_name(image_name)
            .with_tag(image_tag)
            .start()
            .await
            .map_err(|error| InitError::Unavailable(error.to_string()))?;

        let host = container
            .get_host()
            .await
            .map_err(|error| InitError::failed(format!("failed to get postgres host: {error}")))?;
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .map_err(|error| InitError::failed(format!("failed to get postgres port: {error}")))?;
        let admin_database_url = database_url(&host.to_string(), port, "postgres");
        let admin_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&admin_database_url)
            .await
            .map_err(|error| {
                InitError::failed(format!("failed to connect to postgres: {error}"))
            })?;

        let template_database_url = database_url(&host.to_string(), port, TEMPLATE_DATABASE);
        create_template_database(&admin_pool, &template_database_url).await?;
        admin_pool.close().await;

        Ok(Self {
            _container: Some(container),
            admin_database_url,
            clone_lock: Mutex::new(()),
        })
    }

    async fn cloned_database(self: &Arc<Self>, max_connections: u32) -> TestDbResult<TestDb> {
        self.create_database(max_connections, Some(TEMPLATE_DATABASE))
            .await
    }

    /// Create a database on the shared server without cloning it from the
    /// migrated [`TEMPLATE_DATABASE`]. The new database is Postgres's own
    /// blank default template (`template1`): no schema, no rows, nothing
    /// applied. For callers that manage their own migration-table state
    /// directly and would collide with a pre-migrated clone.
    async fn cloned_raw_database(self: &Arc<Self>, max_connections: u32) -> TestDbResult<TestDb> {
        self.create_database(max_connections, None).await
    }

    async fn create_database(
        self: &Arc<Self>,
        max_connections: u32,
        template: Option<&str>,
    ) -> TestDbResult<TestDb> {
        let database_name = format!("space_test_{}", Uuid::now_v7().simple());
        // FILE_COPY copies the template's files instead of the WAL_LOG default,
        // which writes every page of the template to WAL and through shared
        // buffers: about 6 MB per clone, and 7.8 GB of WAL across the 1,286
        // clones of one CI run. FILE_COPY pays two checkpoints instead, which
        // cost little on these throwaway servers because neither runs with
        // fsync (see setup-nextest-postgres.sh and the testcontainers default).
        let create_database = match template {
            Some(template) => format!(
                "CREATE DATABASE {} TEMPLATE {} STRATEGY FILE_COPY",
                quote_ident(&database_name),
                quote_ident(template)
            ),
            None => format!(
                "CREATE DATABASE {} STRATEGY FILE_COPY",
                quote_ident(&database_name)
            ),
        };

        let clone_guard = self.clone_lock.lock().await;
        let admin_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&self.admin_database_url)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(create_database.as_str()))
            .execute(&admin_pool)
            .await?;
        admin_pool.close().await;
        drop(clone_guard);

        // Arm cleanup as soon as the database exists: a failure deriving the
        // URL or connecting the per-test pool below must still drop the
        // database rather than strand it on the shared run-scoped server.
        let cleanup = DatabaseCleanup {
            database_name,
            admin_database_url: self.admin_database_url.clone(),
        };

        let database_url =
            database_url_from_admin(&self.admin_database_url, &cleanup.database_name)?;
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect(&database_url)
            .await?;

        Ok(TestDb {
            pool,
            database_url,
            _cleanup: cleanup,
            _shared_postgres: Arc::clone(self),
        })
    }
}

async fn create_template_database(
    admin_pool: &PgPool,
    template_database_url: &str,
) -> Result<(), InitError> {
    // Resolved first, so a misspelled variant fails before a full migration run.
    let variant =
        SchemaVariant::from_env().map_err(|error| InitError::failed(error.to_string()))?;
    let create_template = format!("CREATE DATABASE {}", quote_ident(TEMPLATE_DATABASE));
    sqlx::query(sqlx::AssertSqlSafe(create_template.as_str()))
        .execute(admin_pool)
        .await
        .map_err(|error| {
            InitError::failed(format!(
                "failed to create postgres template database: {error}"
            ))
        })?;

    let template_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(template_database_url)
        .await
        .map_err(|error| {
            InitError::failed(format!(
                "failed to connect to postgres template database: {error}"
            ))
        })?;

    POSTGRES_MIGRATOR
        .run(&template_pool)
        .await
        .map_err(|error| {
            InitError::failed(format!(
                "failed to migrate postgres template database: {error}"
            ))
        })?;
    if let Some(variant) = variant {
        sqlx::raw_sql(variant.sql())
            .execute(&template_pool)
            .await
            .map_err(|error| {
                InitError::failed(format!(
                    "failed to apply schema variant {variant} to the postgres template \
                     database: {error}"
                ))
            })?;
    }
    // Cross-organization tests use these stable IDs independently of production seeds.
    sqlx::query(
        "INSERT INTO organizations (id, name, slug) VALUES
         ('00000000-0000-0000-0000-000000000002', 'Test Organization A', 'test-org-a'),
         ('00000000-0000-0000-0000-000000000003', 'Test Organization B', 'test-org-b')
         ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, slug = EXCLUDED.slug",
    )
    .execute(&template_pool)
    .await
    .map_err(|error| {
        InitError::failed(format!("failed to provision test organizations: {error}"))
    })?;
    template_pool.close().await;

    let lock_template = format!(
        "ALTER DATABASE {} WITH IS_TEMPLATE true ALLOW_CONNECTIONS false",
        quote_ident(TEMPLATE_DATABASE)
    );
    sqlx::query(sqlx::AssertSqlSafe(lock_template.as_str()))
        .execute(admin_pool)
        .await
        .map_err(|error| {
            InitError::failed(format!(
                "failed to lock postgres template database: {error}"
            ))
        })?;

    Ok(())
}

/// Initialize the migrated template used by the nextest run-level Postgres.
///
/// This is public for the setup binary shipped by this crate; tests should use
/// [`pg_test_db`] or [`try_pg_test_db`] instead.
#[doc(hidden)]
pub async fn initialize_postgres_template(admin_database_url: &str) -> TestDbResult<()> {
    let template_database_url = database_url_from_admin(admin_database_url, TEMPLATE_DATABASE)?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(admin_database_url)
        .await?;
    let result = create_template_database(&admin_pool, &template_database_url).await;
    admin_pool.close().await;
    result.map_err(|error| FixtureError::boxed(error.message()))
}

fn database_url(host: &str, port: u16, database: &str) -> String {
    format!("postgres://postgres@{host}:{port}/{database}?sslmode=disable")
}

fn database_url_from_admin(admin_database_url: &str, database: &str) -> TestDbResult<String> {
    admin_database_url
        .strip_suffix("/postgres?sslmode=disable")
        .map(|prefix| format!("{prefix}/{database}?sslmode=disable"))
        .ok_or_else(|| {
            FixtureError::boxed("postgres admin URL must end with /postgres?sslmode=disable")
        })
}

fn quote_ident(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', r#""""#))
}

enum InitError {
    Unavailable(String),
    Failed(String),
}

impl InitError {
    fn failed(message: String) -> Self {
        Self::Failed(message)
    }

    fn message(self) -> String {
        match self {
            Self::Unavailable(message) | Self::Failed(message) => message,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct FixtureError {
    message: String,
}

impl FixtureError {
    fn new(message: String) -> Self {
        Self { message }
    }

    fn boxed(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
        Box::new(Self {
            message: message.into(),
        })
    }
}

#[cfg(test)]
mod tests;
