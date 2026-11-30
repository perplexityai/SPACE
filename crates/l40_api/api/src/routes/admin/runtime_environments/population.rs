//! Population aggregation and shared request-deadline helpers for
//! `/runtime-environments`.
//!
//! `GET /runtime-environments/population` and the strand checks on
//! `PUT /runtime-environments/default` and
//! `PUT /runtime-environments/{environment_ref}/state` share one end-to-end
//! deadline ([`POPULATION_DEADLINE`], `25s`) so multi-statement reads, lock
//! waits, and pool acquisition either finish or answer a retryable `503 Service
//! Unavailable` within `pplx-space-admin-cli`'s `30s` HTTP timeout instead of
//! stranding the caller at a client-side transport timeout.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use axum::{
    Extension, Json,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind, TxSettings};
use pplx_space_runtime_environment_policy_store::{
    self as policy_store, GetPolicyError, RuntimeEnvironmentPolicy,
};
use serde::Serialize;

use super::super::runtime_environment_store as store;
use super::super::support::{api_error, db_error, read_db_error, require_managing_org_admin};
use super::policy_read_error;
use crate::middleware::auth::AuthUser;
use crate::routes::AppState;

/// End-to-end deadline shared across population reads and strand-checked policy
/// writes (`25s`, leaving `5s` of margin inside `pplx-space-admin-cli`'s `30s`
/// HTTP request timeout).
pub(super) const POPULATION_DEADLINE: Duration =
    pplx_space_sandbox_store::runtime_population::POPULATION_STATEMENT_TIMEOUT;

/// Shared wall-clock deadline across pool checkouts, read-only `sandboxes`
/// snapshot scans, and policy write transactions up to commit.
#[derive(Clone, Copy)]
pub(super) struct PopulationDeadline {
    budget: Duration,
    until: tokio::time::Instant,
}

impl PopulationDeadline {
    pub(super) fn start(budget: Duration) -> Self {
        Self {
            budget,
            until: tokio::time::Instant::now() + budget,
        }
    }

    pub(super) fn until(&self) -> tokio::time::Instant {
        self.until
    }

    /// Remaining time before [`Self::until`], or a `503 Service Unavailable`
    /// response when less than `1ms` remains (`0ms` would disable PostgreSQL's
    /// `statement_timeout`).
    pub(super) fn remaining(&self, step: &str) -> Result<Duration, Box<Response>> {
        let remaining = self
            .until
            .saturating_duration_since(tokio::time::Instant::now());
        if remaining < Duration::from_millis(1) {
            return Err(Box::new(self.expired_response(step)));
        }
        Ok(remaining)
    }

    pub(super) fn expired_response(&self, step: &str) -> Response {
        let message = format!(
            "runtime environment request didn't finish within {:?} while {step}; retry the request",
            self.budget
        );
        tracing::warn!(budget = ?self.budget, step, "runtime environment deadline expired");
        api_error(StatusCode::SERVICE_UNAVAILABLE, message).into_response()
    }

    fn db_timeout_response(step: &str, err: &DbError) -> Option<Response> {
        let why = match err.kind() {
            DbErrorKind::PoolTimedOut => {
                "the database pool handed out no connection within its acquire timeout"
            }
            DbErrorKind::QueryCanceled => {
                "the statement was canceled by its statement timeout or an operator cancel"
            }
            _ => return None,
        };
        let message = format!(
            "runtime environment database step timed out while {step}: {why}; retry the request"
        );
        tracing::warn!(error = %err, step, "runtime environment database step timed out");
        Some(api_error(StatusCode::SERVICE_UNAVAILABLE, message).into_response())
    }

    pub(super) fn classify_read_db(&self, step: &str, err: DbError) -> Response {
        Self::db_timeout_response(step, &err).unwrap_or_else(|| read_db_error(err))
    }

    pub(super) fn classify_write_db(&self, step: &str, err: DbError) -> Response {
        Self::db_timeout_response(step, &err).unwrap_or_else(|| db_error(err).into_response())
    }

    pub(super) async fn run_read_db<T>(
        &self,
        step: &str,
        fut: impl Future<Output = Result<T, DbError>>,
    ) -> Result<T, Box<Response>> {
        match tokio::time::timeout_at(self.until, fut).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(err)) => Err(Box::new(self.classify_read_db(step, err))),
            Err(_) => Err(Box::new(self.expired_response(step))),
        }
    }

    pub(super) async fn run_write_db<T>(
        &self,
        step: &str,
        fut: impl Future<Output = Result<T, DbError>>,
    ) -> Result<T, Box<Response>> {
        match tokio::time::timeout_at(self.until, fut).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(err)) => Err(Box::new(self.classify_write_db(step, err))),
            Err(_) => Err(Box::new(self.expired_response(step))),
        }
    }

    pub(super) async fn run_policy<T>(
        &self,
        step: &str,
        fut: impl Future<Output = Result<T, GetPolicyError>>,
    ) -> Result<T, Box<Response>> {
        match tokio::time::timeout_at(self.until, fut).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(GetPolicyError::Database(err))) => {
                Err(Box::new(self.classify_read_db(step, err)))
            }
            Ok(Err(error)) => Err(Box::new(policy_read_error(error))),
            Err(_) => Err(Box::new(self.expired_response(step))),
        }
    }

    /// Open a write transaction on `pool` and bound all statements inside it to
    /// the remaining request deadline.
    pub(super) async fn begin_write_tx<'a>(
        &self,
        pool: &'a sqlx::PgPool,
    ) -> Result<sqlx::Transaction<'a, sqlx::Postgres>, Box<Response>> {
        let mut tx = self
            .run_write_db("opening the policy transaction", async {
                pool.begin().await.map_err(DbError::from)
            })
            .await?;
        let remaining = self.remaining("setting the policy transaction timeout")?;
        self.run_write_db(
            "setting the policy transaction timeout",
            (*tx).set_local_statement_timeout(remaining),
        )
        .await?;
        Ok(tx)
    }

    /// Scan `sandboxes` inside an isolated `REPEATABLE READ READ ONLY` snapshot
    /// transaction outside any policy row lock, bounded by the remaining
    /// deadline.
    pub(super) async fn scan_sandbox_population(
        &self,
        pool: &sqlx::PgPool,
    ) -> Result<Vec<store::SandboxPopulationRow>, Box<Response>> {
        let db = Db::from(pool.clone());
        let mut snap = self
            .run_read_db(
                "opening the sandbox population snapshot",
                db.begin_snapshot(),
            )
            .await?;
        let remaining = self.remaining("counting the sandbox population")?;
        let rows = self
            .run_read_db(
                "counting the sandbox population",
                store::sandbox_population(&mut snap, remaining),
            )
            .await?;
        self.run_read_db("committing the sandbox population snapshot", snap.commit())
            .await?;
        Ok(rows)
    }
}

/// Work bound to one environment, or to none.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub(super) struct PopulationCounts {
    pub(super) sandboxes: u64,
    /// `sandboxes`, split by raw `sandboxes.lifecycle`.
    pub(super) sandboxes_by_lifecycle: BTreeMap<String, u64>,
    /// How many of `sandboxes` can't run again: `deleting`, or `failed`
    /// with no live evidence and nothing the repair
    /// loop could revert to.
    pub(super) sandboxes_not_runnable: u64,
    pub(super) template_releases: u64,
    /// How many of `template_releases` a tag points to or an enabled pool
    /// config pins: the ones that still create sandboxes.
    pub(super) template_releases_in_use: u64,
}

impl PopulationCounts {
    fn add_sandboxes(&mut self, lifecycle: String, runnable: bool, count: u64) {
        self.sandboxes += count;
        if !runnable {
            self.sandboxes_not_runnable += count;
        }
        *self.sandboxes_by_lifecycle.entry(lifecycle).or_default() += count;
    }

    /// Sandboxes that can run again. One that can't, per
    /// [`store::SandboxPopulationRow::runnable`], is reported but strands
    /// nothing, so it never asks for `strand`.
    pub(super) fn runnable_sandboxes(&self) -> u64 {
        self.sandboxes.saturating_sub(self.sandboxes_not_runnable)
    }

    /// Whether this work bound to a stopping environment needs `strand`.
    pub(super) fn gates(&self) -> bool {
        self.runnable_sandboxes() > 0 || self.template_releases_in_use > 0
    }

    fn add(&mut self, other: &Self) {
        self.sandboxes += other.sandboxes;
        self.sandboxes_not_runnable += other.sandboxes_not_runnable;
        self.template_releases += other.template_releases;
        self.template_releases_in_use += other.template_releases_in_use;
        for (lifecycle, count) in &other.sandboxes_by_lifecycle {
            *self
                .sandboxes_by_lifecycle
                .entry(lifecycle.clone())
                .or_default() += count;
        }
    }
}

/// What a binding record says about the environment of one group of rows.
#[derive(Debug, Eq, PartialEq)]
pub(super) enum Binding {
    Bound(EnvironmentReference),
    /// A record with no environment: legacy work.
    Unbound,
    /// No record at all: a sandbox its node publishes no observation of, a
    /// suspended or restoring one with no snapshot a restore could pick, or a
    /// failed one with no live
    /// observation and no repair snapshot, whether or not an execution is
    /// still live.
    Unrecorded,
    /// A recorded environment this build can't parse.
    Invalid,
}

pub(super) fn binding(environment_ref: Option<&str>, recorded: bool, malformed: bool) -> Binding {
    if malformed {
        return Binding::Invalid;
    }
    match environment_ref {
        Some(value) => value.parse().map_or(Binding::Invalid, Binding::Bound),
        None if recorded => Binding::Unbound,
        None => Binding::Unrecorded,
    }
}

/// `COUNT(*)` is never negative; a value that somehow is counts as zero
/// rather than failing the read.
fn count(value: i64) -> u64 {
    u64::try_from(value).unwrap_or_default()
}

#[derive(Debug, Default, Eq, PartialEq)]
pub(super) struct Population {
    pub(super) environments: BTreeMap<EnvironmentReference, PopulationCounts>,
    pub(super) unbound: PopulationCounts,
    pub(super) unrecorded: PopulationCounts,
    pub(super) invalid: PopulationCounts,
}

impl Population {
    pub(super) fn from_rows(
        sandboxes: Vec<store::SandboxPopulationRow>,
        template_releases: Vec<store::TemplateReleasePopulationRow>,
    ) -> Self {
        let mut population = Self::default();
        for row in sandboxes {
            population
                .counts(binding(
                    row.environment_ref.as_deref(),
                    row.recorded,
                    row.malformed,
                ))
                .add_sandboxes(row.lifecycle, row.runnable, count(row.sandboxes));
        }
        for row in template_releases {
            // The release row is its own binding record.
            let counts =
                population.counts(binding(row.environment_ref.as_deref(), true, row.malformed));
            let releases = count(row.template_releases);
            counts.template_releases += releases;
            if row.in_use {
                counts.template_releases_in_use += releases;
            }
        }
        population
    }

    fn counts(&mut self, binding: Binding) -> &mut PopulationCounts {
        match binding {
            Binding::Bound(environment) => self.environments.entry(environment).or_default(),
            Binding::Unbound => &mut self.unbound,
            Binding::Unrecorded => &mut self.unrecorded,
            Binding::Invalid => &mut self.invalid,
        }
    }
}

/// The work a policy write could strand: everything bound to the
/// environments that would stop executing, and the sandboxes whose
/// environment this server can't tell, because they have no binding, an
/// unreadable one, or no record.
///
/// A template release counts only while it's in use: creates by tag run it
/// (where creates boot the twin they resolve to, the release the tagged build
/// resolves to) or an enabled pool config pins it. A superseded release stays until its
/// template is deleted, so counting it would make blocking an old environment
/// need `strand` long after every template was rebuilt; sandboxes already
/// made from it count on their own. An in-use release counts when it's bound
/// to a stopping environment, or when its environment can't be told, since
/// new creates from it may run on the one that stops. All of them are
/// reported.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub(super) struct AtRisk {
    /// The environments that would stop executing with work bound to them,
    /// whether or not that work needs `strand`.
    pub(super) environments: Vec<EnvironmentReference>,
    /// The work bound to `environments`, summed.
    pub(super) bound: PopulationCounts,
    pub(super) unbound: PopulationCounts,
    pub(super) unrecorded: PopulationCounts,
    pub(super) invalid: PopulationCounts,
}

impl AtRisk {
    fn of<'a>(
        population: &Population,
        stopping: impl IntoIterator<Item = (&'a EnvironmentReference, &'a PopulationCounts)>,
    ) -> Self {
        let mut environments = Vec::new();
        let mut bound = PopulationCounts::default();
        // Every stopping environment with work bound to it is reported;
        // whether that work needs `strand` is `is_empty`'s question.
        for (environment, counts) in stopping {
            if counts.sandboxes > 0 || counts.template_releases > 0 {
                environments.push(*environment);
                bound.add(counts);
            }
        }
        Self {
            environments,
            bound,
            unbound: population.unbound.clone(),
            unrecorded: population.unrecorded.clone(),
            invalid: population.invalid.clone(),
        }
    }

    /// Blocking `environment` stops it executing.
    pub(super) fn of_block(population: &Population, environment: EnvironmentReference) -> Self {
        Self::of(
            population,
            population
                .environments
                .iter()
                .filter(|(candidate, _)| **candidate == environment),
        )
    }

    /// The first default starts narrowing: every environment with no state,
    /// or with one that doesn't execute (a block only direct SQL can leave
    /// without a default), stops executing, other than the new default. Later
    /// defaults only add the new one as `allowed`, so they never stop
    /// anything.
    pub(super) fn of_first_default(
        population: &Population,
        policy: &RuntimeEnvironmentPolicy,
        default: EnvironmentReference,
    ) -> Self {
        Self::of(
            population,
            population.environments.iter().filter(|(environment, _)| {
                **environment != default
                    && policy
                        .environments
                        .get(environment)
                        .is_none_or(|state| !state.executes())
            }),
        )
    }

    pub(super) fn is_empty(&self) -> bool {
        !self.bound.gates()
            && self.unbound.runnable_sandboxes() == 0
            && self.unrecorded.runnable_sandboxes() == 0
            && self.invalid.runnable_sandboxes() == 0
            // A tag or pool on a release whose environment can't be told may
            // create on the one that stops.
            && self.unbound.template_releases_in_use == 0
            && self.invalid.template_releases_in_use == 0
    }
}

#[derive(Debug, Serialize)]
pub(super) struct EnvironmentPopulationResponse {
    pub(super) environment_ref: EnvironmentReference,
    /// `null` for an environment with work bound to it but no state row.
    pub(super) state: Option<&'static str>,
    pub(super) is_default: bool,
    #[serde(flatten)]
    pub(super) counts: PopulationCounts,
}

/// `GET /runtime-environments/population`.
#[derive(Debug, Serialize)]
pub(super) struct PopulationResponse {
    /// The policy generation `state` and `is_default` were read at.
    pub(super) generation: u64,
    /// Every environment with a state or with work bound to it.
    pub(super) environments: Vec<EnvironmentPopulationResponse>,
    /// Records with no environment binding: legacy work, which executes as
    /// the environment it matches.
    pub(super) unbound: PopulationCounts,
    /// Sandboxes with no binding record: no observation from their node, a
    /// suspended or restoring one with no snapshot a restore could pick, or a
    /// failed one with no live observation and no repair snapshot.
    pub(super) unrecorded: PopulationCounts,
    /// Records whose environment binding this build can't parse.
    pub(super) invalid: PopulationCounts,
}

pub(super) fn population_response(
    policy: &RuntimeEnvironmentPolicy,
    mut population: Population,
) -> PopulationResponse {
    for environment in policy.environments.keys() {
        population.environments.entry(*environment).or_default();
    }
    PopulationResponse {
        generation: policy.generation,
        environments: population
            .environments
            .into_iter()
            .map(|(environment, counts)| EnvironmentPopulationResponse {
                environment_ref: environment,
                state: policy
                    .environments
                    .get(&environment)
                    .map(|state| state.as_str()),
                is_default: policy.default_environment == Some(environment),
                counts,
            })
            .collect(),
        unbound: population.unbound,
        unrecorded: population.unrecorded,
        invalid: population.invalid,
    }
}

/// `GET /runtime-environments/population`: aggregate counts of sandboxes
/// and template releases per environment binding. Never a row list.
pub(in crate::routes::admin) async fn get_runtime_environment_population(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    population_within(&state, POPULATION_DEADLINE).await
}

/// [`get_runtime_environment_population`] post-authorization under a shared
/// `budget` across snapshot acquisition, policy read, sandbox scan, template
/// release resolution, and snapshot commit.
pub(super) async fn population_within(state: &AppState, budget: Duration) -> Response {
    let deadline = PopulationDeadline::start(budget);
    let db = Db::from(state.pool.clone());
    let mut tx = match deadline
        .run_read_db("opening the population snapshot", db.begin_snapshot())
        .await
    {
        Ok(tx) => tx,
        Err(response) => return *response,
    };
    let policy = match deadline
        .run_policy(
            "reading the runtime environment policy",
            policy_store::get(&mut tx),
        )
        .await
    {
        Ok(policy) => policy,
        Err(response) => return *response,
    };
    let remaining = match deadline.remaining("counting the sandbox population") {
        Ok(remaining) => remaining,
        Err(response) => return *response,
    };
    let sandboxes = match deadline
        .run_read_db(
            "counting the sandbox population",
            store::sandbox_population(&mut tx, remaining),
        )
        .await
    {
        Ok(rows) => rows,
        Err(response) => return *response,
    };
    let remaining = match deadline.remaining("counting template releases") {
        Ok(remaining) => remaining,
        Err(response) => return *response,
    };
    if let Err(response) = deadline
        .run_read_db(
            "setting the template-release statement timeout",
            tx.set_local_statement_timeout(remaining),
        )
        .await
    {
        return *response;
    }
    let template_releases = match deadline
        .run_read_db(
            "counting template releases",
            store::template_release_population(
                &mut tx,
                state.sandbox_controller.boots_template_twins(),
            ),
        )
        .await
    {
        Ok(rows) => rows,
        Err(response) => return *response,
    };
    if let Err(response) = deadline
        .run_read_db("committing the population snapshot", tx.commit())
        .await
    {
        return *response;
    }
    Json(population_response(
        &policy,
        Population::from_rows(sandboxes, template_releases),
    ))
    .into_response()
}
