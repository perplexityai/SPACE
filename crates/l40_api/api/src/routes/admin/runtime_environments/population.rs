//! `GET /runtime-environments/population` and the per-binding counts of
//! sandboxes and template releases that the policy writes check before
//! stopping an environment.

use std::collections::BTreeMap;

use axum::{
    Extension, Json,
    extract::State,
    response::{IntoResponse, Response},
};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_runtime_environment_policy_store::{self as policy_store, RuntimeEnvironmentPolicy};
use serde::Serialize;

use super::policy_read_error;
use crate::middleware::auth::AuthUser;
use crate::routes::AppState;
use crate::routes::admin::runtime_environment_store as store;
use crate::routes::admin::support::{read_db_error, require_managing_org_admin};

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
    pub(super) fn add_sandboxes(&mut self, lifecycle: String, runnable: bool, count: u64) {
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

    pub(super) fn add(&mut self, other: &Self) {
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
pub(in crate::routes::admin) enum Binding {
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

pub(in crate::routes::admin) fn binding(
    environment_ref: Option<&str>,
    recorded: bool,
    malformed: bool,
) -> Binding {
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
pub(in crate::routes::admin) fn count(value: i64) -> u64 {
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

    pub(super) fn counts(&mut self, binding: Binding) -> &mut PopulationCounts {
        match binding {
            Binding::Bound(environment) => self.environments.entry(environment).or_default(),
            Binding::Unbound => &mut self.unbound,
            Binding::Unrecorded => &mut self.unrecorded,
            Binding::Invalid => &mut self.invalid,
        }
    }
}

/// `boots_template_twins`: whether this deployment's creates boot the twin
/// they resolve to ([`crate::controllers::substrate::Substrate::boots_template_twins`]),
/// so a tag stops counting for a release that has one.
///
/// On `&Db` (the block check, the first-default check and the population
/// report) each read is its own statement on the pool, outside any
/// transaction; on `&mut Tx` (the recheck under the policy row lock) both
/// run in the caller's transaction. One body, so the check and the recheck
/// can't count differently.
pub(super) async fn read_population(
    mut executor: impl PopulationExecutor,
    boots_template_twins: bool,
) -> Result<Population, DbError> {
    let sandboxes = store::sandbox_population(executor.reborrow()).await?;
    let template_releases =
        store::template_release_population(executor.reborrow(), boots_template_twins).await?;
    Ok(Population::from_rows(sandboxes, template_releases))
}

/// Where [`read_population`] runs its two reads. An [`Executor`] is spent by
/// one statement, so this hands out a fresh one per read: the pool again, or
/// a reborrow of the same transaction.
pub(in crate::routes::admin) trait PopulationExecutor: Send {
    fn reborrow(&mut self) -> impl Executor<'_>;
}

impl PopulationExecutor for &Db {
    fn reborrow(&mut self) -> impl Executor<'_> {
        &**self
    }
}

impl PopulationExecutor for &mut Tx<'_> {
    fn reborrow(&mut self) -> impl Executor<'_> {
        &mut **self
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
    pub(super) fn of<'a>(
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
    let policy = match policy_store::get(&state.pool).await {
        Ok(policy) => policy,
        Err(error) => return policy_read_error(error),
    };
    match read_population(&state.pool, state.sandbox_controller.boots_template_twins()).await {
        Ok(population) => Json(population_response(&policy, population)).into_response(),
        Err(err) => read_db_error(err),
    }
}
