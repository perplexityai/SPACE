use pplx_space_accounts_store::ApiSurface;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::ConsoleSignIn;
use pplx_space_accounts_store::{ApiKey, Organization, User};
use pplx_space_accounts_store::{api_keys, organizations, users};
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind};

pub struct ApiKeyAuthContext {
    pub api_key: ApiKey,
    pub org: Organization,
    /// The user the key acts as: its `created_by`, which must be a user of the
    /// key's org, or the org's oldest user when `created_by` is NULL (the
    /// recorded user was deleted, or the key predates recording one). `None`
    /// when `created_by` names a user outside the key's org, or the org has no
    /// users.
    pub actor: Option<User>,
}

/// bcrypt's work factor for stored passwords, in every build. Tests that only
/// need a user to exist seed it with [`hash_password_for_tests`] instead.
const PASSWORD_HASH_COST: u32 = 12;

pub fn hash_password(password: &str) -> Result<String, bcrypt::BcryptError> {
    bcrypt::hash(password, PASSWORD_HASH_COST)
}

/// A bcrypt hash of `password` at the minimum work factor, 4, for seeding
/// users in tests: a cost-12 hash takes 0.3-0.5 s on a loaded CI runner.
/// Production code never calls it. [`verify_password`] reads the cost from
/// the hash, so verifying one stays cheap.
#[cfg(any(test, feature = "test-support"))]
pub fn hash_password_for_tests(password: &str) -> String {
    bcrypt::hash(password, 4).expect("bcrypt hashes any password at cost 4")
}

pub fn verify_password(password: &str, hash: &str) -> Result<bool, bcrypt::BcryptError> {
    if hash == "!" {
        return Ok(false);
    }
    bcrypt::verify(password, hash)
}

/// Password logins that may verify a password at once in this process.
/// A cost-12 verification is hundreds of milliseconds of CPU, so it runs on
/// the blocking pool rather than an async worker, and this bound keeps a
/// flood of login attempts to at most half the cores. Further logins wait
/// for a slot before they open a database transaction, so waiting holds no
/// connection or row lock, and requests other than logins are not delayed.
static PASSWORD_VERIFICATIONS: std::sync::LazyLock<tokio::sync::Semaphore> =
    std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(password_verification_slots()));

fn password_verification_slots() -> usize {
    std::thread::available_parallelism().map_or(1, |cores| cores.get().div_ceil(2))
}

/// The password verifier could not run: its slot pool was closed or the
/// blocking task failed. Neither happens in normal operation.
#[derive(Debug, thiserror::Error)]
#[error("password verification could not run")]
pub struct VerifierUnavailable;

/// Wait for a password-verification slot. At most half the available cores,
/// rounded up, can verify passwords concurrently. Acquire a slot before
/// opening a database transaction, so waiting for one holds no connection or
/// row lock.
pub async fn password_verification_slot()
-> Result<tokio::sync::SemaphorePermit<'static>, VerifierUnavailable> {
    PASSWORD_VERIFICATIONS
        .acquire()
        .await
        .map_err(|_| VerifierUnavailable)
}

/// [`verify_password`] on the blocking pool, off the async workers. The slot
/// moves into the blocking task and is released only when the verification
/// ends, so a cancelled login cannot free it while bcrypt still runs.
pub async fn verify_password_blocking(
    password: String,
    hash: String,
    slot: tokio::sync::SemaphorePermit<'static>,
) -> Result<Result<bool, bcrypt::BcryptError>, VerifierUnavailable> {
    run_in_slot(slot, move || verify_password(&password, &hash)).await
}

/// Runs `work` on the blocking pool while it holds `slot`, releasing the slot
/// only when `work` returns.
async fn run_in_slot<T: Send + 'static>(
    slot: tokio::sync::SemaphorePermit<'static>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, VerifierUnavailable> {
    tokio::task::spawn_blocking(move || {
        let output = work();
        drop(slot);
        output
    })
    .await
    .map_err(|_| VerifierUnavailable)
}

/// Returns (raw_token, token_hash). Send raw_token to the client; store token_hash in the DB.
pub fn generate_session_token() -> (String, String) {
    let mut bytes = [0u8; 32];
    rand::fill(&mut bytes);
    let raw_token = hex::encode(bytes);
    let token_hash = hash_token(&raw_token);
    (raw_token, token_hash)
}

pub fn hash_token(raw_token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_token.as_bytes());
    hex::encode(hasher.finalize())
}

/// A user lookup failed: the database failed, or the user's organization row
/// is missing.
#[derive(Debug, thiserror::Error)]
pub enum AuthLookupError {
    #[error(transparent)]
    Db(#[from] DbError),
    /// Displays as the driver's missing-row error it replaced, so the log
    /// lines that print it are unchanged.
    #[error("no rows returned by a query that expected to return at least one row")]
    MissingOrganization,
}

impl AuthLookupError {
    /// Whether the database failure is lock contention, as
    /// [`DbError::is_lock_contention`] classifies it.
    pub fn is_lock_contention(&self) -> bool {
        match self {
            Self::Db(error) => error.is_lock_contention(),
            Self::MissingOrganization => false,
        }
    }

    /// Whether the database failure is a lock that was not available.
    pub fn is_lock_not_available(&self) -> bool {
        match self {
            Self::Db(error) => error.kind() == DbErrorKind::LockNotAvailable,
            Self::MissingOrganization => false,
        }
    }
}

/// Does not apply `ExternalConsoleSettings::allows_password_session`; with an
/// external console installed the caller must, as pplx-space-api's
/// `AppState::session_user` does.
pub async fn get_session_user(
    db: &Db,
    raw_token: &str,
) -> Result<Option<(User, Organization)>, AuthLookupError> {
    let token_hash = hash_token(raw_token);

    let row = users::user_by_session_token_hash(db, &token_hash).await?;

    let Some(user) = row else {
        return Ok(None);
    };
    if !user.password_login_configured() {
        return Ok(None);
    }

    let org = organizations::get_organization(db, user.org_id)
        .await?
        .ok_or(AuthLookupError::MissingOrganization)?;

    Ok(Some((user, org)))
}

/// Resolve the local SPACE user an external console identity maps to.
///
/// The email is matched exactly against `users.email`; nothing is created or
/// changed. Only users eligible for console sign-in qualify (see
/// [`ConsoleSignIn::external_console_sign_in_allowed`]). The user's own role and
/// organization authorize the request afterwards, exactly as for a password
/// session.
pub async fn get_external_console_user(
    db: &Db,
    email: &str,
) -> Result<Option<(User, Organization)>, AuthLookupError> {
    let row = users::user_by_email(db, email).await?;

    let Some(user) = row else {
        return Ok(None);
    };
    if !user.external_console_sign_in_allowed() {
        return Ok(None);
    }

    let org = organizations::get_organization(db, user.org_id)
        .await?
        .ok_or(AuthLookupError::MissingOrganization)?;

    Ok(Some((user, org)))
}

/// How stale `api_keys.last_used_at` may get before a use of the key records
/// a new time. A use within this window of the recorded one writes nothing,
/// so an active key costs at most one `UPDATE` per window, not one per
/// request.
pub(crate) const API_KEY_LAST_USED_GRANULARITY: std::time::Duration =
    std::time::Duration::from_secs(5 * 60);

/// Resolve a service credential for one surface.
///
/// The surface is part of the lookup rather than a check the caller applies
/// afterwards, so a credential issued for one surface cannot authenticate on
/// another even if a future caller forgets to ask. A key that exists but is
/// not scoped to `surface` is indistinguishable from no key at all, which is
/// the right answer for an auth boundary.
///
/// A successful lookup records the key's use; see [`record_api_key_use`].
pub async fn get_api_key_org(
    db: &Db,
    raw_api_key: &str,
    surface: ApiSurface,
) -> Result<Option<ApiKeyAuthContext>, DbError> {
    let key_hash = hash_token(raw_api_key);

    let Some(auth) = api_keys::api_key_auth_by_hash(db, &key_hash, surface).await? else {
        return Ok(None);
    };
    let context = ApiKeyAuthContext {
        api_key: auth.api_key,
        org: auth.org,
        actor: auth.actor,
    };
    record_api_key_use(db, &context.api_key).await;
    Ok(Some(context))
}

/// Advance the key's `last_used_at` when it is older than
/// [`API_KEY_LAST_USED_GRANULARITY`], best effort: a failure is logged and
/// never fails the request it is recording.
///
/// Only lookups through this API record a use. The ECW data-plane route
/// resolver checks a key's hash on its own and records nothing, so a key used
/// only for guest traffic keeps its last API use.
///
/// The value the lookup just read decides whether to write at all, so most
/// requests issue no statement. The `UPDATE` repeats the check against the
/// database clock and skips a row another request is already updating, so
/// concurrent uses of one key neither wait on each other nor write twice. It
/// also skips a key revoked since the lookup read it.
async fn record_api_key_use(db: &Db, api_key: &ApiKey) {
    let fresh = api_key.last_used_at.is_some_and(|last_used_at| {
        OffsetDateTime::now_utc() - last_used_at < API_KEY_LAST_USED_GRANULARITY
    });
    if fresh {
        return;
    }
    let result =
        api_keys::advance_api_key_last_used_at(db, api_key.id, API_KEY_LAST_USED_GRANULARITY).await;
    if let Err(error) = result {
        tracing::warn!(%error, api_key_id = %api_key.id, "failed to record api key use");
    }
}

#[cfg(test)]
#[path = "auth/surface_scope_tests.rs"]
mod surface_scope_tests;

#[cfg(test)]
#[path = "auth/api_key_use_tests.rs"]
mod api_key_use_tests;

#[cfg(test)]
#[path = "auth/password_verification_tests.rs"]
mod password_verification_tests;

#[cfg(test)]
#[path = "auth/password_hash_tests.rs"]
mod password_hash_tests;
