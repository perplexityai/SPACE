//! External console identity: settings validation, the CSRF rule, and the
//! three console gates exercised through the real routers against a real
//! database.

use std::sync::Arc;

use axum::{
    Router,
    body::Body,
    http::{HeaderMap, Method, Request, StatusCode},
};
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::{
    FederatedOrganization, NewSession, NewUser, UserRole, organizations, sessions, users,
};
use pplx_space_db_test_fixtures::{TestDb, pg_test_db};
use pplx_space_postgres_pool::{Db, Executor as _};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use super::{
    AuthenticateFuture, CONSOLE_REQUEST_HEADER, ConsoleAuthConfig, ExternalConsole,
    ExternalConsoleAssertion, ExternalConsoleAuthenticator, ExternalConsoleConfigError,
    ExternalConsoleIdentity, ExternalConsoleRejection, ExternalConsoleSettings,
    MAX_PASSWORD_SESSION_EMAILS, OriginRefusal, is_console_request,
};
use crate::routes::AppState;

const MANAGING_ORG_ID: &str = "00000000-0000-0000-0000-000000000001";
const CONSOLE_ORIGIN: &str = "https://console.example.test";
const ASSERTION_HEADER: &str = "x-test-assertion";

// ---------------------------------------------------------------------------
// Settings
// ---------------------------------------------------------------------------

fn var(value: &str) -> Result<String, std::env::VarError> {
    Ok(value.to_owned())
}

fn unset() -> Result<String, std::env::VarError> {
    Err(std::env::VarError::NotPresent)
}

#[test]
fn settings_require_at_least_one_trusted_origin() {
    for value in ["", " ", ",", " , "] {
        assert_eq!(
            ExternalConsoleSettings::from_vars(var(value), unset(), unset(), unset()),
            Err(ExternalConsoleConfigError::NoTrustedOrigins),
            "{value:?}"
        );
    }
    assert_eq!(
        ExternalConsoleSettings::from_vars(unset(), unset(), unset(), unset()),
        Err(ExternalConsoleConfigError::NoTrustedOrigins)
    );
}

#[test]
fn settings_accept_only_exact_origins() {
    for origin in [
        "https://console.example.test",
        "https://console.example.test:8443",
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "https://[::1]:3000",
    ] {
        let settings = ExternalConsoleSettings::new([origin]);
        assert!(
            settings.is_ok(),
            "{origin:?} should be accepted: {settings:?}"
        );
    }
    for origin in [
        "console.example.test",
        "https://",
        "https://console.example.test/",
        "https://console.example.test/path",
        "https://console.example.test?x=1",
        "https://console.example.test#x",
        "https://user@console.example.test",
        "https://Console.example.test",
        "https://console.example.test:",
        "https://console.example.test:port",
        "ftp://console.example.test",
        "null",
        "*",
    ] {
        assert_eq!(
            ExternalConsoleSettings::new([origin]),
            Err(ExternalConsoleConfigError::InvalidTrustedOrigin(
                origin.to_owned()
            )),
            "{origin:?} should be rejected"
        );
    }
}

#[test]
fn settings_parse_the_environment_contract() -> TestResult {
    let settings = ExternalConsoleSettings::from_vars(
        var(" https://a.example.test , https://b.example.test,https://a.example.test "),
        var("  Company SSO  "),
        var(" /sso/logout "),
        var(" smoke@local , ,robot@example.test,smoke@local "),
    )?;
    assert_eq!(
        settings.trusted_origins(),
        ["https://a.example.test", "https://b.example.test"]
    );
    assert_eq!(settings.provider_name(), "Company SSO");
    assert_eq!(settings.logout_url(), Some("/sso/logout"));
    assert_eq!(
        settings.password_session_emails(),
        ["robot@example.test", "smoke@local"]
    );
    assert!(settings.allows_password_session("smoke@local"));
    assert!(settings.allows_password_session("robot@example.test"));
    // Exact match only, as the login and the identity mapping compare.
    for email in [
        "Smoke@local",
        " smoke@local",
        "smoke@local.",
        "other@local",
        "",
    ] {
        assert!(!settings.allows_password_session(email), "{email:?}");
    }

    let defaults =
        ExternalConsoleSettings::from_vars(var(CONSOLE_ORIGIN), unset(), var(" "), unset())?;
    assert_eq!(defaults.provider_name(), "Single sign-on");
    assert_eq!(defaults.logout_url(), None);
    assert!(defaults.password_session_emails().is_empty());
    assert!(
        ExternalConsoleSettings::new([CONSOLE_ORIGIN])?
            .password_session_emails()
            .is_empty(),
        "no account keeps password sessions unless listed"
    );
    for value in ["", " ", " , ,"] {
        let settings =
            ExternalConsoleSettings::from_vars(var(CONSOLE_ORIGIN), unset(), unset(), var(value))?;
        assert!(settings.password_session_emails().is_empty(), "{value:?}");
    }
    Ok(())
}

#[test]
fn settings_refuse_password_session_entries_that_are_not_exact_emails() -> TestResult {
    let parse = |value: &str| {
        ExternalConsoleSettings::from_vars(var(CONSOLE_ORIGIN), unset(), unset(), var(value))
            .map(|settings| settings.password_session_emails().to_vec())
    };
    // A wildcard or a malformed entry must fail startup rather than list
    // more, or other, accounts than intended.
    for entry in [
        "*",
        "*@example.test",
        "smoke@*",
        "smoke?@local",
        "smoke",
        "@local",
        "smoke@",
        "smoke@local@local",
        "smoke @local",
        "smoke@local;robot@local",
        "smoke\t@local",
    ] {
        assert_eq!(
            parse(&format!("ok@local,{entry}")),
            Err(ExternalConsoleConfigError::InvalidPasswordSessionEmail(
                entry.trim().to_owned()
            )),
            "{entry:?}"
        );
    }
    let many = (0..=MAX_PASSWORD_SESSION_EMAILS)
        .map(|n| format!("robot-{n}@local"))
        .collect::<Vec<_>>();
    assert_eq!(
        parse(&many.join(",")),
        Err(ExternalConsoleConfigError::TooManyPasswordSessionEmails)
    );
    assert_eq!(
        parse(&many[1..].join(",")).map(|emails| emails.len()),
        Ok(MAX_PASSWORD_SESSION_EMAILS)
    );
    Ok(())
}

#[test]
fn settings_bound_the_origin_list() {
    let origins: Vec<String> = (0..17)
        .map(|index| format!("https://console{index}.example.test"))
        .collect();
    assert_eq!(
        ExternalConsoleSettings::new(&origins),
        Err(ExternalConsoleConfigError::TooManyTrustedOrigins)
    );
}

#[test]
fn settings_reject_unsafe_logout_urls_and_provider_names() -> TestResult {
    let base = ExternalConsoleSettings::new([CONSOLE_ORIGIN])?;
    for url in [
        "/logout",
        "/sso/logout",
        "https://idp.example.test/logout?return=1",
    ] {
        assert!(base.clone().with_logout_url(url).is_ok(), "{url:?}");
    }
    for url in [
        "",
        "logout",
        "//evil.example.test/logout",
        "/\\evil.example.test",
        "http://idp.example.test/logout",
        "javascript:alert(1)",
        "https://",
        "https://user@idp.example.test/logout",
        "/log out",
    ] {
        assert_eq!(
            base.clone().with_logout_url(url),
            Err(ExternalConsoleConfigError::InvalidLogoutUrl),
            "{url:?}"
        );
    }
    for name in ["", "   ", "line\nbreak", &"x".repeat(65)] {
        assert_eq!(
            base.clone().with_provider_name(name),
            Err(ExternalConsoleConfigError::InvalidProviderName),
            "{name:?}"
        );
    }
    Ok(())
}

#[test]
fn auth_config_serializes_as_the_console_contract() -> TestResult {
    assert_eq!(
        serde_json::to_value(ConsoleAuthConfig::Password)?,
        serde_json::json!({ "mode": "password" })
    );
    assert_eq!(
        serde_json::to_value(ConsoleAuthConfig::External {
            provider_name: "Company SSO".to_owned(),
            logout_url: Some("/logout".to_owned()),
        })?,
        serde_json::json!({
            "mode": "external",
            "provider_name": "Company SSO",
            "logout_url": "/logout",
        })
    );
    assert_eq!(
        serde_json::to_value(ConsoleAuthConfig::External {
            provider_name: "Company SSO".to_owned(),
            logout_url: None,
        })?,
        serde_json::json!({ "mode": "external", "provider_name": "Company SSO" })
    );
    Ok(())
}

#[test]
fn identity_debug_does_not_print_the_email() {
    let rendered = format!("{:?}", ExternalConsoleIdentity::new("person@example.test"));
    assert!(!rendered.contains("person@example.test"), "{rendered}");
}

// ---------------------------------------------------------------------------
// CSRF rule
// ---------------------------------------------------------------------------

fn console(settings: ExternalConsoleSettings) -> ExternalConsole {
    ExternalConsole::new(Arc::new(HeaderAuthenticator), settings)
}

fn headers(pairs: &[(&'static str, &str)]) -> TestResult<HeaderMap> {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.insert(*name, value.parse()?);
    }
    Ok(map)
}

#[test]
fn safe_methods_need_no_origin() -> TestResult {
    let console = console(ExternalConsoleSettings::new([CONSOLE_ORIGIN])?);
    for method in [Method::GET, Method::HEAD, Method::OPTIONS] {
        assert_eq!(
            console.check_request_origin(&method, &HeaderMap::new()),
            Ok(()),
            "{method}"
        );
    }
    Ok(())
}

#[test]
fn console_requests_carry_the_console_header_exactly_once() -> TestResult {
    assert!(is_console_request(&headers(&[(
        CONSOLE_REQUEST_HEADER,
        "1"
    )])?));
    assert!(!is_console_request(&HeaderMap::new()));
    for value in ["", "0", "true", "1 ", "yes"] {
        assert!(
            !is_console_request(&headers(&[(CONSOLE_REQUEST_HEADER, value)])?),
            "{value:?}"
        );
    }
    let mut twice = headers(&[(CONSOLE_REQUEST_HEADER, "1")])?;
    twice.append(CONSOLE_REQUEST_HEADER, "1".parse()?);
    assert!(!is_console_request(&twice));
    Ok(())
}

#[test]
fn state_changing_methods_need_a_trusted_origin() -> TestResult {
    let console = console(ExternalConsoleSettings::new([
        CONSOLE_ORIGIN,
        "http://localhost:3000",
    ])?);
    for method in [Method::POST, Method::PUT, Method::PATCH, Method::DELETE] {
        let accepted = headers(&[("origin", CONSOLE_ORIGIN), (CONSOLE_REQUEST_HEADER, "1")])?;
        assert_eq!(console.check_request_origin(&method, &accepted), Ok(()));
        let second = headers(&[
            ("origin", "http://localhost:3000"),
            (CONSOLE_REQUEST_HEADER, "1"),
        ])?;
        assert_eq!(console.check_request_origin(&method, &second), Ok(()));

        for (refused, why) in [
            (
                headers(&[(CONSOLE_REQUEST_HEADER, "1")])?,
                OriginRefusal::Missing,
            ),
            (
                headers(&[
                    ("origin", "https://evil.example.test"),
                    (CONSOLE_REQUEST_HEADER, "1"),
                ])?,
                OriginRefusal::Untrusted,
            ),
            (
                headers(&[("origin", "null"), (CONSOLE_REQUEST_HEADER, "1")])?,
                OriginRefusal::Untrusted,
            ),
            (
                headers(&[
                    ("origin", "https://console.example.test.evil.test"),
                    (CONSOLE_REQUEST_HEADER, "1"),
                ])?,
                OriginRefusal::Untrusted,
            ),
            (
                headers(&[
                    ("origin", "http://console.example.test"),
                    (CONSOLE_REQUEST_HEADER, "1"),
                ])?,
                OriginRefusal::Untrusted,
            ),
        ] {
            assert_eq!(
                console.check_request_origin(&method, &refused),
                Err(why),
                "{method} {refused:?}"
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Gates, through the real routers
// ---------------------------------------------------------------------------

/// Test authenticator: the `x-test-assertion` header stands in for a signed
/// assertion the real adapter would verify.
struct HeaderAuthenticator;

impl ExternalConsoleAuthenticator for HeaderAuthenticator {
    fn authenticate<'a>(&'a self, headers: &'a HeaderMap) -> AuthenticateFuture<'a> {
        Box::pin(async move {
            let Some(value) = headers.get(ASSERTION_HEADER) else {
                return ExternalConsoleAssertion::Absent;
            };
            match value.to_str().unwrap_or_default() {
                "invalid" => {
                    ExternalConsoleAssertion::Rejected(ExternalConsoleRejection::Unauthenticated)
                }
                "forbidden" => {
                    ExternalConsoleAssertion::Rejected(ExternalConsoleRejection::Forbidden)
                }
                "unavailable" => {
                    ExternalConsoleAssertion::Rejected(ExternalConsoleRejection::Unavailable)
                }
                other => match other.strip_prefix("email:") {
                    Some(email) => {
                        ExternalConsoleAssertion::Verified(ExternalConsoleIdentity::new(email))
                    }
                    None => ExternalConsoleAssertion::Rejected(
                        ExternalConsoleRejection::Unauthenticated,
                    ),
                },
            }
        })
    }
}

struct Seeded {
    admin_email: String,
    admin_id: UserId,
    admin_session: String,
    member_email: String,
    member_id: UserId,
    member_password: String,
    member_session: String,
    admin_password: String,
    locked_member_email: String,
    federated_email: String,
    disabled_service_email: String,
    native_key: String,
    ecw_key: String,
}

struct Fixture {
    password_state: AppState,
    external_state: AppState,
    /// External mode with password sessions for the member account only.
    mixed_state: AppState,
    seeded: Seeded,
    _db: TestDb,
}

impl Fixture {
    fn public(&self) -> Router {
        crate::routes::router(self.external_state.clone())
    }

    fn admin(&self) -> Router {
        crate::routes::dedicated_admin_router(self.external_state.clone())
    }

    fn shared(&self) -> Router {
        crate::routes::shared_host_router(self.external_state.clone())
    }

    fn password_public(&self) -> Router {
        crate::routes::router(self.password_state.clone())
    }

    fn password_admin(&self) -> Router {
        crate::routes::dedicated_admin_router(self.password_state.clone())
    }

    fn password_shared(&self) -> Router {
        crate::routes::shared_host_router(self.password_state.clone())
    }

    fn mixed_public(&self) -> Router {
        crate::routes::router(self.mixed_state.clone())
    }

    fn mixed_admin(&self) -> Router {
        crate::routes::dedicated_admin_router(self.mixed_state.clone())
    }

    fn mixed_shared(&self) -> Router {
        crate::routes::shared_host_router(self.mixed_state.clone())
    }

    /// External mode with password sessions for exactly `emails`, over the
    /// same database as the other states.
    fn listing(&self, emails: &[&str]) -> TestResult<AppState> {
        let mut state = self.password_state.clone();
        state.external_console = Some(console(
            external_settings()?.with_password_session_emails(emails)?,
        ));
        Ok(state)
    }
}

fn external_settings() -> TestResult<ExternalConsoleSettings> {
    Ok(ExternalConsoleSettings::new([CONSOLE_ORIGIN])?
        .with_provider_name("Company SSO")?
        .with_logout_url("/sso/logout")?)
}

async fn fixture() -> TestResult<Fixture> {
    let db = pg_test_db().await?;
    let pool = db.pool.clone();
    let suffix = Uuid::now_v7().simple().to_string();
    let org_id = Uuid::parse_str(MANAGING_ORG_ID)?;

    let admin_email = format!("admin-{suffix}@example.test");
    let admin_password = Uuid::now_v7().to_string();
    let admin_id = seed_local_user(
        &pool,
        &admin_email,
        Some(&admin_password),
        org_id,
        UserRole::OrganizationAdmin,
    )
    .await?;
    let admin_session = seed_session(&pool, admin_id).await?;

    let member_email = format!("member-{suffix}@example.test");
    let member_password = Uuid::now_v7().to_string();
    let member_id = seed_local_user(
        &pool,
        &member_email,
        Some(&member_password),
        org_id,
        UserRole::Member,
    )
    .await?;
    let member_session = seed_session(&pool, member_id).await?;

    let locked_member_email = format!("locked-{suffix}@example.test");
    seed_local_user(&pool, &locked_member_email, None, org_id, UserRole::Member).await?;

    let disabled_service_email = format!("service-{suffix}@example.test");
    seed_local_user_with_hash(
        &pool,
        &disabled_service_email,
        "disabled-service-account",
        org_id,
        UserRole::Member,
    )
    .await?;

    let federated_email = format!("federated-{suffix}@example.test");
    seed_federated_user(&pool, &federated_email, &suffix).await?;

    let native_key = format!("native-{suffix}");
    seed_key(&pool, &native_key, org_id, &["native"]).await?;
    let ecw_key = format!("ecw-{suffix}");
    seed_key(&pool, &ecw_key, org_id, &["ecw"]).await?;

    let password_state = AppState::from_pool(pool.clone()).await?;
    let mut external_state = password_state.clone();
    external_state.external_console = Some(console(external_settings()?));
    let mut mixed_state = password_state.clone();
    mixed_state.external_console = Some(console(
        external_settings()?.with_password_session_emails([member_email.as_str()])?,
    ));

    Ok(Fixture {
        password_state,
        external_state,
        mixed_state,
        seeded: Seeded {
            admin_email,
            admin_id,
            admin_session,
            member_email,
            member_id,
            member_password,
            member_session,
            admin_password,
            locked_member_email,
            federated_email,
            disabled_service_email,
            native_key,
            ecw_key,
        },
        _db: db,
    })
}

async fn seed_local_user(
    pool: &PgPool,
    email: &str,
    password: Option<&str>,
    org_id: Uuid,
    role: UserRole,
) -> TestResult<UserId> {
    let hash = match password {
        Some(password) => crate::auth::hash_password(password)?,
        None => "!".to_owned(),
    };
    seed_local_user_with_hash(pool, email, &hash, org_id, role).await
}

async fn seed_local_user_with_hash(
    pool: &PgPool,
    email: &str,
    password_hash: &str,
    org_id: Uuid,
    role: UserRole,
) -> TestResult<UserId> {
    let user = users::create_user(
        pool,
        NewUser {
            id: UserId::new(),
            email: email.to_owned(),
            password_hash: password_hash.to_owned(),
            display_name: "Console User".to_owned(),
            org_id: OrgId::from_uuid(org_id),
            role,
        },
    )
    .await?;
    Ok(user.id)
}

async fn seed_federated_user(pool: &PgPool, email: &str, suffix: &str) -> TestResult {
    let org_id = organizations::upsert_federated_organization(
        pool,
        FederatedOrganization {
            proposed_id: OrgId::new(),
            name: &format!("Federated {suffix}"),
            slug: &format!("federated-{suffix}"),
            upstream_issuer: "https://issuer.example.test",
            upstream_org_id: &format!("org-{suffix}"),
        },
    )
    .await?;
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role,
                            owner_source, upstream_issuer, upstream_subject_id)
         VALUES ($1, $2, '!', 'Federated User', $3, 'organization_admin',
                 'federated_identity', 'https://issuer.example.test', $4)"
    ))
    .bind(UserId::new())
    .bind(email)
    .bind(org_id)
    .bind(format!("subject-{suffix}"))
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_session(pool: &PgPool, user_id: UserId) -> TestResult<String> {
    let token = format!("session-{}", Uuid::now_v7().simple());
    sessions::create_session(
        pool,
        NewSession {
            id: Uuid::now_v7(),
            user_id,
            token_hash: &crate::auth::hash_token(&token),
            ttl_seconds: 3600,
        },
    )
    .await?;
    Ok(token)
}

async fn seed_key(pool: &PgPool, raw_key: &str, org_id: Uuid, surfaces: &[&str]) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO api_keys (id, org_id, name, key_hash, allowed_surfaces)
         VALUES ($1, $2, $3, $4, $5)"
    ))
    .bind(Uuid::now_v7())
    .bind(org_id)
    .bind(raw_key)
    .bind(crate::auth::hash_token(raw_key))
    .bind(surfaces)
    .execute(pool)
    .await?;
    Ok(())
}

async fn session_exists(pool: &Db, token: &str) -> TestResult<bool> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE token_hash = $1)"
    ))
    .bind(crate::auth::hash_token(token))
    .fetch_one(pool.into_sqlx())
    .await?)
}

async fn session_count(pool: &Db, user_id: UserId) -> TestResult<i64> {
    Ok(
        sqlx::query_scalar::<_, i64>(sql!("SELECT COUNT(*) FROM sessions WHERE user_id = $1"))
            .bind(user_id)
            .fetch_one(pool.into_sqlx())
            .await?,
    )
}

/// One request: method, path, and headers.
struct Call<'a> {
    method: Method,
    uri: &'a str,
    headers: Vec<(&'static str, String)>,
    body: Option<serde_json::Value>,
    console: bool,
}

impl<'a> Call<'a> {
    fn get(uri: &'a str) -> Self {
        Self {
            method: Method::GET,
            uri,
            headers: Vec::new(),
            body: None,
            console: false,
        }
    }

    fn new(method: Method, uri: &'a str) -> Self {
        Self {
            method,
            uri,
            headers: Vec::new(),
            body: None,
            console: false,
        }
    }

    /// A console request: carries the console request header.
    fn console(mut self) -> Self {
        self.console = true;
        self
    }

    /// A console request carrying `value` as its assertion.
    fn assertion(self, value: impl Into<String>) -> Self {
        self.console().machine_assertion(value)
    }

    /// An assertion a proxy attached to a request that is not a console
    /// request.
    fn machine_assertion(mut self, value: impl Into<String>) -> Self {
        self.headers.push((ASSERTION_HEADER, value.into()));
        self
    }

    fn signed_in_as(self, email: &str) -> Self {
        self.assertion(format!("email:{email}"))
    }

    fn bearer(mut self, token: &str) -> Self {
        self.headers
            .push(("authorization", format!("Bearer {token}")));
        self
    }

    fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }

    /// The Origin the console sends on a state-changing request.
    fn console_origin(self) -> Self {
        self.console().header("origin", CONSOLE_ORIGIN)
    }

    fn json(mut self, body: serde_json::Value) -> Self {
        self.body = Some(body);
        self
    }

    async fn send(self, app: Router) -> TestResult<(StatusCode, serde_json::Value)> {
        let mut builder = Request::builder().method(self.method).uri(self.uri);
        if self.console {
            builder = builder.header(CONSOLE_REQUEST_HEADER, "1");
        }
        for (name, value) in &self.headers {
            builder = builder.header(*name, value);
        }
        let body = match self.body {
            Some(body) => {
                builder = builder.header("content-type", "application/json");
                Body::from(serde_json::to_vec(&body)?)
            }
            None => Body::empty(),
        };
        let response = app.oneshot(builder.body(body)?).await?;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20).await?;
        let json = if bytes.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap_or_else(|_| {
                serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned())
            })
        };
        Ok((status, json))
    }
}

fn user_id_of(body: &serde_json::Value) -> Option<String> {
    body.get("user")?.get("id")?.as_str().map(str::to_owned)
}

#[tokio::test]
async fn auth_config_reports_the_mode_on_both_surfaces() -> TestResult {
    let fixture = fixture().await?;
    for app in [fixture.public(), fixture.admin(), fixture.shared()] {
        let (status, body) = Call::get("/auth/v1/config").send(app).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            serde_json::json!({
                "mode": "external",
                "provider_name": "Company SSO",
                "logout_url": "/sso/logout",
            })
        );
    }
    for app in [
        fixture.password_public(),
        fixture.password_admin(),
        fixture.password_shared(),
    ] {
        let (status, body) = Call::get("/auth/v1/config").send(app).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, serde_json::json!({ "mode": "password" }));
    }
    Ok(())
}

#[tokio::test]
async fn an_allowed_member_reaches_the_console_without_a_password() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    for app in [fixture.public(), fixture.admin(), fixture.shared()] {
        let (status, body) = Call::get("/auth/v1/me")
            .signed_in_as(&seeded.member_email)
            .send(app.clone())
            .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(user_id_of(&body), Some(seeded.member_id.to_string()));
        assert_eq!(body["user"]["role"], "member");

        let (status, body) = Call::get("/auth/v1/cluster")
            .signed_in_as(&seeded.member_email)
            .send(app)
            .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    for uri in ["/v1/sandboxes", "/api/v1/sandboxes"] {
        let (status, body) = Call::get(uri)
            .signed_in_as(&seeded.member_email)
            .send(fixture.public())
            .await?;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
    }
    let (status, body) = Call::get("/api/v1/sandboxes")
        .signed_in_as(&seeded.member_email)
        .send(fixture.shared())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(())
}

#[tokio::test]
async fn a_member_keeps_member_permissions_and_cannot_use_admin_operations() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    for (app, uri) in [
        (fixture.admin(), "/admin/api/v1/orgs"),
        (fixture.shared(), "/admin/api/v1/orgs"),
    ] {
        let (status, body) = Call::get(uri)
            .signed_in_as(&seeded.member_email)
            .send(app.clone())
            .await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "member {uri}: {body}");

        let (status, body) = Call::new(Method::POST, uri)
            .signed_in_as(&seeded.member_email)
            .console_origin()
            .json(serde_json::json!({ "name": "nope", "slug": "nope" }))
            .send(app.clone())
            .await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "member POST {uri}: {body}");

        let (status, body) = Call::get(uri)
            .signed_in_as(&seeded.admin_email)
            .send(app)
            .await?;
        assert_eq!(status, StatusCode::OK, "admin {uri}: {body}");
    }

    let (status, body) = Call::get("/auth/v1/me")
        .signed_in_as(&seeded.admin_email)
        .send(fixture.admin())
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(user_id_of(&body), Some(seeded.admin_id.to_string()));
    assert_eq!(body["user"]["role"], "organization_admin");
    Ok(())
}

#[tokio::test]
async fn admin_writes_through_external_sign_in_are_audited_and_csrf_protected() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;
    let slug = format!("console-{}", Uuid::now_v7().simple());
    let body = serde_json::json!({ "name": "Console Org", "slug": slug });

    for (call, expected) in [
        (
            Call::new(Method::POST, "/admin/api/v1/orgs")
                .signed_in_as(&seeded.admin_email)
                .json(body.clone()),
            StatusCode::FORBIDDEN,
        ),
        (
            Call::new(Method::POST, "/admin/api/v1/orgs")
                .signed_in_as(&seeded.admin_email)
                .header("origin", "https://evil.example.test")
                .json(body.clone()),
            StatusCode::FORBIDDEN,
        ),
        // A cross-site form cannot add the console request header, and without
        // it the assertion is not consulted at all.
        (
            Call::new(Method::POST, "/admin/api/v1/orgs")
                .machine_assertion(format!("email:{}", seeded.admin_email))
                .header("origin", CONSOLE_ORIGIN)
                .json(body.clone()),
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let (status, response) = call.send(fixture.admin()).await?;
        assert_eq!(status, expected, "{response}");
    }

    let (status, response) = Call::new(Method::POST, "/admin/api/v1/orgs")
        .signed_in_as(&seeded.admin_email)
        .console_origin()
        .json(body)
        .send(fixture.admin())
        .await?;
    assert!(status.is_success(), "{status}: {response}");

    // Only the admitted write is audited, attributed to the SPACE user the
    // identity mapped to; the refused attempts never reached the handler.
    let audited: Vec<(String, String, i32)> =
        pplx_space_admin_audit_store::list_newest(&fixture.external_state.pool, i64::MAX)
            .await?
            .into_iter()
            .filter(|event| event.actor_user_id == seeded.admin_id)
            .map(|event| (event.method, event.path, event.status_code))
            .collect();
    assert_eq!(audited.len(), 1, "{audited:?}");
    assert_eq!(audited[0].0, "POST");
    assert!(audited[0].1.ends_with("/orgs"), "{audited:?}");
    assert_eq!(i32::from(status.as_u16()), audited[0].2);
    Ok(())
}

#[tokio::test]
async fn unknown_and_ineligible_identities_are_refused() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;
    let unknown = "nobody@example.test".to_owned();
    let differently_cased = seeded.member_email.to_uppercase();

    for email in [
        &unknown,
        &differently_cased,
        &seeded.federated_email,
        &seeded.disabled_service_email,
    ] {
        for (app, uri) in [
            (fixture.public(), "/auth/v1/me"),
            (fixture.public(), "/api/v1/sandboxes"),
            (fixture.admin(), "/auth/v1/me"),
            (fixture.admin(), "/admin/api/v1/orgs"),
        ] {
            let (status, body) = Call::get(uri).signed_in_as(email).send(app).await?;
            assert_eq!(status, StatusCode::FORBIDDEN, "{email} {uri}: {body}");
        }
    }

    // A local user without a password is still a SPACE user: the external
    // sign-in replaces the password, and its member role still applies.
    let (status, body) = Call::get("/auth/v1/me")
        .signed_in_as(&seeded.locked_member_email)
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["user"]["role"], "member");
    Ok(())
}

#[tokio::test]
async fn refused_assertions_never_fall_back_to_another_credential() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    for (assertion, expected) in [
        ("invalid", StatusCode::UNAUTHORIZED),
        ("not-a-known-shape", StatusCode::UNAUTHORIZED),
        ("forbidden", StatusCode::FORBIDDEN),
        ("unavailable", StatusCode::SERVICE_UNAVAILABLE),
    ] {
        for (app, uri, credential) in [
            (fixture.public(), "/auth/v1/me", &seeded.member_session),
            (
                fixture.public(),
                "/api/v1/sandboxes",
                &seeded.member_session,
            ),
            (fixture.public(), "/api/v1/sandboxes", &seeded.native_key),
            (fixture.admin(), "/auth/v1/me", &seeded.admin_session),
            (fixture.admin(), "/admin/api/v1/orgs", &seeded.admin_session),
        ] {
            let (status, body) = Call::get(uri)
                .assertion(assertion)
                .bearer(credential)
                .send(app)
                .await?;
            assert_eq!(status, expected, "{assertion} {uri}: {body}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn password_sessions_cannot_bypass_external_mode() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    for (app, uri, token) in [
        (fixture.public(), "/auth/v1/me", &seeded.member_session),
        (fixture.public(), "/auth/v1/cluster", &seeded.member_session),
        (
            fixture.public(),
            "/api/v1/sandboxes",
            &seeded.member_session,
        ),
        (
            fixture.shared(),
            "/api/v1/sandboxes",
            &seeded.member_session,
        ),
        (fixture.admin(), "/auth/v1/me", &seeded.admin_session),
        (fixture.admin(), "/admin/api/v1/orgs", &seeded.admin_session),
        (
            fixture.shared(),
            "/admin/api/v1/orgs",
            &seeded.admin_session,
        ),
    ] {
        let (status, body) = Call::get(uri).bearer(token).send(app).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
    }

    // The same sessions still work once the mode is off.
    let (status, _) = Call::get("/auth/v1/me")
        .bearer(&seeded.member_session)
        .send(fixture.password_public())
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = Call::get("/admin/api/v1/orgs")
        .bearer(&seeded.admin_session)
        .send(fixture.password_admin())
        .await?;
    assert_eq!(status, StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn password_login_is_disabled_and_logout_revokes_nothing() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    let (status, body) = Call::new(Method::POST, "/auth/v1/sessions")
        .json(serde_json::json!({
            "email": seeded.member_email,
            "password": seeded.member_password,
        }))
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body.get("token").is_none(), "{body}");

    // Logout is a state-changing request, so it needs the console context.
    let (status, body) = Call::new(Method::DELETE, "/auth/v1/session")
        .signed_in_as(&seeded.member_email)
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let (status, _) = Call::new(Method::DELETE, "/auth/v1/session")
        .signed_in_as(&seeded.member_email)
        .console_origin()
        .bearer(&seeded.member_session)
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(
        session_exists(&fixture.external_state.pool, &seeded.member_session).await?,
        "external logout must not act on a credential it did not authenticate with"
    );

    let (status, _) = Call::new(Method::DELETE, "/auth/v1/session")
        .bearer(&seeded.member_session)
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Password mode keeps the original contract.
    let (status, body) = Call::new(Method::POST, "/auth/v1/sessions")
        .json(serde_json::json!({
            "email": seeded.member_email,
            "password": seeded.member_password,
        }))
        .send(fixture.password_public())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.get("token").and_then(|token| token.as_str()).is_some());
    let (status, _) = Call::new(Method::DELETE, "/auth/v1/session")
        .bearer(&seeded.member_session)
        .send(fixture.password_public())
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(!session_exists(&fixture.password_state.pool, &seeded.member_session).await?);
    Ok(())
}

#[tokio::test]
async fn native_state_changing_requests_require_the_console_context() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;
    let create = serde_json::json!({});

    for (call, expected) in [
        (
            Call::new(Method::POST, "/api/v1/sandboxes")
                .signed_in_as(&seeded.member_email)
                .json(create.clone()),
            StatusCode::FORBIDDEN,
        ),
        (
            Call::new(Method::POST, "/api/v1/sandboxes")
                .signed_in_as(&seeded.member_email)
                .header("origin", "https://evil.example.test")
                .json(create.clone()),
            StatusCode::FORBIDDEN,
        ),
        (
            Call::new(Method::POST, "/api/v1/sandboxes")
                .machine_assertion(format!("email:{}", seeded.member_email))
                .header("origin", CONSOLE_ORIGIN)
                .json(create.clone()),
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let (status, body) = call.send(fixture.public()).await?;
        assert_eq!(status, expected, "{body}");
    }

    // With the console context the gate admits the request and the handler
    // decides; whatever it answers, it is not an authentication refusal.
    let (status, body) = Call::new(Method::POST, "/api/v1/sandboxes")
        .signed_in_as(&seeded.member_email)
        .console_origin()
        .json(create)
        .send(fixture.public())
        .await?;
    assert!(
        status != StatusCode::UNAUTHORIZED && status != StatusCode::FORBIDDEN,
        "{status}: {body}"
    );
    Ok(())
}

#[tokio::test]
async fn console_sign_in_is_a_single_credential_and_cannot_assert_an_owner() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    let (status, body) = Call::get("/api/v1/sandboxes")
        .signed_in_as(&seeded.member_email)
        .bearer(&seeded.native_key)
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    let (status, body) = Call::get("/api/v1/sandboxes")
        .signed_in_as(&seeded.member_email)
        .header(
            crate::federated_identity::FEDERATED_ORG_ID_HEADER,
            "upstream-org",
        )
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    Ok(())
}

#[tokio::test]
async fn machine_credentials_keep_working_in_external_mode() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    for app in [fixture.public(), fixture.password_public()] {
        let (status, body) = Call::get("/api/v1/sandboxes")
            .bearer(&seeded.native_key)
            .send(app)
            .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    for app in [fixture.shared(), fixture.password_shared()] {
        let (status, body) = Call::get("/e2b/api/sandboxes")
            .header("x-api-key", seeded.ecw_key.clone())
            .send(app)
            .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    // An ECW request never consults the console authenticator, even when a
    // proxy attached an assertion to it.
    let (status, body) = Call::get("/e2b/api/sandboxes")
        .machine_assertion("invalid")
        .header("x-api-key", seeded.ecw_key.clone())
        .send(fixture.shared())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Neither does a native machine request that reached SPACE through the
    // same identity-aware proxy: whatever assertion the proxy attached, the
    // service credential alone decides, as it would without the proxy.
    for assertion in ["invalid", "forbidden", "unavailable"] {
        let (status, body) = Call::get("/api/v1/sandboxes")
            .machine_assertion(assertion)
            .bearer(&seeded.native_key)
            .send(fixture.public())
            .await?;
        assert_eq!(status, StatusCode::OK, "{assertion}: {body}");
    }
    // ...and such a request still cannot use a password session.
    let (status, body) = Call::get("/api/v1/sandboxes")
        .machine_assertion(format!("email:{}", seeded.member_email))
        .bearer(&seeded.member_session)
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    Ok(())
}

#[tokio::test]
async fn an_empty_list_allows_no_password_session() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;
    // Failure messages name each case by its label. Passwords are looked up
    // apart from the cases, so no message is built from a value holding one.
    let cases = [
        ("admin", seeded.admin_email.as_str()),
        ("member", seeded.member_email.as_str()),
        ("unknown", "nobody@example.test"),
    ];
    let password_for = |label: &str| match label {
        "admin" => seeded.admin_password.as_str(),
        "member" => seeded.member_password.as_str(),
        _ => "any-password",
    };

    // Every way a deployment can end up with no listed account: the variable
    // unset, empty, or only separators, and the builder given nothing. None
    // may mean "every account".
    let mut states = Vec::new();
    for value in [None, Some(""), Some(" "), Some(" , ,")] {
        let settings = ExternalConsoleSettings::from_vars(
            var(CONSOLE_ORIGIN),
            unset(),
            unset(),
            value.map_or_else(unset, var),
        )?;
        assert!(settings.password_session_emails().is_empty(), "{value:?}");
        for (label, email) in cases {
            assert!(
                !settings.allows_password_session(email),
                "{value:?}: {label}"
            );
        }
        for probe in ["", "*", "@", ","] {
            assert!(
                !settings.allows_password_session(probe),
                "{value:?}: {probe:?}"
            );
        }
        let mut state = fixture.password_state.clone();
        state.external_console = Some(console(settings));
        states.push(state);
    }
    states.push(fixture.listing(&[])?);
    states.push(fixture.listing(&["", " "])?);

    for state in states {
        assert!(!state.password_sessions_possible());
        let routers = [
            crate::routes::router(state.clone()),
            crate::routes::dedicated_admin_router(state.clone()),
            crate::routes::shared_host_router(state.clone()),
        ];
        // Login is refused for every account, right password or not.
        for app in &routers {
            for (label, email) in cases {
                let password = password_for(label);
                let (status, body) = Call::new(Method::POST, "/auth/v1/sessions")
                    .json(serde_json::json!({ "email": email, "password": password }))
                    .send(app.clone())
                    .await?;
                assert_eq!(status, StatusCode::FORBIDDEN, "{label}: {body}");
                assert!(body.get("token").is_none(), "{body}");
            }
        }
        // Existing sessions of every account authenticate nothing.
        for (app, uri) in [
            (&routers[0], "/auth/v1/me"),
            (&routers[0], "/auth/v1/cluster"),
            (&routers[0], "/api/v1/sandboxes"),
            (&routers[1], "/auth/v1/me"),
            (&routers[1], "/admin/api/v1/orgs"),
            (&routers[2], "/api/v1/sandboxes"),
            (&routers[2], "/admin/api/v1/orgs"),
        ] {
            for token in [&seeded.admin_session, &seeded.member_session] {
                let (status, body) = Call::get(uri).bearer(token).send(app.clone()).await?;
                assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
            }
        }
        // Logout with a session revokes nothing.
        let (status, _) = Call::new(Method::DELETE, "/auth/v1/session")
            .bearer(&seeded.admin_session)
            .send(routers[0].clone())
            .await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(
        session_count(&fixture.password_state.pool, seeded.admin_id).await?,
        1
    );
    assert_eq!(
        session_count(&fixture.password_state.pool, seeded.member_id).await?,
        1
    );
    assert!(session_exists(&fixture.password_state.pool, &seeded.admin_session).await?);
    Ok(())
}

#[tokio::test]
async fn listed_password_sessions_work_beside_external_sign_in() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;
    let both = fixture.listing(&[&seeded.member_email, &seeded.admin_email])?;

    // The console still chooses the external flow.
    for app in [
        fixture.mixed_public(),
        fixture.mixed_admin(),
        fixture.mixed_shared(),
    ] {
        let (status, body) = Call::get("/auth/v1/config").send(app).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["mode"], "external", "{body}");
    }

    let (status, body) = Call::new(Method::POST, "/auth/v1/sessions")
        .json(serde_json::json!({
            "email": seeded.member_email,
            "password": seeded.member_password,
        }))
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let issued = body["token"]
        .as_str()
        .ok_or("login returned no token")?
        .to_owned();

    for (app, uri, token, expected) in [
        (
            fixture.mixed_public(),
            "/auth/v1/me",
            &issued,
            StatusCode::OK,
        ),
        (
            fixture.mixed_public(),
            "/auth/v1/cluster",
            &issued,
            StatusCode::OK,
        ),
        (
            fixture.mixed_public(),
            "/api/v1/sandboxes",
            &issued,
            StatusCode::OK,
        ),
        (
            fixture.mixed_shared(),
            "/api/v1/sandboxes",
            &issued,
            StatusCode::OK,
        ),
        // A listed administrator's session reaches the admin API.
        (
            crate::routes::dedicated_admin_router(both.clone()),
            "/auth/v1/me",
            &seeded.admin_session,
            StatusCode::OK,
        ),
        (
            crate::routes::dedicated_admin_router(both.clone()),
            "/admin/api/v1/orgs",
            &seeded.admin_session,
            StatusCode::OK,
        ),
        (
            crate::routes::shared_host_router(both.clone()),
            "/admin/api/v1/orgs",
            &seeded.admin_session,
            StatusCode::OK,
        ),
        // The session's own role still authorizes the request.
        (
            fixture.mixed_admin(),
            "/admin/api/v1/orgs",
            &issued,
            StatusCode::FORBIDDEN,
        ),
        (
            fixture.mixed_public(),
            "/auth/v1/me",
            &"not-a-session".to_owned(),
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let (status, body) = Call::get(uri).bearer(token).send(app).await?;
        assert_eq!(status, expected, "{uri}: {body}");
    }
    let (status, body) = Call::get("/auth/v1/me")
        .bearer(&issued)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(user_id_of(&body), Some(seeded.member_id.to_string()));

    // The authenticator is not consulted for a request without the console
    // header, so a listed account's session works whatever a proxy attached:
    // the provider's policy does not apply to listed accounts.
    for assertion in ["forbidden", "invalid", "unavailable"] {
        let (status, body) = Call::get("/auth/v1/me")
            .machine_assertion(assertion)
            .bearer(&issued)
            .send(fixture.mixed_public())
            .await?;
        assert_eq!(status, StatusCode::OK, "{assertion}: {body}");
    }

    // Machine credentials are unaffected.
    let (status, body) = Call::get("/api/v1/sandboxes")
        .bearer(&seeded.native_key)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = Call::get("/e2b/api/sandboxes")
        .header("x-api-key", seeded.ecw_key.clone())
        .send(fixture.mixed_shared())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");

    // A session issued while allowed stops authenticating once it is not.
    let (status, body) = Call::get("/auth/v1/me")
        .bearer(&issued)
        .send(fixture.public())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    // Logout without the console header revokes the session it used.
    let (status, body) = Call::new(Method::DELETE, "/auth/v1/session")
        .bearer(&issued)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert!(!session_exists(&fixture.mixed_state.pool, &issued).await?);
    let (status, _) = Call::get("/auth/v1/me")
        .bearer(&issued)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test]
async fn unlisted_accounts_get_no_password_sessions() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    // An unlisted account is refused before its password is checked, the
    // same way whether the password is right, wrong, or the account does
    // not exist, and with or without an assertion beside it.
    let mut refusals = Vec::new();
    // Failure messages name each case by its label. Passwords are looked up
    // apart from the cases, so no message is built from a value holding one.
    let password_for = |label: &str| match label {
        "admin, right password" => seeded.admin_password.as_str(),
        _ => "wrong-password",
    };
    for (label, email) in [
        ("admin, right password", seeded.admin_email.as_str()),
        ("admin, wrong password", seeded.admin_email.as_str()),
        ("unknown", "nobody@example.test"),
    ] {
        let password = password_for(label);
        for assertion in [None, Some("forbidden")] {
            for app in [
                fixture.mixed_public(),
                fixture.mixed_admin(),
                fixture.mixed_shared(),
            ] {
                let mut call = Call::new(Method::POST, "/auth/v1/sessions");
                if let Some(assertion) = assertion {
                    call = call.machine_assertion(assertion);
                }
                let (status, body) = call
                    .json(serde_json::json!({ "email": email, "password": password }))
                    .send(app)
                    .await?;
                assert_eq!(status, StatusCode::FORBIDDEN, "{label}: {body}");
                assert!(body.get("token").is_none(), "{body}");
                refusals.push(body);
            }
        }
    }
    assert!(
        refusals.windows(2).all(|pair| pair[0] == pair[1]),
        "{refusals:?}"
    );
    assert_eq!(
        session_count(&fixture.mixed_state.pool, seeded.admin_id).await?,
        1
    );

    // A listed account still needs its own password.
    let (status, body) = Call::new(Method::POST, "/auth/v1/sessions")
        .json(serde_json::json!({
            "email": seeded.member_email,
            "password": seeded.admin_password,
        }))
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    // An unlisted account's existing session authenticates nothing, with
    // or without an assertion a proxy attached.
    for assertion in [None, Some("forbidden")] {
        for (app, uri) in [
            (fixture.mixed_public(), "/auth/v1/me"),
            (fixture.mixed_public(), "/auth/v1/cluster"),
            (fixture.mixed_public(), "/api/v1/sandboxes"),
            (fixture.mixed_shared(), "/api/v1/sandboxes"),
            (fixture.mixed_admin(), "/auth/v1/me"),
            (fixture.mixed_admin(), "/admin/api/v1/orgs"),
            (fixture.mixed_shared(), "/admin/api/v1/orgs"),
        ] {
            let mut call = Call::get(uri);
            if let Some(assertion) = assertion {
                call = call.machine_assertion(assertion);
            }
            let (status, body) = call.bearer(&seeded.admin_session).send(app).await?;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
        }
    }
    // Logout with it revokes nothing.
    let (status, _) = Call::new(Method::DELETE, "/auth/v1/session")
        .bearer(&seeded.admin_session)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(session_exists(&fixture.mixed_state.pool, &seeded.admin_session).await?);
    Ok(())
}

#[tokio::test]
async fn the_list_is_checked_on_every_request() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    let (status, body) = Call::new(Method::POST, "/auth/v1/sessions")
        .json(serde_json::json!({
            "email": seeded.member_email,
            "password": seeded.member_password,
        }))
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let issued = body["token"]
        .as_str()
        .ok_or("login returned no token")?
        .to_owned();

    // Removing the account from the list ends its sessions at once.
    let without_member = fixture.listing(&[&seeded.admin_email])?;
    for token in [&issued, &seeded.member_session] {
        for app in [
            crate::routes::router(without_member.clone()),
            crate::routes::dedicated_admin_router(without_member.clone()),
            crate::routes::shared_host_router(without_member.clone()),
        ] {
            let (status, body) = Call::get("/auth/v1/me").bearer(token).send(app).await?;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        }
    }
    let (status, body) = Call::get("/auth/v1/me")
        .bearer(&seeded.admin_session)
        .send(crate::routes::router(without_member))
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Listing it again revives its unexpired sessions: the documented
    // reason to set a listed account's password when listing it.
    let (status, body) = Call::get("/auth/v1/me")
        .bearer(&issued)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(())
}

#[tokio::test]
async fn listed_password_sessions_leave_console_requests_assertion_only() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    // The console header without an assertion is refused even with a valid
    // session beside it.
    for (app, uri, token) in [
        (
            fixture.mixed_public(),
            "/auth/v1/me",
            &seeded.member_session,
        ),
        (
            fixture.mixed_public(),
            "/api/v1/sandboxes",
            &seeded.member_session,
        ),
        (fixture.mixed_admin(), "/auth/v1/me", &seeded.admin_session),
        (
            fixture.mixed_admin(),
            "/admin/api/v1/orgs",
            &seeded.admin_session,
        ),
    ] {
        let (status, body) = Call::get(uri).console().bearer(token).send(app).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
    }

    // A refused assertion is final.
    for (assertion, expected) in [
        ("invalid", StatusCode::UNAUTHORIZED),
        ("forbidden", StatusCode::FORBIDDEN),
        ("unavailable", StatusCode::SERVICE_UNAVAILABLE),
    ] {
        for (app, uri, token) in [
            (
                fixture.mixed_public(),
                "/auth/v1/me",
                &seeded.member_session,
            ),
            (
                fixture.mixed_public(),
                "/api/v1/sandboxes",
                &seeded.member_session,
            ),
            (
                fixture.mixed_public(),
                "/api/v1/sandboxes",
                &seeded.native_key,
            ),
            (
                fixture.mixed_admin(),
                "/admin/api/v1/orgs",
                &seeded.admin_session,
            ),
        ] {
            let (status, body) = Call::get(uri)
                .assertion(assertion)
                .bearer(token)
                .send(app)
                .await?;
            assert_eq!(status, expected, "{assertion} {uri}: {body}");
        }
    }

    // An admitted assertion is still the identity: a member's session cannot
    // lift a member to admin, and the native API refuses the combination.
    let (status, body) = Call::get("/admin/api/v1/orgs")
        .signed_in_as(&seeded.member_email)
        .bearer(&seeded.admin_session)
        .send(fixture.mixed_admin())
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = Call::get("/api/v1/sandboxes")
        .signed_in_as(&seeded.member_email)
        .bearer(&seeded.member_session)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    // A console request never obtains a password session, with or without
    // an assertion.
    for call in [
        Call::new(Method::POST, "/auth/v1/sessions").console(),
        Call::new(Method::POST, "/auth/v1/sessions")
            .signed_in_as(&seeded.member_email)
            .console_origin(),
    ] {
        let (status, body) = call
            .json(serde_json::json!({
                "email": seeded.member_email,
                "password": seeded.member_password,
            }))
            .send(fixture.mixed_public())
            .await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.get("token").is_none(), "{body}");
    }

    // A console logout still revokes nothing.
    let (status, _) = Call::new(Method::DELETE, "/auth/v1/session")
        .signed_in_as(&seeded.member_email)
        .console_origin()
        .bearer(&seeded.member_session)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(session_exists(&fixture.mixed_state.pool, &seeded.member_session).await?);

    // The CSRF rule still covers console writes.
    let (status, body) = Call::new(Method::DELETE, "/auth/v1/session")
        .signed_in_as(&seeded.member_email)
        .send(fixture.mixed_public())
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    Ok(())
}

#[tokio::test]
async fn console_requests_without_an_assertion_are_refused() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    for (app, uri) in [
        (fixture.public(), "/auth/v1/me"),
        (fixture.public(), "/api/v1/sandboxes"),
        (fixture.shared(), "/api/v1/sandboxes"),
        (fixture.admin(), "/auth/v1/me"),
        (fixture.admin(), "/admin/api/v1/orgs"),
    ] {
        let (status, body) = Call::get(uri).console().send(app.clone()).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
        // A console request is decided by its assertion, so a service
        // credential does not stand in for a missing one.
        let (status, body) = Call::get(uri)
            .console()
            .bearer(&seeded.native_key)
            .send(app)
            .await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri} with a key: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn password_mode_ignores_assertion_headers() -> TestResult {
    let fixture = fixture().await?;
    let seeded = &fixture.seeded;

    for (app, uri) in [
        (fixture.password_public(), "/auth/v1/me"),
        (fixture.password_public(), "/api/v1/sandboxes"),
        (fixture.password_admin(), "/admin/api/v1/orgs"),
    ] {
        let (status, body) = Call::get(uri)
            .signed_in_as(&seeded.admin_email)
            .send(app)
            .await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn cross_origin_preflights_never_allow_credentials() -> TestResult {
    // The CSRF rule assumes a cross-site page can never make the browser send
    // the proxy's cookie along with the console header.
    let fixture = fixture().await?;
    for app in [fixture.public(), fixture.admin(), fixture.shared()] {
        let preflight = Request::builder()
            .method(Method::OPTIONS)
            .uri("/auth/v1/me")
            .header("origin", "https://evil.example.test")
            .header("access-control-request-method", "POST")
            .header("access-control-request-headers", CONSOLE_REQUEST_HEADER)
            .body(Body::empty())?;
        let response = app.oneshot(preflight).await?;
        assert!(
            response
                .headers()
                .get("access-control-allow-credentials")
                .is_none(),
            "{:?}",
            response.headers()
        );
    }
    Ok(())
}
