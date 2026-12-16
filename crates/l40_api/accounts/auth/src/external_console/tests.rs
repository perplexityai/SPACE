//! External console identity: settings validation and the CSRF rule.
//! pplx-space-api's tests exercise the three console gates through the real
//! routers against a real database.

use std::sync::Arc;

use axum::http::{HeaderMap, Method};
use pplx_space_test_env::TestResult;

use super::{
    AuthenticateFuture, CONSOLE_REQUEST_HEADER, ConsoleAuthConfig, ExternalConsole,
    ExternalConsoleAssertion, ExternalConsoleAuthenticator, ExternalConsoleConfigError,
    ExternalConsoleIdentity, ExternalConsoleSettings, MAX_PASSWORD_SESSION_EMAILS, OriginRefusal,
    is_console_request,
};

const CONSOLE_ORIGIN: &str = "https://console.example.test";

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
    let identity = ExternalConsoleIdentity::new("person@example.test")
        .with_authenticated_email("  employee@example.test  ");
    assert_eq!(
        identity.authenticated_email(),
        Some("employee@example.test")
    );
    let rendered = format!("{identity:?}");
    assert!(!rendered.contains("person@example.test"), "{rendered}");
    assert!(!rendered.contains("employee@example.test"), "{rendered}");
}

#[test]
fn identity_trims_blank_authenticated_email_to_none() {
    for raw in ["", "   ", "\t\n"] {
        let identity =
            ExternalConsoleIdentity::new("person@example.test").with_authenticated_email(raw);
        assert_eq!(identity.authenticated_email(), None);
    }
}

// ---------------------------------------------------------------------------
// CSRF rule
// ---------------------------------------------------------------------------

/// Stand-in authenticator: the CSRF rule never asks it for an assertion.
struct NoAssertion;

impl ExternalConsoleAuthenticator for NoAssertion {
    fn authenticate<'a>(&'a self, _headers: &'a HeaderMap) -> AuthenticateFuture<'a> {
        Box::pin(async { ExternalConsoleAssertion::Absent })
    }
}

fn console(settings: ExternalConsoleSettings) -> ExternalConsole {
    ExternalConsole::new(Arc::new(NoAssertion), settings)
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
